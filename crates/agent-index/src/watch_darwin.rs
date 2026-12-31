//! Native macOS `CoreServices` `FSEvents` backend for `agent index watch`.
//!
//! Adapted from anomalyco/blood (pkg/watch/darwin.blood, MIT License).
//!
//! Zero C compilation: binds directly to Apple's `CoreServices` and
//! `CoreFoundation` frameworks via `extern "C"`. Watches project root
//! directories recursively in O(1) `FSEventStream`s (at most one stream for
//! all project roots plus one optional stream for the task-feed wake
//! directory) on a single dedicated `CFRunLoop` thread. Idle CPU is 0%:
//! root updates and shutdown wake the runloop via a version-0
//! `CFRunLoopSource` (`CFRunLoopSourceSignal` + `CFRunLoopWakeUp`), and
//! `Drop` stops/invalidates/releases every stream, stops the runloop, and
//! joins the thread cleanly with zero leaked threads or descriptors.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, VecDeque};
use std::ffi::{CStr, CString, OsStr, OsString, c_char, c_void};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Component, Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Instant;

use anyhow::{Result, anyhow};

use crate::watch::{Debounce, FeedRunner, Msg, Project, Status, ignored_name};

// ============================================================================
// CoreServices (FSEvents) & CoreFoundation FFI — zero C files, zero cc crates
// ============================================================================

#[allow(non_camel_case_types)]
mod ffi {
    use std::ffi::c_void;

    pub type CFIndex = isize;
    pub type CFHashCode = usize;
    pub type Boolean = u8;
    pub type CFTimeInterval = f64;
    pub type CFStringEncoding = u32;
    pub type FSEventStreamCreateFlags = u32;
    pub type FSEventStreamEventFlags = u32;
    pub type FSEventStreamEventId = u64;

    pub type CFAllocatorRef = *const c_void;
    pub type CFStringRef = *const c_void;
    pub type CFArrayRef = *const c_void;
    pub type CFRunLoopRef = *mut c_void;
    pub type CFRunLoopMode = CFStringRef;
    pub type CFRunLoopSourceRef = *mut c_void;
    pub type FSEventStreamRef = *mut c_void;
    pub type ConstFSEventStreamRef = *const c_void;

    pub type FSEventStreamCallback = extern "C" fn(
        stream_ref: ConstFSEventStreamRef,
        client_callback_info: *mut c_void,
        num_events: usize,
        event_paths: *mut c_void,
        event_flags: *const FSEventStreamEventFlags,
        event_ids: *const FSEventStreamEventId,
    );

    #[repr(C)]
    pub struct FSEventStreamContext {
        pub version: CFIndex,
        pub info: *mut c_void,
        pub retain: Option<extern "C" fn(*const c_void) -> *const c_void>,
        pub release: Option<extern "C" fn(*const c_void)>,
        pub copy_description: Option<extern "C" fn(*const c_void) -> CFStringRef>,
    }

    #[repr(C)]
    pub struct CFRunLoopSourceContext {
        pub version: CFIndex,
        pub info: *mut c_void,
        pub retain: Option<extern "C" fn(*const c_void) -> *const c_void>,
        pub release: Option<extern "C" fn(*const c_void)>,
        pub copy_description: Option<extern "C" fn(*const c_void) -> CFStringRef>,
        pub equal: Option<extern "C" fn(*const c_void, *const c_void) -> Boolean>,
        pub hash: Option<extern "C" fn(*const c_void) -> CFHashCode>,
        pub schedule: Option<extern "C" fn(*mut c_void, CFRunLoopRef, CFRunLoopMode)>,
        pub cancel: Option<extern "C" fn(*mut c_void, CFRunLoopRef, CFRunLoopMode)>,
        pub perform: Option<extern "C" fn(*mut c_void)>,
    }

    /// `kCFStringEncodingUTF8` (`<CoreFoundation/CFStringEncodingExt.h>`).
    pub const K_CF_STRING_ENCODING_UTF8: CFStringEncoding = 0x0800_0100;

    /// `kFSEventStreamEventIdSinceNow`: deliver only events occurring after start.
    pub const K_FS_EVENT_STREAM_EVENT_ID_SINCE_NOW: FSEventStreamEventId = 0xFFFF_FFFF_FFFF_FFFF;

    /// Create flags (`<CoreServices/FSEvents.h>`).
    pub const K_FS_EVENT_STREAM_CREATE_FLAG_NO_DEFER: FSEventStreamCreateFlags = 0x0000_0002;
    pub const K_FS_EVENT_STREAM_CREATE_FLAG_WATCH_ROOT: FSEventStreamCreateFlags = 0x0000_0004;
    pub const K_FS_EVENT_STREAM_CREATE_FLAG_FILE_EVENTS: FSEventStreamCreateFlags = 0x0000_0010;

    /// Event flags (`<CoreServices/FSEvents.h>`).
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_MUST_SCAN_SUB_DIRS: FSEventStreamEventFlags =
        0x0000_0001;
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_USER_DROPPED: FSEventStreamEventFlags = 0x0000_0002;
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_KERNEL_DROPPED: FSEventStreamEventFlags = 0x0000_0004;
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_EVENT_IDS_WRAPPED: FSEventStreamEventFlags = 0x0000_0008;
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_HISTORY_DONE: FSEventStreamEventFlags = 0x0000_0010;
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_ROOT_CHANGED: FSEventStreamEventFlags = 0x0000_0020;
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_MOUNT: FSEventStreamEventFlags = 0x0000_0040;
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_UNMOUNT: FSEventStreamEventFlags = 0x0000_0080;
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CREATED: FSEventStreamEventFlags = 0x0000_0100;
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_REMOVED: FSEventStreamEventFlags = 0x0000_0200;
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_INODE_META_MOD: FSEventStreamEventFlags =
        0x0000_0400;
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_RENAMED: FSEventStreamEventFlags = 0x0000_0800;
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_MODIFIED: FSEventStreamEventFlags = 0x0000_1000;
    #[cfg(test)]
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_FINDER_INFO_MOD: FSEventStreamEventFlags =
        0x0000_2000;
    #[cfg(test)]
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CHANGE_OWNER: FSEventStreamEventFlags = 0x0000_4000;
    #[cfg(test)]
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_XATTR_MOD: FSEventStreamEventFlags = 0x0000_8000;
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CLONED: FSEventStreamEventFlags = 0x0040_0000;

    #[link(name = "CoreServices", kind = "framework")]
    unsafe extern "C" {
        pub fn FSEventStreamCreate(
            allocator: CFAllocatorRef,
            callback: FSEventStreamCallback,
            context: *mut FSEventStreamContext,
            paths_to_watch: CFArrayRef,
            since_when: FSEventStreamEventId,
            latency: CFTimeInterval,
            flags: FSEventStreamCreateFlags,
        ) -> FSEventStreamRef;

        pub fn FSEventStreamScheduleWithRunLoop(
            stream_ref: FSEventStreamRef,
            run_loop: CFRunLoopRef,
            run_loop_mode: CFRunLoopMode,
        );

        pub fn FSEventStreamStart(stream_ref: FSEventStreamRef) -> Boolean;
        pub fn FSEventStreamFlushSync(stream_ref: FSEventStreamRef);
        pub fn FSEventStreamStop(stream_ref: FSEventStreamRef);
        pub fn FSEventStreamInvalidate(stream_ref: FSEventStreamRef);
        pub fn FSEventStreamRelease(stream_ref: FSEventStreamRef);
        pub fn FSEventsGetCurrentEventId() -> FSEventStreamEventId;
    }

    #[link(name = "CoreFoundation", kind = "framework")]
    unsafe extern "C" {
        pub static kCFRunLoopDefaultMode: CFRunLoopMode;
        pub static kCFTypeArrayCallBacks: c_void;

        pub fn CFStringCreateWithBytes(
            alloc: CFAllocatorRef,
            bytes: *const u8,
            num_bytes: CFIndex,
            encoding: CFStringEncoding,
            is_external_representation: Boolean,
        ) -> CFStringRef;

        pub fn CFArrayCreate(
            allocator: CFAllocatorRef,
            values: *const *const c_void,
            num_values: CFIndex,
            call_backs: *const c_void,
        ) -> CFArrayRef;

        pub fn CFRetain(cf: *const c_void) -> *const c_void;
        pub fn CFRelease(cf: *const c_void);

        pub fn CFRunLoopGetCurrent() -> CFRunLoopRef;
        pub fn CFRunLoopRun();
        pub fn CFRunLoopStop(rl: CFRunLoopRef);
        pub fn CFRunLoopWakeUp(rl: CFRunLoopRef);

        pub fn CFRunLoopSourceCreate(
            allocator: CFAllocatorRef,
            order: CFIndex,
            context: *mut CFRunLoopSourceContext,
        ) -> CFRunLoopSourceRef;
        pub fn CFRunLoopSourceSignal(source: CFRunLoopSourceRef);
        pub fn CFRunLoopSourceInvalidate(source: CFRunLoopSourceRef);
        pub fn CFRunLoopAddSource(
            rl: CFRunLoopRef,
            source: CFRunLoopSourceRef,
            mode: CFRunLoopMode,
        );
        pub fn CFRunLoopRemoveSource(
            rl: CFRunLoopRef,
            source: CFRunLoopSourceRef,
            mode: CFRunLoopMode,
        );
    }
}

/// `kFSEventStreamCreateFlagFileEvents | NoDefer | WatchRoot`: per-file events,
/// delivered promptly, plus `RootChanged` if a watched root directory moves.
const STREAM_CREATE_FLAGS: ffi::FSEventStreamCreateFlags =
    ffi::K_FS_EVENT_STREAM_CREATE_FLAG_FILE_EVENTS
        | ffi::K_FS_EVENT_STREAM_CREATE_FLAG_NO_DEFER
        | ffi::K_FS_EVENT_STREAM_CREATE_FLAG_WATCH_ROOT;

/// 10 ms FSEvents coalescing latency so `watch.rs`'s `Debounce` controls
/// batching rather than `fseventsd`.
const STREAM_LATENCY_SECS: ffi::CFTimeInterval = 0.01;

/// Flags indicating a file or directory mutation we should flush for.
///
/// Mirrors Linux's inotify mask (no `IN_ATTRIB`): omits metadata-only flags
/// (`InodeMetaMod`, `FinderInfoMod`, `ChangeOwner`, `XattrMod`) so Finder
/// opens, quarantine attributes, or `com.apple.lastuseddate#PS` writes never
/// trigger spurious flushes.
const ITEM_CHANGE_MASK: u32 = ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CREATED
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_REMOVED
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_RENAMED
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_MODIFIED
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CLONED;

/// Flags indicating dropped/coalesced events requiring a subtree rescan.
const RESCAN_FLAGS_MASK: u32 = ffi::K_FS_EVENT_STREAM_EVENT_FLAG_MUST_SCAN_SUB_DIRS
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_USER_DROPPED
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_KERNEL_DROPPED
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_MOUNT
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_UNMOUNT;

/// Flags indicating a file appeared or was updated in the task-feed wake dir.
const WAKE_APPEAR_MASK: u32 = ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CREATED
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_RENAMED
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_MODIFIED
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_INODE_META_MOD;

// ============================================================================
// Event Types & Canonical Path Resolution
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamKind {
    Projects,
    WakeDir,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DarwinEvent {
    pub(crate) path: PathBuf,
    pub(crate) flags: u32,
}

#[derive(Debug, Clone)]
pub(crate) struct DarwinBatch {
    pub(crate) kind: StreamKind,
    pub(crate) events: Vec<DarwinEvent>,
}

/// Resolves `path` to the exact on-disk canonical spelling macOS `FSEvents`
/// reports (`F_GETPATH` resolves `/var` -> `/private/var`, `/tmp` ->
/// `/private/tmp`, APFS case folding, and Unicode normalization).
///
/// Opens with `O_RDONLY | O_DIRECTORY | O_CLOEXEC` and closes immediately so
/// no descriptor leaks.
pub(crate) fn canonical_dir_path(path: &Path) -> Option<PathBuf> {
    let cpath = CString::new(path.as_os_str().as_bytes()).ok()?;
    // SAFETY: `cpath` is a valid NUL-terminated path string; flags restrict to
    // read-only directories with close-on-exec.
    let fd = unsafe {
        libc::open(
            cpath.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if fd >= 0 {
        let mut buf = [0u8; libc::PATH_MAX as usize];
        // SAFETY: `fd` is an open directory descriptor and `buf` is PATH_MAX
        // bytes as required by Darwin `fcntl(fd, F_GETPATH, buf)`.
        let rc = unsafe { libc::fcntl(fd, libc::F_GETPATH, buf.as_mut_ptr()) };
        // SAFETY: closing our owned file descriptor.
        unsafe { libc::close(fd) };
        if rc == 0 {
            let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
            if len > 0 {
                return Some(PathBuf::from(OsString::from_vec(buf[..len].to_vec())));
            }
        }
    }
    let canon = std::fs::canonicalize(path).ok()?;
    canon.is_dir().then_some(canon)
}

// ============================================================================
// Dedicated CFRunLoop Thread (0% idle CPU, barrier startup, clean Drop)
// ============================================================================

/// Wrapper for thread-safe retained CoreFoundation handles (`CFRunLoopRef`,
/// `CFRunLoopSourceRef`).
struct SendPtr(*mut c_void);

// SAFETY: Apple documents `CFRunLoopRef` and `CFRunLoopSourceRef` as thread-safe
// for `CFRunLoopSourceSignal`, `CFRunLoopWakeUp`, `CFRunLoopStop`, and `CFRelease`.
// `RunLoopHandle` retains its own reference to each and releases them only after
// the runloop thread has joined.
unsafe impl Send for SendPtr {}

struct StreamUpdateError {
    err: anyhow::Error,
    /// Whether the previous `FSEventStream` is still alive and watching its
    /// prior root set after the failed replacement attempt.
    old_stream_alive: bool,
}

enum Command {
    SetProjects {
        paths: Vec<PathBuf>,
        ack: mpsc::SyncSender<std::result::Result<(), StreamUpdateError>>,
    },
    SetWakeDir {
        path: Option<PathBuf>,
        ack: mpsc::SyncSender<Result<()>>,
    },
    Shutdown,
}

struct CommandQueue {
    closed: bool,
    pending: VecDeque<Command>,
}

impl CommandQueue {
    fn new() -> Self {
        Self {
            closed: false,
            pending: VecDeque::new(),
        }
    }

    fn close_and_drain(&mut self) {
        self.closed = true;
        self.pending.clear();
    }
}

/// Ensures pending commands (and their `ack` senders) are drained and the
/// queue is closed on every exit path of the `CFRunLoop` thread, so
/// `set_projects`/`set_wake_dir` can never block forever.
struct QueueCloseGuard(Arc<Mutex<CommandQueue>>);

impl Drop for QueueCloseGuard {
    fn drop(&mut self) {
        if let Ok(mut q) = self.0.lock() {
            q.close_and_drain();
        }
    }
}

#[derive(Debug, Clone)]
struct CallbackRoot {
    path: PathBuf,
    /// Minimum event ID (exclusive) to forward for this root: `0` for roots
    /// already watched before a swap, or the swap-time `FSEventsGetCurrentEventId()`
    /// for newly added roots so replaying from `last_event_id` does not flood
    /// newly added roots with pre-swap history.
    min_event_id: ffi::FSEventStreamEventId,
}

struct StreamCallbackCtx {
    kind: StreamKind,
    tx: mpsc::Sender<Msg>,
    /// Active canonical roots for callback-level filtering (`Projects` stream
    /// only). Only accessed on the single `CFRunLoop` thread, never held
    /// across FFI calls that may re-enter `fsevents_callback`.
    roots: RefCell<Vec<CallbackRoot>>,
    /// Highest `FSEventStreamEventId` observed on `Projects` (anchored to
    /// `FSEventsGetCurrentEventId()` on initial stream start, then updated on
    /// every callback). Passed as `since_when` on stream swaps so events still
    /// in `fseventsd`'s buffer or unread on the old stream's Mach port are
    /// replayed by the replacement stream with zero gap.
    last_event_id: Cell<ffi::FSEventStreamEventId>,
}

struct ThreadState {
    runloop: ffi::CFRunLoopRef,
    cmds: Arc<Mutex<CommandQueue>>,
    shutting_down: Arc<AtomicBool>,
    tx: mpsc::Sender<Msg>,
    projects_stream: Option<ffi::FSEventStreamRef>,
    wake_stream: Option<ffi::FSEventStreamRef>,
    /// Shared single-thread contexts whose raw pointers are passed as
    /// `FSEventStreamContext.info`. Stored behind `Rc` (not `Box`) so
    /// `&mut ThreadState` in `on_command_source` never retags a live callback
    /// pointer during `FSEventStreamFlushSync`, and dropped strictly AFTER all
    /// streams are stopped on this thread.
    projects_cb_ctx: Rc<StreamCallbackCtx>,
    wake_cb_ctx: Rc<StreamCallbackCtx>,
    #[cfg(test)]
    fail_next_create: Arc<AtomicBool>,
}

/// Drops a boolean flag when the `CFRunLoop` thread exits (used by tests to
/// verify clean thread exit without polling).
#[cfg(test)]
struct ExitFlagGuard(Arc<AtomicBool>);

#[cfg(test)]
impl Drop for ExitFlagGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Stops, invalidates (which unschedules from the runloop), and releases an
/// `FSEventStreamRef` on the owning `CFRunLoop` thread (used on shutdown).
unsafe fn stop_and_release_stream(stream: &mut Option<ffi::FSEventStreamRef>) {
    if let Some(s) = stream.take() {
        // SAFETY: `s` was created, scheduled, and started on this runloop.
        // Stop -> Invalidate -> Release is the Apple-documented teardown sequence.
        unsafe {
            ffi::FSEventStreamStop(s);
            ffi::FSEventStreamInvalidate(s);
            ffi::FSEventStreamRelease(s);
        }
    }
}

/// Synchronously flushes any buffered events from an active stream, then
/// stops, invalidates, and releases it on the owning `CFRunLoop` thread (used
/// during live stream swaps so events held in `fseventsd`'s buffer are never
/// lost).
unsafe fn flush_stop_and_release_stream(stream: &mut Option<ffi::FSEventStreamRef>) {
    if let Some(s) = stream.take() {
        // SAFETY: `s` is started and scheduled on this thread's runloop.
        // Flushing before Stop drains events held in fseventsd's 10 ms buffer.
        unsafe {
            ffi::FSEventStreamFlushSync(s);
            ffi::FSEventStreamStop(s);
            ffi::FSEventStreamInvalidate(s);
            ffi::FSEventStreamRelease(s);
        }
    }
}

/// Creates, schedules, starts, and synchronously watermarks one `FSEventStream`
/// covering `paths` from `since_when` on `runloop`. Returns `Ok(None)` when
/// `paths` is empty.
unsafe fn create_and_start_stream(
    paths: &[PathBuf],
    since_when: ffi::FSEventStreamEventId,
    cb_ctx: &Rc<StreamCallbackCtx>,
    runloop: ffi::CFRunLoopRef,
    #[cfg(test)] fail_next_create: &AtomicBool,
) -> Result<Option<ffi::FSEventStreamRef>> {
    if paths.is_empty() {
        return Ok(None);
    }

    #[cfg(test)]
    if fail_next_create.swap(false, Ordering::AcqRel) {
        return Err(anyhow!("injected FSEventStream create failure"));
    }

    let mut cf_strings: Vec<ffi::CFStringRef> = Vec::with_capacity(paths.len());
    for p in paths {
        let bytes = p.as_os_str().as_bytes();
        // SAFETY: `bytes` is valid for `bytes.len()` bytes; `is_external_representation = 0`.
        let s = unsafe {
            ffi::CFStringCreateWithBytes(
                std::ptr::null(),
                bytes.as_ptr(),
                bytes.len() as ffi::CFIndex,
                ffi::K_CF_STRING_ENCODING_UTF8,
                0,
            )
        };
        if s.is_null() {
            for prev in cf_strings {
                // SAFETY: releasing CFStrings we created before aborting.
                unsafe { ffi::CFRelease(prev) };
            }
            return Err(anyhow!(
                "CFStringCreateWithBytes failed for {}",
                p.display()
            ));
        }
        cf_strings.push(s);
    }

    // SAFETY: `cf_strings` holds `cf_strings.len()` valid `CFStringRef`s and
    // `kCFTypeArrayCallBacks` retains each element on insertion.
    let cf_array = unsafe {
        ffi::CFArrayCreate(
            std::ptr::null(),
            cf_strings.as_ptr(),
            cf_strings.len() as ffi::CFIndex,
            &raw const ffi::kCFTypeArrayCallBacks,
        )
    };
    // Release our individual string refs now; `cf_array` retained them (if non-null).
    for s in cf_strings {
        // SAFETY: matching the Create rule on each CFString.
        unsafe { ffi::CFRelease(s) };
    }
    if cf_array.is_null() {
        return Err(anyhow!("CFArrayCreate returned null"));
    }

    let mut ctx = ffi::FSEventStreamContext {
        version: 0,
        info: Rc::as_ptr(cb_ctx).cast::<c_void>().cast_mut(),
        retain: None,
        release: None,
        copy_description: None,
    };

    // SAFETY: `cf_array` is a valid CFArray of CFStrings, `ctx` is copied by
    // `FSEventStreamCreate`, and `cb_ctx` outlives every stream created on this
    // runloop thread.
    let stream = unsafe {
        ffi::FSEventStreamCreate(
            std::ptr::null(),
            fsevents_callback,
            &mut ctx,
            cf_array,
            since_when,
            STREAM_LATENCY_SECS,
            STREAM_CREATE_FLAGS,
        )
    };
    // `FSEventStreamCreate` copies the path array; release our temporary array.
    // SAFETY: matching the Create rule on `cf_array`.
    unsafe { ffi::CFRelease(cf_array) };

    if stream.is_null() {
        return Err(anyhow!("FSEventStreamCreate returned null"));
    }

    // SAFETY: `stream` and `runloop` are valid; scheduling on this thread's runloop.
    unsafe {
        ffi::FSEventStreamScheduleWithRunLoop(stream, runloop, ffi::kCFRunLoopDefaultMode);
    }

    // SAFETY: `stream` is scheduled on `runloop`.
    let started = unsafe { ffi::FSEventStreamStart(stream) };
    if started == 0 {
        // SAFETY: `stream` was scheduled (not started), so Invalidate + Release is valid.
        unsafe {
            ffi::FSEventStreamInvalidate(stream);
            ffi::FSEventStreamRelease(stream);
        }
        return Err(anyhow!("FSEventStreamStart returned false"));
    }

    // Establish the fseventsd startup/reload barrier synchronously before
    // returning so subsequent edits are guaranteed visible to this stream.
    // Events delivered during this flush are forwarded (never suppressed).
    // SAFETY: `stream` is started and scheduled on this thread's runloop.
    unsafe { ffi::FSEventStreamFlushSync(stream) };

    Ok(Some(stream))
}

/// Callback-level pre-filter for `StreamKind::Projects`: drops `HistoryDone`,
/// skipped directories (`target/`, `node_modules/`, `.git/`, ...), swap/secret
/// files, metadata-only flags, and pre-swap history on newly added roots before
/// allocating a `PathBuf` or queuing a message onto the watcher channel.
fn should_forward_project_event(
    roots: &[CallbackRoot],
    path: &Path,
    flags: u32,
    event_id: ffi::FSEventStreamEventId,
) -> bool {
    if (flags & ffi::K_FS_EVENT_STREAM_EVENT_FLAG_HISTORY_DONE) != 0 {
        return false;
    }
    if (flags & ffi::K_FS_EVENT_STREAM_EVENT_FLAG_EVENT_IDS_WRAPPED) != 0 {
        return true;
    }
    let deepest = roots
        .iter()
        .filter_map(|r| {
            path.strip_prefix(&r.path)
                .ok()
                .map(|rel| (r.path.as_os_str().len(), r, rel))
        })
        .max_by_key(|(len, _, _)| *len);

    if let Some((_, root, _)) = deepest
        && root.min_event_id > 0
        && event_id != 0
        && event_id != ffi::K_FS_EVENT_STREAM_EVENT_ID_SINCE_NOW
        && event_id <= root.min_event_id
    {
        return false;
    }

    if (flags & ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ROOT_CHANGED) != 0 {
        return true;
    }

    if (flags & RESCAN_FLAGS_MASK) != 0 {
        return match deepest {
            Some((_, _, rel)) => rel.as_os_str().is_empty() || !is_ignored_rel(rel),
            None => roots.iter().any(|r| r.path.starts_with(path)),
        };
    }

    let Some((_, _, rel)) = deepest else {
        return false;
    };
    if rel.as_os_str().is_empty() {
        return (flags
            & (ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_REMOVED
                | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_RENAMED))
            != 0;
    }
    if is_ignored_rel(rel) {
        return false;
    }
    flags == 0 || (flags & ITEM_CHANGE_MASK) != 0
}

/// CoreServices `FSEventStreamCallback`: runs synchronously on the dedicated
/// `CFRunLoop` thread and forwards filtered `(path, flags)` batches into `watch.rs`.
extern "C" fn fsevents_callback(
    _stream_ref: ffi::ConstFSEventStreamRef,
    client_callback_info: *mut c_void,
    num_events: usize,
    event_paths: *mut c_void,
    event_flags: *const ffi::FSEventStreamEventFlags,
    event_ids: *const ffi::FSEventStreamEventId,
) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if client_callback_info.is_null()
            || num_events == 0
            || event_paths.is_null()
            || event_flags.is_null()
        {
            return;
        }
        // SAFETY: `client_callback_info` points to `ThreadState::{projects,wake}_cb_ctx`,
        // which outlives every stream scheduled on this `CFRunLoop` thread.
        let ctx = unsafe { &*(client_callback_info as *const StreamCallbackCtx) };
        let roots = (ctx.kind == StreamKind::Projects).then(|| ctx.roots.borrow());

        let paths_ptr = event_paths as *const *const c_char;
        let mut events = Vec::new();
        for i in 0..num_events {
            // SAFETY: CoreServices guarantees `event_paths`, `event_flags`, and
            // `event_ids` each contain `num_events` valid elements for the
            // callback duration.
            let c_path = unsafe { *paths_ptr.add(i) };
            let flags = unsafe { *event_flags.add(i) };
            let eid = if event_ids.is_null() {
                0
            } else {
                unsafe { *event_ids.add(i) }
            };

            if ctx.kind == StreamKind::Projects {
                if (flags & ffi::K_FS_EVENT_STREAM_EVENT_FLAG_EVENT_IDS_WRAPPED) != 0 {
                    ctx.last_event_id.set(0);
                } else if eid != 0
                    && eid != ffi::K_FS_EVENT_STREAM_EVENT_ID_SINCE_NOW
                    && eid > ctx.last_event_id.get()
                {
                    ctx.last_event_id.set(eid);
                }
            }

            if c_path.is_null() {
                continue;
            }
            // SAFETY: CoreServices supplies NUL-terminated C path strings when
            // `kFSEventStreamCreateFlagUseCFTypes` is not set.
            let bytes = unsafe { CStr::from_ptr(c_path) }.to_bytes();
            if bytes.is_empty() {
                continue;
            }
            let path = Path::new(OsStr::from_bytes(bytes));
            match &roots {
                Some(active_roots) => {
                    if !should_forward_project_event(active_roots, path, flags, eid) {
                        continue;
                    }
                }
                None => {
                    if (flags & ffi::K_FS_EVENT_STREAM_EVENT_FLAG_HISTORY_DONE) != 0 {
                        continue;
                    }
                }
            }
            events.push(DarwinEvent {
                path: path.to_path_buf(),
                flags,
            });
        }

        if !events.is_empty() {
            let _ = ctx.tx.send(Msg::Fs(DarwinBatch {
                kind: ctx.kind,
                events,
            }));
        }
    }));
}

/// Version-0 `CFRunLoopSource` perform callback: processes pending commands
/// (`SetProjects`, `SetWakeDir`, `Shutdown`) on the `CFRunLoop` thread.
extern "C" fn on_command_source(info: *mut c_void) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if info.is_null() {
            return;
        }
        // SAFETY: `info` points to the `Box<ThreadState>` owned by this
        // `CFRunLoop` thread, which stays alive until after the source is
        // invalidated and removed.
        let state = unsafe { &mut *(info as *mut ThreadState) };
        loop {
            let cmd = {
                let Ok(mut q) = state.cmds.lock() else {
                    break;
                };
                q.pending.pop_front()
            };
            let Some(cmd) = cmd else {
                break;
            };
            match cmd {
                Command::SetProjects { paths, ack } => {
                    let had_old_stream = state.projects_stream.is_some();
                    // Capture the current system event ID before creating the
                    // replacement stream:
                    // - On initial stream creation, anchors `last_event_id` so
                    //   even an immediate subsequent swap has a concrete resume
                    //   cursor before the first callback fires.
                    // - On stream swap, newly added roots use this as their
                    //   `min_event_id` so replaying from `last_event_id` does
                    //   not flood newly added roots with pre-swap history.
                    // SAFETY: `FSEventsGetCurrentEventId` is thread-safe.
                    let cur_event_id = unsafe { ffi::FSEventsGetCurrentEventId() };
                    let prev_last_id = state.projects_cb_ctx.last_event_id.get();
                    let since_when = if had_old_stream
                        && prev_last_id != 0
                        && prev_last_id != ffi::K_FS_EVENT_STREAM_EVENT_ID_SINCE_NOW
                    {
                        prev_last_id
                    } else {
                        ffi::K_FS_EVENT_STREAM_EVENT_ID_SINCE_NOW
                    };

                    let old_roots = state.projects_cb_ctx.roots.borrow().clone();
                    let next_roots: Vec<CallbackRoot> = paths
                        .iter()
                        .map(|p| {
                            let min_event_id =
                                if let Some(existing) = old_roots.iter().find(|r| r.path == *p) {
                                    existing.min_event_id
                                } else if !had_old_stream {
                                    0
                                } else {
                                    cur_event_id
                                };
                            CallbackRoot {
                                path: p.clone(),
                                min_event_id,
                            }
                        })
                        .collect();

                    // Expand callback filter roots to `old ∪ new` before creating
                    // the replacement stream and flushing the old one so neither
                    // stream drops valid events during the overlapping swap.
                    {
                        let mut filter_roots = state.projects_cb_ctx.roots.borrow_mut();
                        for nr in &next_roots {
                            if !filter_roots.iter().any(|r| r.path == nr.path) {
                                filter_roots.push(nr.clone());
                            }
                        }
                    }

                    // Create and start the replacement stream BEFORE stopping the
                    // old stream so a failed create preserves the old stream and
                    // a successful swap has zero gap between streams.
                    // SAFETY: `projects_cb_ctx` outlives the created stream.
                    let res = unsafe {
                        create_and_start_stream(
                            &paths,
                            since_when,
                            &state.projects_cb_ctx,
                            state.runloop,
                            #[cfg(test)]
                            &state.fail_next_create,
                        )
                    };
                    match res {
                        Ok(new_stream) => {
                            // Flush any events held in the old stream's 10 ms buffer
                            // before tearing it down.
                            // SAFETY: running on the owning `CFRunLoop` thread.
                            unsafe { flush_stop_and_release_stream(&mut state.projects_stream) };
                            state.projects_stream = new_stream;
                            *state.projects_cb_ctx.roots.borrow_mut() = next_roots;
                            if state.projects_stream.is_none() {
                                state.projects_cb_ctx.last_event_id.set(0);
                            } else if !had_old_stream
                                && cur_event_id != 0
                                && cur_event_id != ffi::K_FS_EVENT_STREAM_EVENT_ID_SINCE_NOW
                                && state.projects_cb_ctx.last_event_id.get() < cur_event_id
                            {
                                state.projects_cb_ctx.last_event_id.set(cur_event_id);
                            }
                            let _ = ack.send(Ok(()));
                        }
                        Err(err) => {
                            *state.projects_cb_ctx.roots.borrow_mut() = old_roots;
                            let old_stream_alive = state.projects_stream.is_some();
                            let _ = ack.send(Err(StreamUpdateError {
                                err,
                                old_stream_alive,
                            }));
                        }
                    }
                }
                Command::SetWakeDir { path, ack } => {
                    let slice: Vec<PathBuf> = path.into_iter().collect();
                    // SAFETY: `wake_cb_ctx` outlives the created stream.
                    let res = unsafe {
                        create_and_start_stream(
                            &slice,
                            ffi::K_FS_EVENT_STREAM_EVENT_ID_SINCE_NOW,
                            &state.wake_cb_ctx,
                            state.runloop,
                            #[cfg(test)]
                            &state.fail_next_create,
                        )
                    };
                    match res {
                        Ok(new_stream) => {
                            // SAFETY: running on the owning `CFRunLoop` thread.
                            unsafe { flush_stop_and_release_stream(&mut state.wake_stream) };
                            state.wake_stream = new_stream;
                            let _ = ack.send(Ok(()));
                        }
                        Err(e) => {
                            let _ = ack.send(Err(e));
                        }
                    }
                }
                Command::Shutdown => {
                    state.shutting_down.store(true, Ordering::Release);
                    // SAFETY: running on the owning `CFRunLoop` thread.
                    unsafe {
                        stop_and_release_stream(&mut state.projects_stream);
                        stop_and_release_stream(&mut state.wake_stream);
                        ffi::CFRunLoopStop(state.runloop);
                    }
                    break;
                }
            }
        }
    }));
}

struct RunLoopHandle {
    runloop: SendPtr,
    source: SendPtr,
    cmds: Arc<Mutex<CommandQueue>>,
    shutting_down: Arc<AtomicBool>,
    #[cfg(test)]
    exited: Arc<AtomicBool>,
    #[cfg(test)]
    fail_next_create: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl RunLoopHandle {
    fn start(tx: mpsc::Sender<Msg>) -> Result<Self> {
        let cmds = Arc::new(Mutex::new(CommandQueue::new()));
        let shutting_down = Arc::new(AtomicBool::new(false));
        #[cfg(test)]
        let exited = Arc::new(AtomicBool::new(false));
        #[cfg(test)]
        let fail_next_create = Arc::new(AtomicBool::new(false));
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(SendPtr, SendPtr)>>(1);

        let thread_cmds = Arc::clone(&cmds);
        let thread_shutting_down = Arc::clone(&shutting_down);
        #[cfg(test)]
        let thread_exited = Arc::clone(&exited);
        #[cfg(test)]
        let thread_fail_next_create = Arc::clone(&fail_next_create);

        let thread = std::thread::Builder::new()
            .name("agent-index-fsevents".into())
            .spawn(move || {
                // Reverse drop order: `_queue_guard` closes & drains pending
                // commands BEFORE `_exit_guard` marks the thread exited.
                #[cfg(test)]
                let _exit_guard = ExitFlagGuard(thread_exited);
                let _queue_guard = QueueCloseGuard(Arc::clone(&thread_cmds));

                // SAFETY: returns this thread's CFRunLoop (always non-null).
                let rl = unsafe { ffi::CFRunLoopGetCurrent() };
                // Retain once for this thread's own cleanup and once for the handle.
                // SAFETY: `rl` is a valid CFRunLoopRef.
                unsafe {
                    ffi::CFRetain(rl);
                    ffi::CFRetain(rl);
                }

                let projects_cb_ctx = Rc::new(StreamCallbackCtx {
                    kind: StreamKind::Projects,
                    tx: tx.clone(),
                    roots: RefCell::new(Vec::new()),
                    last_event_id: Cell::new(0),
                });
                let wake_cb_ctx = Rc::new(StreamCallbackCtx {
                    kind: StreamKind::WakeDir,
                    tx: tx.clone(),
                    roots: RefCell::new(Vec::new()),
                    last_event_id: Cell::new(0),
                });

                let mut state = Box::new(ThreadState {
                    runloop: rl,
                    cmds: thread_cmds,
                    shutting_down: Arc::clone(&thread_shutting_down),
                    tx,
                    projects_stream: None,
                    wake_stream: None,
                    projects_cb_ctx,
                    wake_cb_ctx,
                    #[cfg(test)]
                    fail_next_create: thread_fail_next_create,
                });

                let state_ptr = (&mut *state as *mut ThreadState).cast::<c_void>();
                let mut src_ctx = ffi::CFRunLoopSourceContext {
                    version: 0,
                    info: state_ptr,
                    retain: None,
                    release: None,
                    copy_description: None,
                    equal: None,
                    hash: None,
                    schedule: None,
                    cancel: None,
                    perform: Some(on_command_source),
                };

                // SAFETY: valid version-0 `CFRunLoopSourceContext`; `state` lives
                // until after `CFRunLoopSourceInvalidate` below.
                let source =
                    unsafe { ffi::CFRunLoopSourceCreate(std::ptr::null(), 0, &mut src_ctx) };
                if source.is_null() {
                    // SAFETY: releasing both retains acquired above.
                    unsafe {
                        ffi::CFRelease(rl);
                        ffi::CFRelease(rl);
                    }
                    let _ = ready_tx.send(Err(anyhow!("CFRunLoopSourceCreate returned null")));
                    return;
                }

                // Retain once more for `RunLoopHandle` (thread owns the create ref).
                // SAFETY: `source` is valid and non-null.
                unsafe {
                    ffi::CFRetain(source);
                    ffi::CFRunLoopAddSource(rl, source, ffi::kCFRunLoopDefaultMode);
                }

                // Barrier: signal the caller that the runloop and source are live.
                if ready_tx.send(Ok((SendPtr(rl), SendPtr(source)))).is_err() {
                    // Caller vanished before taking ownership; release its retains too.
                    // SAFETY: cleaning up all refs created on this thread.
                    unsafe {
                        ffi::CFRunLoopRemoveSource(rl, source, ffi::kCFRunLoopDefaultMode);
                        ffi::CFRunLoopSourceInvalidate(source);
                        ffi::CFRelease(source);
                        ffi::CFRelease(source);
                        ffi::CFRelease(rl);
                        ffi::CFRelease(rl);
                    }
                    return;
                }

                // Park in kernel Mach wait at 0% idle CPU until `CFRunLoopStop`.
                // SAFETY: running this thread's own `CFRunLoop`.
                unsafe { ffi::CFRunLoopRun() };

                // Teardown on the owning `CFRunLoop` thread before dropping `state`.
                // SAFETY: all streams and the source belong to this thread's runloop.
                unsafe {
                    stop_and_release_stream(&mut state.projects_stream);
                    stop_and_release_stream(&mut state.wake_stream);
                    ffi::CFRunLoopRemoveSource(rl, source, ffi::kCFRunLoopDefaultMode);
                    ffi::CFRunLoopSourceInvalidate(source);
                    ffi::CFRelease(source);
                    ffi::CFRelease(rl);
                }

                // Close and drain pending commands BEFORE emitting `FsEnded` so
                // any caller racing with runloop exit wakes immediately.
                if let Ok(mut q) = state.cmds.lock() {
                    q.close_and_drain();
                }

                if !thread_shutting_down.load(Ordering::Acquire) {
                    let _ = state.tx.send(Msg::FsEnded);
                }
                drop(state);
            })?;

        match ready_rx.recv() {
            Ok(Ok((runloop, source))) => Ok(RunLoopHandle {
                runloop,
                source,
                cmds,
                shutting_down,
                #[cfg(test)]
                exited,
                #[cfg(test)]
                fail_next_create,
                thread: Some(thread),
            }),
            Ok(Err(e)) => {
                let _ = thread.join();
                Err(e)
            }
            Err(_) => {
                let _ = thread.join();
                Err(anyhow!("FSEvents runloop thread exited before ready"))
            }
        }
    }

    fn wake(&self) {
        // SAFETY: `self.source` and `self.runloop` are retained by `self` until
        // `Drop` finishes joining the thread.
        unsafe {
            ffi::CFRunLoopSourceSignal(self.source.0);
            ffi::CFRunLoopWakeUp(self.runloop.0);
        }
    }

    fn set_projects(&self, paths: Vec<PathBuf>) -> std::result::Result<(), StreamUpdateError> {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        {
            let mut q = self.cmds.lock().map_err(|_| StreamUpdateError {
                err: anyhow!("FSEvents command queue poisoned"),
                old_stream_alive: false,
            })?;
            if q.closed {
                return Err(StreamUpdateError {
                    err: anyhow!("FSEvents runloop thread is no longer running"),
                    old_stream_alive: false,
                });
            }
            q.pending
                .push_back(Command::SetProjects { paths, ack: ack_tx });
        }
        self.wake();
        ack_rx.recv().map_err(|_| StreamUpdateError {
            err: anyhow!("FSEvents runloop thread stopped during reload"),
            old_stream_alive: false,
        })?
    }

    fn set_wake_dir(&self, path: Option<PathBuf>) -> Result<()> {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        {
            let mut q = self
                .cmds
                .lock()
                .map_err(|_| anyhow!("FSEvents command queue poisoned"))?;
            if q.closed {
                return Err(anyhow!("FSEvents runloop thread is no longer running"));
            }
            q.pending
                .push_back(Command::SetWakeDir { path, ack: ack_tx });
        }
        self.wake();
        ack_rx
            .recv()
            .map_err(|_| anyhow!("FSEvents runloop thread stopped during wake-dir setup"))?
    }
}

impl Drop for RunLoopHandle {
    fn drop(&mut self) {
        self.shutting_down.store(true, Ordering::Release);
        if let Ok(mut q) = self.cmds.lock()
            && !q.closed
        {
            q.pending.push_back(Command::Shutdown);
        }
        self.wake();
        // Belt-and-suspenders stop so `CFRunLoopRun` exits promptly even if no
        // source pass runs again.
        // SAFETY: `self.runloop` is retained by `self`; `CFRunLoopStop` is thread-safe.
        unsafe {
            ffi::CFRunLoopStop(self.runloop.0);
        }
        if let Some(h) = self.thread.take() {
            let _ = h.join();
        }
        // SAFETY: releasing the caller's retains after the runloop thread exited.
        unsafe {
            ffi::CFRelease(self.source.0);
            ffi::CFRelease(self.runloop.0);
        }
    }
}

// ============================================================================
// Pure Event Classification & Filtering (Shared by Unit & Live Tests)
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
struct WatchedRoot {
    canonical_root: PathBuf,
    project_path: PathBuf,
    project_name: String,
}

/// Whether `rel` (relative to a project root) touches any skipped directory,
/// editor swap/backup name, or secret file.
pub(crate) fn is_ignored_rel(rel: &Path) -> bool {
    for comp in rel.components() {
        if let Component::Normal(s) = comp
            && ignored_name(&s.to_string_lossy())
        {
            return true;
        }
    }
    if let Some(leaf) = rel.file_name()
        && crate::files::is_secret(&leaf.to_string_lossy())
    {
        return true;
    }
    false
}

/// Finds the deepest watched project root containing `event_path`, returning
/// `(root, relative_path)`.
fn match_root<'a>(
    roots: &'a [WatchedRoot],
    event_path: &'a Path,
) -> Option<(&'a WatchedRoot, &'a Path)> {
    roots
        .iter()
        .filter_map(|r| {
            let rel = event_path.strip_prefix(&r.canonical_root).ok()?;
            Some((r, rel))
        })
        .max_by_key(|(r, _)| r.canonical_root.as_os_str().len())
}

#[derive(Debug, PartialEq, Eq)]
enum ProjectEventAction {
    Ignore,
    DirtyPath {
        project: String,
        path: PathBuf,
    },
    RescanProject {
        project: String,
        reason: &'static str,
        root_changed: bool,
    },
    RescanProjects {
        projects: Vec<String>,
        reason: &'static str,
        root_changed: bool,
    },
}

fn classify_project_event(roots: &[WatchedRoot], ev: &DarwinEvent) -> ProjectEventAction {
    let flags = ev.flags;

    // `HistoryDone` is a replay watermark sentinel, never a filesystem change.
    if (flags & ffi::K_FS_EVENT_STREAM_EVENT_FLAG_HISTORY_DONE) != 0 {
        return ProjectEventAction::Ignore;
    }

    // Event ID wrap affects the entire volume: flush every watched project.
    if (flags & ffi::K_FS_EVENT_STREAM_EVENT_FLAG_EVENT_IDS_WRAPPED) != 0 {
        let projects: Vec<String> = roots.iter().map(|r| r.project_name.clone()).collect();
        return if projects.is_empty() {
            ProjectEventAction::Ignore
        } else {
            ProjectEventAction::RescanProjects {
                projects,
                reason: "event ids wrapped",
                root_changed: false,
            }
        };
    }

    // `RootChanged`: a watched root (or one of its ancestors) moved/disappeared.
    if (flags & ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ROOT_CHANGED) != 0 {
        if let Some((root, _)) = match_root(roots, &ev.path) {
            return ProjectEventAction::RescanProject {
                project: root.project_name.clone(),
                reason: "root changed",
                root_changed: true,
            };
        }
        let affected: Vec<String> = roots
            .iter()
            .filter(|r| r.canonical_root.starts_with(&ev.path))
            .map(|r| r.project_name.clone())
            .collect();
        return if affected.is_empty() {
            ProjectEventAction::Ignore
        } else {
            ProjectEventAction::RescanProjects {
                projects: affected,
                reason: "root changed",
                root_changed: true,
            }
        };
    }

    // `MustScanSubDirs` / `KernelDropped` / `UserDropped` / `Mount` / `Unmount`.
    if (flags & RESCAN_FLAGS_MASK) != 0 {
        let reason = if (flags & ffi::K_FS_EVENT_STREAM_EVENT_FLAG_KERNEL_DROPPED) != 0 {
            "kernel dropped events"
        } else if (flags & ffi::K_FS_EVENT_STREAM_EVENT_FLAG_USER_DROPPED) != 0 {
            "user dropped events"
        } else if (flags & ffi::K_FS_EVENT_STREAM_EVENT_FLAG_MUST_SCAN_SUB_DIRS) != 0 {
            "MustScanSubDirs"
        } else {
            "volume mount/unmount"
        };

        if let Some((root, rel)) = match_root(roots, &ev.path) {
            if !rel.as_os_str().is_empty() && is_ignored_rel(rel) {
                return ProjectEventAction::Ignore;
            }
            return ProjectEventAction::RescanProject {
                project: root.project_name.clone(),
                reason,
                root_changed: false,
            };
        }
        let affected: Vec<String> = roots
            .iter()
            .filter(|r| r.canonical_root.starts_with(&ev.path))
            .map(|r| r.project_name.clone())
            .collect();
        return if affected.is_empty() {
            ProjectEventAction::Ignore
        } else {
            ProjectEventAction::RescanProjects {
                projects: affected,
                reason,
                root_changed: false,
            }
        };
    }

    // Normal per-item event under a watched project root.
    let Some((root, rel)) = match_root(roots, &ev.path) else {
        return ProjectEventAction::Ignore;
    };

    if rel.as_os_str().is_empty() {
        // Ignore plain mtime/xattr noise on the root directory itself; only
        // removal/rename of the root itself is actionable here.
        let root_gone = (flags
            & (ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_REMOVED
                | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_RENAMED))
            != 0;
        return if root_gone {
            ProjectEventAction::DirtyPath {
                project: root.project_name.clone(),
                path: root.project_path.clone(),
            }
        } else {
            ProjectEventAction::Ignore
        };
    }

    if is_ignored_rel(rel) {
        return ProjectEventAction::Ignore;
    }

    if flags != 0 && (flags & ITEM_CHANGE_MASK) == 0 {
        return ProjectEventAction::Ignore;
    }

    ProjectEventAction::DirtyPath {
        project: root.project_name.clone(),
        path: root.project_path.join(rel),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum WakeEventAction {
    Ignore,
    File(String),
    ScanDir,
}

fn classify_wake_event(canonical_wake_dir: &Path, ev: &DarwinEvent) -> WakeEventAction {
    let flags = ev.flags;
    if (flags & ffi::K_FS_EVENT_STREAM_EVENT_FLAG_HISTORY_DONE) != 0 {
        return WakeEventAction::Ignore;
    }
    if (flags & (RESCAN_FLAGS_MASK | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ROOT_CHANGED)) != 0 {
        return WakeEventAction::ScanDir;
    }
    let Ok(rel) = ev.path.strip_prefix(canonical_wake_dir) else {
        return WakeEventAction::Ignore;
    };
    let mut comps = rel.components();
    let (Some(Component::Normal(name)), None) = (comps.next(), comps.next()) else {
        return WakeEventAction::Ignore;
    };
    // Trigger wake on create/rename/modify/meta/coalesced-none (ignore pure unlinks).
    if flags == 0 || (flags & WAKE_APPEAR_MASK) != 0 {
        return WakeEventAction::File(name.to_string_lossy().into_owned());
    }
    WakeEventAction::Ignore
}

// ============================================================================
// DarwinWatcher — PlatformWatcher implementation for watch.rs
// ============================================================================

pub(crate) struct DarwinWatcher {
    runloop: RunLoopHandle,
    watched_roots: Vec<WatchedRoot>,
    active_stream_paths: BTreeSet<PathBuf>,
    needs_reload: bool,
    wake_dir: Option<PathBuf>,
}

impl DarwinWatcher {
    pub(crate) fn new(tx: mpsc::Sender<Msg>) -> Result<Self> {
        let runloop = RunLoopHandle::start(tx)?;
        Ok(Self {
            runloop,
            watched_roots: Vec::new(),
            active_stream_paths: BTreeSet::new(),
            needs_reload: false,
            wake_dir: None,
        })
    }

    pub(crate) fn watch_wake_dir(&mut self, dir: &Path, log: &mut impl FnMut(&str)) {
        let Some(canon) = canonical_dir_path(dir) else {
            log(&format!(
                "not watching {} for the bus's sockets (path unavailable): an ended task feed waits for a tidy",
                dir.display()
            ));
            return;
        };
        if canon.to_str().is_none() {
            log(&format!(
                "not watching {} for the bus's sockets (non-UTF-8 path): an ended task feed waits for a tidy",
                canon.display()
            ));
            return;
        }
        if let Err(e) = self.runloop.set_wake_dir(Some(canon.clone())) {
            log(&format!(
                "not watching {} for the bus's sockets ({e:#}): an ended task feed waits for a tidy",
                dir.display()
            ));
            return;
        }
        self.wake_dir = Some(canon);
    }

    pub(crate) fn watch_initial(&mut self, projects: &[Project], log: &mut impl FnMut(&str)) {
        let _ = self.reconcile_inner(projects, false, log);
        log(&format!(
            "watching {} roots of {} projects via FSEvents",
            self.watched_count(),
            projects.len()
        ));
    }

    pub(crate) fn start(&mut self) -> Result<()> {
        // The dedicated `CFRunLoop` thread is already live since `new()`.
        Ok(())
    }

    pub(crate) fn reconcile(&mut self, projects: &[Project], log: &mut impl FnMut(&str)) {
        let (added, dropped) = self.reconcile_inner(projects, false, log);
        log(&format!(
            "watching {} roots of {} projects via FSEvents ({added} added, {dropped} dropped)",
            self.watched_count(),
            projects.len()
        ));
    }

    pub(crate) fn sync_after_flush(
        &mut self,
        projects: &[Project],
        _flushed_names: &[String],
        log: &mut impl FnMut(&str),
    ) {
        // Only reloads the FSEventStream if the watched project root set changed
        // or a previous stream update needs retry.
        let _ = self.reconcile_inner(projects, false, log);
    }

    pub(crate) fn sync_after_tidy(&mut self, projects: &[Project], log: &mut impl FnMut(&str)) {
        let _ = self.reconcile_inner(projects, false, log);
    }

    pub(crate) fn watched_count(&self) -> usize {
        self.watched_roots
            .iter()
            .filter(|r| self.active_stream_paths.contains(&r.canonical_root))
            .count()
    }

    pub(crate) fn over_limit(&self) -> usize {
        0
    }

    pub(crate) fn ended_message() -> &'static str {
        "FSEvents' runloop stopped"
    }

    fn reconcile_inner(
        &mut self,
        projects: &[Project],
        force_reload: bool,
        log: &mut impl FnMut(&str),
    ) -> (usize, usize) {
        let mut next_roots: Vec<WatchedRoot> = Vec::with_capacity(projects.len());
        let mut seen_canon: BTreeSet<PathBuf> = BTreeSet::new();

        for p in projects {
            if p.path.to_str().is_none() {
                log(&format!(
                    "skipping project {} ({}): non-UTF-8 path cannot be watched by FSEvents",
                    p.name,
                    p.path.display()
                ));
                continue;
            }
            let Some(canon) = canonical_dir_path(&p.path) else {
                continue;
            };
            if canon.to_str().is_none() {
                log(&format!(
                    "skipping project {} ({}): non-UTF-8 canonical path cannot be watched by FSEvents",
                    p.name,
                    canon.display()
                ));
                continue;
            }
            if !seen_canon.insert(canon.clone()) {
                // Keep the latest project name if two entries map to the same canonical root.
                if let Some(existing) = next_roots.iter_mut().find(|r| r.canonical_root == canon) {
                    existing.project_name.clone_from(&p.name);
                    existing.project_path.clone_from(&p.path);
                }
                continue;
            }
            next_roots.push(WatchedRoot {
                canonical_root: canon,
                project_path: p.path.clone(),
                project_name: p.name.clone(),
            });
        }

        let dropped = self
            .watched_roots
            .iter()
            .filter(|old| !seen_canon.contains(&old.canonical_root))
            .count();

        let added = next_roots
            .iter()
            .filter(|new_r| {
                !self.watched_roots.iter().any(|old| {
                    old.canonical_root == new_r.canonical_root
                        && old.project_name == new_r.project_name
                })
            })
            .count();

        if force_reload || self.needs_reload || seen_canon != self.active_stream_paths {
            let paths: Vec<PathBuf> = seen_canon.iter().cloned().collect();
            match self.runloop.set_projects(paths) {
                Ok(()) => {
                    self.active_stream_paths = seen_canon;
                    self.watched_roots = next_roots;
                    self.needs_reload = false;
                    return (added, dropped);
                }
                Err(StreamUpdateError {
                    err,
                    old_stream_alive,
                }) => {
                    self.needs_reload = true;
                    if !old_stream_alive {
                        let lost = self.watched_count();
                        self.active_stream_paths.clear();
                        self.watched_roots.clear();
                        log(&format!(
                            "FSEvents stream update failed ({err:#}); no active stream (watching 0 roots, will retry)"
                        ));
                        return (0, lost);
                    }
                    log(&format!(
                        "FSEvents stream update failed ({err:#}); keeping previous stream watching {} root(s) (will retry)",
                        self.watched_count()
                    ));
                    return (0, 0);
                }
            }
        }

        self.watched_roots = next_roots;
        (added, dropped)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_batch(
        &mut self,
        batch: DarwinBatch,
        projects: &[Project],
        now: Instant,
        feed: &mut Option<FeedRunner>,
        status: &Arc<Mutex<Status>>,
        q: &mut Debounce,
        log: &mut impl FnMut(&str),
    ) {
        match batch.kind {
            StreamKind::WakeDir => {
                let Some(wake_dir) = self.wake_dir.as_deref() else {
                    return;
                };
                let Some(f) = feed.as_mut() else {
                    return;
                };
                let mut need_scan = false;
                for ev in &batch.events {
                    match classify_wake_event(wake_dir, ev) {
                        WakeEventAction::Ignore => {}
                        WakeEventAction::File(name) => f.wake(&name, status),
                        WakeEventAction::ScanDir => need_scan = true,
                    }
                }
                if need_scan && let Ok(rd) = std::fs::read_dir(wake_dir) {
                    for entry in rd.flatten() {
                        let name = entry.file_name().to_string_lossy().into_owned();
                        f.wake(&name, status);
                    }
                }
            }
            StreamKind::Projects => {
                let mut relevant = 0usize;
                let mut reload_roots = false;

                for ev in &batch.events {
                    match classify_project_event(&self.watched_roots, ev) {
                        ProjectEventAction::Ignore => {}
                        ProjectEventAction::DirtyPath { project, path } => {
                            relevant += 1;
                            q.note(&project, Some(path), now);
                        }
                        ProjectEventAction::RescanProject {
                            project,
                            reason,
                            root_changed,
                        } => {
                            relevant += 1;
                            log(&format!("FSEvents {reason} for {project}: queueing rescan"));
                            q.note(&project, None, now);
                            if root_changed {
                                reload_roots = true;
                            }
                        }
                        ProjectEventAction::RescanProjects {
                            projects: affected,
                            reason,
                            root_changed,
                        } => {
                            relevant += 1;
                            log(&format!(
                                "FSEvents {reason}: flushing {} project(s)",
                                affected.len()
                            ));
                            for name in affected {
                                q.note(&name, None, now);
                            }
                            if root_changed {
                                reload_roots = true;
                            }
                        }
                    }
                }

                if reload_roots {
                    let _ = self.reconcile_inner(projects, true, log);
                }

                if relevant > 0
                    && let Ok(mut st) = status.lock()
                {
                    st.events += relevant;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn test_root(name: &str, path: &Path) -> WatchedRoot {
        WatchedRoot {
            canonical_root: path.to_path_buf(),
            project_path: path.to_path_buf(),
            project_name: name.to_string(),
        }
    }

    fn drain_project_events(
        rx: &mpsc::Receiver<Msg>,
        watcher: &mut DarwinWatcher,
        projects: &[Project],
        timeout: Duration,
    ) -> Vec<(String, Vec<PathBuf>)> {
        let deadline = Instant::now() + timeout;
        let status = Arc::new(Mutex::new(Status::default()));
        let mut feed = None;
        let mut q = Debounce::default();
        let mut logs = Vec::new();
        while Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(Instant::now());
            match rx.recv_timeout(rem) {
                Ok(Msg::Fs(batch)) => {
                    watcher.handle_batch(
                        batch,
                        projects,
                        Instant::now(),
                        &mut feed,
                        &status,
                        &mut q,
                        &mut |s| logs.push(s.to_string()),
                    );
                    if !q.is_empty() {
                        break;
                    }
                }
                Ok(_) => {}
                Err(_) => break,
            }
        }
        // Drain any remaining already-queued batches without sleeping.
        while let Ok(Msg::Fs(batch)) = rx.try_recv() {
            watcher.handle_batch(
                batch,
                projects,
                Instant::now(),
                &mut feed,
                &status,
                &mut q,
                &mut |s| logs.push(s.to_string()),
            );
        }
        let instant_settings = crate::config::Watch {
            settle_ms: 0,
            max_wait_ms: 0,
            ..Default::default()
        };
        q.due(Instant::now(), &instant_settings, |_| false)
            .into_iter()
            .map(|(name, paths, _)| (name, paths))
            .collect()
    }

    #[test]
    fn classify_special_flags_and_skip_filtering() {
        let roots = vec![
            test_root("outer", Path::new("/private/tmp/outer")),
            test_root("inner", Path::new("/private/tmp/outer/inner")),
        ];

        // HistoryDone is always ignored.
        assert_eq!(
            classify_project_event(
                &roots,
                &DarwinEvent {
                    path: PathBuf::from("/private/tmp/outer/src/lib.rs"),
                    flags: ffi::K_FS_EVENT_STREAM_EVENT_FLAG_HISTORY_DONE,
                }
            ),
            ProjectEventAction::Ignore
        );

        // MustScanSubDirs on a normal path maps to rescan for the deepest root.
        assert_eq!(
            classify_project_event(
                &roots,
                &DarwinEvent {
                    path: PathBuf::from("/private/tmp/outer/inner/src"),
                    flags: ffi::K_FS_EVENT_STREAM_EVENT_FLAG_MUST_SCAN_SUB_DIRS,
                }
            ),
            ProjectEventAction::RescanProject {
                project: "inner".into(),
                reason: "MustScanSubDirs",
                root_changed: false,
            }
        );

        // MustScanSubDirs confined inside `target/` is ignored.
        assert_eq!(
            classify_project_event(
                &roots,
                &DarwinEvent {
                    path: PathBuf::from("/private/tmp/outer/target/debug"),
                    flags: ffi::K_FS_EVENT_STREAM_EVENT_FLAG_MUST_SCAN_SUB_DIRS,
                }
            ),
            ProjectEventAction::Ignore
        );

        // RootChanged flags root_changed = true for the affected project.
        assert_eq!(
            classify_project_event(
                &roots,
                &DarwinEvent {
                    path: PathBuf::from("/private/tmp/outer"),
                    flags: ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ROOT_CHANGED,
                }
            ),
            ProjectEventAction::RescanProject {
                project: "outer".into(),
                reason: "root changed",
                root_changed: true,
            }
        );

        // Skip directories and secret files are suppressed identically to Linux.
        for skipped in [
            "/private/tmp/outer/target/debug/out",
            "/private/tmp/outer/node_modules/pkg/index.js",
            "/private/tmp/outer/.git/index.lock",
            "/private/tmp/outer/src/.env",
            "/private/tmp/outer/src/foo.rs~",
            "/private/tmp/outer/src/.foo.rs.swp",
        ] {
            assert_eq!(
                classify_project_event(
                    &roots,
                    &DarwinEvent {
                        path: PathBuf::from(skipped),
                        flags: ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CREATED,
                    }
                ),
                ProjectEventAction::Ignore,
                "expected {skipped} to be ignored"
            );
        }

        // Longest-prefix ownership routes nested project paths to `inner`.
        assert_eq!(
            classify_project_event(
                &roots,
                &DarwinEvent {
                    path: PathBuf::from("/private/tmp/outer/inner/src/lib.rs"),
                    flags: ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_MODIFIED,
                }
            ),
            ProjectEventAction::DirtyPath {
                project: "inner".into(),
                path: PathBuf::from("/private/tmp/outer/inner/src/lib.rs"),
            }
        );

        // Component boundary: `/outer2` must never match `/outer`.
        assert_eq!(
            classify_project_event(
                &roots,
                &DarwinEvent {
                    path: PathBuf::from("/private/tmp/outer2/src/lib.rs"),
                    flags: ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_MODIFIED,
                }
            ),
            ProjectEventAction::Ignore
        );
    }

    #[test]
    fn canonical_dir_path_does_not_leak_fds() {
        let t = tempfile::tempdir().unwrap();
        // Exceeds macOS default 256-FD soft limit if `open()` descriptors leaked.
        for _ in 0..400 {
            let canon = canonical_dir_path(t.path()).expect("canonicalize tempdir");
            assert!(canon.is_dir());
        }
    }

    #[test]
    fn live_fsevents_create_modify_delete_rename_and_skip_dirs() {
        let t = tempfile::Builder::new().prefix("aif-").tempdir().unwrap();
        let proj_dir = t.path().join("alpha");
        std::fs::create_dir_all(proj_dir.join("src")).unwrap();
        std::fs::create_dir_all(proj_dir.join("target/debug")).unwrap();
        std::fs::create_dir_all(proj_dir.join("node_modules/pkg")).unwrap();
        std::fs::create_dir_all(proj_dir.join(".git")).unwrap();

        let project = Project {
            name: "alpha".into(),
            path: proj_dir.clone(),
            git: false,
            dirs: vec![proj_dir.clone(), proj_dir.join("src")],
        };
        let projects = vec![project];

        let (tx, rx) = mpsc::channel();
        let mut w = DarwinWatcher::new(tx).expect("start DarwinWatcher");
        let mut logs = Vec::new();
        w.watch_initial(&projects, &mut |s| logs.push(s.to_string()));
        assert_eq!(w.watched_count(), 1, "O(1) FSEvents root watch");

        // 1. File create
        let file_a = proj_dir.join("src/a.rs");
        std::fs::write(&file_a, "fn a() {}\n").unwrap();
        let seen = collect_until(&rx, &mut w, &projects, Duration::from_secs(5), |s| {
            s.contains(&("alpha".to_string(), file_a.clone()))
        });
        assert!(
            seen.contains(&("alpha".to_string(), file_a.clone())),
            "create event missing: {seen:?}"
        );

        // 2. File modify
        std::fs::write(&file_a, "fn a() { let _ = 1; }\n").unwrap();
        let seen = collect_until(&rx, &mut w, &projects, Duration::from_secs(5), |s| {
            s.contains(&("alpha".to_string(), file_a.clone()))
        });
        assert!(
            seen.contains(&("alpha".to_string(), file_a.clone())),
            "modify event missing: {seen:?}"
        );

        // 3. File rename
        let file_b = proj_dir.join("src/b.rs");
        std::fs::rename(&file_a, &file_b).unwrap();
        let seen = collect_until(&rx, &mut w, &projects, Duration::from_secs(5), |s| {
            s.contains(&("alpha".to_string(), file_a.clone()))
                || s.contains(&("alpha".to_string(), file_b.clone()))
        });
        assert!(
            seen.contains(&("alpha".to_string(), file_a))
                || seen.contains(&("alpha".to_string(), file_b.clone())),
            "rename event missing: {seen:?}"
        );

        // 4. File delete
        std::fs::remove_file(&file_b).unwrap();
        let seen = collect_until(&rx, &mut w, &projects, Duration::from_secs(5), |s| {
            s.contains(&("alpha".to_string(), file_b.clone()))
        });
        assert!(
            seen.contains(&("alpha".to_string(), file_b)),
            "delete event missing: {seen:?}"
        );

        // 5. Skipped-dir & swap/secret suppression: write ignored paths, then a
        // sentinel normal file so we know fseventsd has flushed past all of them.
        std::fs::write(proj_dir.join("target/debug/artifact.o"), "bin").unwrap();
        std::fs::write(proj_dir.join("node_modules/pkg/index.js"), "x").unwrap();
        std::fs::write(proj_dir.join(".git/index.lock"), "lock").unwrap();
        std::fs::write(proj_dir.join("src/.env"), "SECRET=1").unwrap();
        std::fs::write(proj_dir.join("src/temp.rs~"), "swap").unwrap();
        let sentinel = proj_dir.join("src/sentinel.rs");
        std::fs::write(&sentinel, "fn ok() {}\n").unwrap();

        let mut seen_paths = BTreeSet::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !seen_paths.contains(&sentinel) && Instant::now() < deadline {
            for (_, paths) in
                drain_project_events(&rx, &mut w, &projects, Duration::from_millis(500))
            {
                seen_paths.extend(paths);
            }
        }
        assert!(
            seen_paths.contains(&sentinel),
            "sentinel missed: {seen_paths:?}"
        );
        for p in &seen_paths {
            let s = p.to_string_lossy();
            assert!(
                !s.contains("target")
                    && !s.contains("node_modules")
                    && !s.contains(".git")
                    && !s.ends_with(".env")
                    && !s.ends_with('~'),
                "ignored path leaked through filter: {p:?}"
            );
        }

        // Verify clean shutdown on Drop.
        let exited = Arc::clone(&w.runloop.exited);
        drop(w);
        assert!(
            exited.load(Ordering::Acquire),
            "CFRunLoop thread must have exited before Drop returned"
        );
    }

    #[test]
    fn live_fsevents_reload_root_change_and_clean_repeated_shutdown() {
        let t = tempfile::Builder::new().prefix("air-").tempdir().unwrap();
        let dir_a = t.path().join("a");
        let dir_b = t.path().join("b");
        std::fs::create_dir_all(dir_a.join("src")).unwrap();
        std::fs::create_dir_all(dir_b.join("src")).unwrap();

        let proj_a = Project {
            name: "a".into(),
            path: dir_a.clone(),
            git: false,
            dirs: vec![dir_a.clone(), dir_a.join("src")],
        };
        let proj_b = Project {
            name: "b".into(),
            path: dir_b.clone(),
            git: false,
            dirs: vec![dir_b.clone(), dir_b.join("src")],
        };

        let (tx, rx) = mpsc::channel();
        let mut w = DarwinWatcher::new(tx).expect("start DarwinWatcher");
        w.watch_initial(std::slice::from_ref(&proj_a), &mut |_| {});

        // Rename project in place: zero dropped roots, new name applied.
        let renamed_a = Project {
            name: "a-renamed".into(),
            ..proj_a.clone()
        };
        let (added, dropped) =
            w.reconcile_inner(std::slice::from_ref(&renamed_a), false, &mut |_| {});
        assert_eq!((added, dropped), (1, 0));
        let f_renamed = dir_a.join("src/r.rs");
        std::fs::write(&f_renamed, "fn r() {}\n").unwrap();
        let got = drain_project_events(
            &rx,
            &mut w,
            std::slice::from_ref(&renamed_a),
            Duration::from_secs(5),
        );
        assert!(
            got.iter().any(|(name, _)| name == "a-renamed"),
            "renamed project should receive events under new name: {got:?}"
        );

        // Reload to drop `a` and watch `b`.
        let (added, dropped) = w.reconcile_inner(std::slice::from_ref(&proj_b), false, &mut |_| {});
        assert_eq!((added, dropped), (1, 1));
        assert_eq!(w.watched_count(), 1);

        // Write to dropped `a` AND active `b`: only `b` must be reported.
        std::fs::write(dir_a.join("src/ignored.rs"), "fn old() {}\n").unwrap();
        let f_b = dir_b.join("src/live.rs");
        std::fs::write(&f_b, "fn b() {}\n").unwrap();

        let seen = collect_until(
            &rx,
            &mut w,
            std::slice::from_ref(&proj_b),
            Duration::from_secs(5),
            |s| s.contains(&("b".to_string(), f_b.clone())),
        );
        assert!(
            seen.contains(&("b".to_string(), f_b)),
            "reloaded root b missed event: {seen:?}"
        );
        assert!(
            !seen
                .iter()
                .any(|(name, _)| name == "a" || name == "a-renamed"),
            "dropped root a should no longer produce events: {seen:?}"
        );

        // Repeated open/watch/drop cycles: every CFRunLoop thread exits cleanly
        // and promptly on Drop with zero leaked threads.
        let first_exited = Arc::clone(&w.runloop.exited);
        drop(w);
        assert!(first_exited.load(Ordering::Acquire));

        let t0 = Instant::now();
        for _ in 0..8 {
            let (tx, _rx) = mpsc::channel();
            let mut cycle = DarwinWatcher::new(tx).expect("cycle start");
            cycle.watch_initial(std::slice::from_ref(&proj_b), &mut |_| {});
            let flag = Arc::clone(&cycle.runloop.exited);
            drop(cycle);
            assert!(
                flag.load(Ordering::Acquire),
                "CFRunLoop thread leaked across drop cycle"
            );
        }
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "8 open/drop cycles took too long: {:?}",
            t0.elapsed()
        );
    }

    #[test]
    fn classify_wake_events_handles_appear_delete_nested_and_rescan() {
        let wake_dir = Path::new("/private/tmp/bus");

        assert_eq!(
            classify_wake_event(
                wake_dir,
                &DarwinEvent {
                    path: wake_dir.join("control.sock"),
                    flags: ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CREATED,
                }
            ),
            WakeEventAction::File("control.sock".into())
        );

        // Pure unlink does not wake the feed.
        assert_eq!(
            classify_wake_event(
                wake_dir,
                &DarwinEvent {
                    path: wake_dir.join("control.sock"),
                    flags: ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_REMOVED,
                }
            ),
            WakeEventAction::Ignore
        );

        // HistoryDone is ignored.
        assert_eq!(
            classify_wake_event(
                wake_dir,
                &DarwinEvent {
                    path: wake_dir.join("control.sock"),
                    flags: ffi::K_FS_EVENT_STREAM_EVENT_FLAG_HISTORY_DONE,
                }
            ),
            WakeEventAction::Ignore
        );

        // Nested files under subdirs are ignored.
        assert_eq!(
            classify_wake_event(
                wake_dir,
                &DarwinEvent {
                    path: wake_dir.join("sub/control.sock"),
                    flags: ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CREATED,
                }
            ),
            WakeEventAction::Ignore
        );

        // MustScanSubDirs triggers a directory scan.
        assert_eq!(
            classify_wake_event(
                wake_dir,
                &DarwinEvent {
                    path: wake_dir.to_path_buf(),
                    flags: ffi::K_FS_EVENT_STREAM_EVENT_FLAG_MUST_SCAN_SUB_DIRS,
                }
            ),
            WakeEventAction::ScanDir
        );
    }

    #[test]
    fn immediate_start_then_drop_stress_never_hangs_or_leaks_threads() {
        let t0 = Instant::now();
        for _ in 0..25 {
            let (tx, _rx) = mpsc::channel();
            let w = DarwinWatcher::new(tx).expect("start DarwinWatcher");
            let exited = Arc::clone(&w.runloop.exited);
            drop(w);
            assert!(
                exited.load(Ordering::Acquire),
                "CFRunLoop thread did not exit before Drop returned"
            );
        }
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "25 immediate start+drop cycles took too long: {:?}",
            t0.elapsed()
        );
    }

    #[test]
    fn live_fsevents_root_changed_queues_rescan_and_reattaches() {
        let t = tempfile::Builder::new().prefix("airc-").tempdir().unwrap();
        let root_dir = t.path().join("proj");
        let moved_dir = t.path().join("proj-moved");
        std::fs::create_dir_all(root_dir.join("src")).unwrap();

        let project = Project {
            name: "proj".into(),
            path: root_dir.clone(),
            git: false,
            dirs: vec![root_dir.clone(), root_dir.join("src")],
        };
        let projects = vec![project];

        let (tx, rx) = mpsc::channel();
        let mut w = DarwinWatcher::new(tx).expect("start DarwinWatcher");
        w.watch_initial(&projects, &mut |_| {});

        // Move the watched root away and recreate it at the same path.
        std::fs::rename(&root_dir, &moved_dir).unwrap();
        std::fs::create_dir_all(root_dir.join("src")).unwrap();

        let got = drain_project_events(&rx, &mut w, &projects, Duration::from_secs(5));
        assert!(
            got.iter().any(|(name, _)| name == "proj"),
            "root move should dirty proj for rescan: {got:?}"
        );

        // After RootChanged triggers stream re-attach, new writes in the
        // recreated root must still be delivered.
        let new_file = root_dir.join("src/after_move.rs");
        std::fs::write(&new_file, "fn after() {}\n").unwrap();
        let seen = collect_until(&rx, &mut w, &projects, Duration::from_secs(5), |s| {
            s.contains(&("proj".to_string(), new_file.clone()))
        });
        assert!(
            seen.contains(&("proj".to_string(), new_file)),
            "re-attached stream missed write after root replace: {seen:?}"
        );

        let exited = Arc::clone(&w.runloop.exited);
        drop(w);
        assert!(exited.load(Ordering::Acquire));
    }

    /// Collects dirty paths from `rx` until `pred` returns `true` or `timeout`
    /// expires (resilient to multi-batch FSEvents delivery).
    fn collect_until(
        rx: &mpsc::Receiver<Msg>,
        watcher: &mut DarwinWatcher,
        projects: &[Project],
        timeout: Duration,
        pred: impl Fn(&BTreeSet<(String, PathBuf)>) -> bool,
    ) -> BTreeSet<(String, PathBuf)> {
        let deadline = Instant::now() + timeout;
        let mut seen = BTreeSet::new();
        while !pred(&seen) && Instant::now() < deadline {
            let rem = deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(250));
            for (name, paths) in drain_project_events(rx, watcher, projects, rem) {
                for p in paths {
                    seen.insert((name.clone(), p));
                }
            }
        }
        seen
    }

    #[test]
    fn metadata_only_flags_are_ignored() {
        let root_path = PathBuf::from("/private/tmp/meta");
        let roots = vec![test_root("meta", &root_path)];
        let cb_roots = vec![CallbackRoot {
            path: root_path.clone(),
            min_event_id: 0,
        }];
        let target = PathBuf::from("/private/tmp/meta/src/lib.rs");

        // D3: metadata-only flags (InodeMetaMod, FinderInfoMod, ChangeOwner,
        // XattrMod) must be dropped both in callback pre-filtering and in
        // classify_project_event.
        let metadata_flags = [
            ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_INODE_META_MOD,
            ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_FINDER_INFO_MOD,
            ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CHANGE_OWNER,
            ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_XATTR_MOD,
            ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_INODE_META_MOD
                | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_XATTR_MOD
                | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_FINDER_INFO_MOD
                | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CHANGE_OWNER,
        ];
        for flags in metadata_flags {
            assert!(
                !should_forward_project_event(&cb_roots, &target, flags, 10),
                "callback filter must drop metadata-only flags {flags:#x}"
            );
            assert_eq!(
                classify_project_event(
                    &roots,
                    &DarwinEvent {
                        path: target.clone(),
                        flags,
                    }
                ),
                ProjectEventAction::Ignore,
                "classify_project_event must ignore metadata-only flags {flags:#x}"
            );
        }

        // Content/structure mutations must survive both callback filter and classifier.
        for flags in [
            ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CREATED,
            ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_REMOVED,
            ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_RENAMED,
            ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_MODIFIED,
            ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CLONED,
        ] {
            assert!(
                should_forward_project_event(&cb_roots, &target, flags, 10),
                "callback filter must forward change flags {flags:#x}"
            );
            assert_eq!(
                classify_project_event(
                    &roots,
                    &DarwinEvent {
                        path: target.clone(),
                        flags,
                    }
                ),
                ProjectEventAction::DirtyPath {
                    project: "meta".into(),
                    path: target.clone(),
                },
                "classify_project_event must accept change flags {flags:#x}"
            );
        }

        // Callback pre-filter also drops skipped directories before queuing.
        assert!(!should_forward_project_event(
            &cb_roots,
            Path::new("/private/tmp/meta/target/debug/out"),
            ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CREATED,
            10,
        ));
        assert!(!should_forward_project_event(
            &cb_roots,
            Path::new("/private/tmp/meta/node_modules/pkg/index.js"),
            ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_MODIFIED,
            10,
        ));

        // End-to-end check through the real `extern "C" fn fsevents_callback`
        // (including `kFSEventStreamEventFlagItemIsFile` = 0x10000 as macOS
        // CoreServices sets it): metadata-only and skip-dir events must be
        // dropped before queuing onto `tx`, while real edits pass through.
        const ITEM_IS_FILE: u32 = 0x0001_0000;
        let (tx, rx) = mpsc::channel();
        let cb_ctx = Rc::new(StreamCallbackCtx {
            kind: StreamKind::Projects,
            tx,
            roots: RefCell::new(cb_roots),
            last_event_id: Cell::new(0),
        });
        let p_xattr = CString::new("/private/tmp/meta/src/xattr_only.rs").unwrap();
        let p_inode = CString::new("/private/tmp/meta/src/inode_only.rs").unwrap();
        let p_finder = CString::new("/private/tmp/meta/src/finder_only.rs").unwrap();
        let p_owner = CString::new("/private/tmp/meta/src/owner_only.rs").unwrap();
        let p_skip = CString::new("/private/tmp/meta/target/debug/build.o").unwrap();
        let p_real = CString::new("/private/tmp/meta/src/real_edit.rs").unwrap();
        let mut c_paths = [
            p_xattr.as_ptr(),
            p_inode.as_ptr(),
            p_finder.as_ptr(),
            p_owner.as_ptr(),
            p_skip.as_ptr(),
            p_real.as_ptr(),
        ];
        let flags = [
            ITEM_IS_FILE | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_XATTR_MOD,
            ITEM_IS_FILE | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_INODE_META_MOD,
            ITEM_IS_FILE | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_FINDER_INFO_MOD,
            ITEM_IS_FILE | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CHANGE_OWNER,
            ITEM_IS_FILE | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CREATED,
            ITEM_IS_FILE | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_MODIFIED,
        ];
        let ids = [1u64, 2, 3, 4, 5, 6];
        fsevents_callback(
            std::ptr::null(),
            Rc::as_ptr(&cb_ctx).cast::<c_void>().cast_mut(),
            c_paths.len(),
            c_paths.as_mut_ptr().cast::<c_void>(),
            flags.as_ptr(),
            ids.as_ptr(),
        );

        let batch = match rx.try_recv().expect("expected forwarded batch") {
            Msg::Fs(b) => b,
            _ => panic!("expected Msg::Fs"),
        };
        assert_eq!(batch.kind, StreamKind::Projects);
        assert_eq!(
            batch.events,
            vec![DarwinEvent {
                path: PathBuf::from("/private/tmp/meta/src/real_edit.rs"),
                flags: ITEM_IS_FILE | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_MODIFIED,
            }],
            "only real_edit.rs should pass callback filtering: {:?}",
            batch.events
        );
        assert!(rx.try_recv().is_err(), "no extra batches should be queued");
    }

    #[test]
    fn failed_stream_create_preserves_old_stream_and_accurate_watched_count() {
        let t = tempfile::Builder::new().prefix("aid1-").tempdir().unwrap();
        let dir_a = t.path().join("a");
        let dir_b = t.path().join("b");
        std::fs::create_dir_all(dir_a.join("src")).unwrap();
        std::fs::create_dir_all(dir_b.join("src")).unwrap();

        let proj_a = Project {
            name: "a".into(),
            path: dir_a.clone(),
            git: false,
            dirs: vec![dir_a.clone(), dir_a.join("src")],
        };
        let proj_b = Project {
            name: "b".into(),
            path: dir_b.clone(),
            git: false,
            dirs: vec![dir_b.clone(), dir_b.join("src")],
        };

        let (tx, rx) = mpsc::channel();
        let mut w = DarwinWatcher::new(tx).expect("start DarwinWatcher");

        // 1. Initial create fails: error is logged, watched_count is 0, and
        // active_stream_paths stays empty so the next reconcile retries.
        w.runloop.fail_next_create.store(true, Ordering::Release);
        let mut logs = Vec::new();
        w.watch_initial(std::slice::from_ref(&proj_a), &mut |s| {
            logs.push(s.to_string())
        });
        assert_eq!(
            w.watched_count(),
            0,
            "failed initial create must report 0 watched roots"
        );
        assert!(w.active_stream_paths.is_empty());
        assert!(w.needs_reload);
        assert!(
            logs.iter().any(|l| l.contains("stream update failed")),
            "failed create must be logged: {logs:?}"
        );

        // Retry succeeds without changing the project list.
        logs.clear();
        w.reconcile(std::slice::from_ref(&proj_a), &mut |s| {
            logs.push(s.to_string())
        });
        assert_eq!(w.watched_count(), 1);
        assert!(!w.needs_reload);

        // 2. Swap failure when adding `b`: old stream watching `a` must stay
        // alive and watched_count must remain 1 (NOT 2, NOT 0).
        w.runloop.fail_next_create.store(true, Ordering::Release);
        logs.clear();
        let both = vec![proj_a.clone(), proj_b.clone()];
        w.reconcile(&both, &mut |s| logs.push(s.to_string()));
        assert_eq!(
            w.watched_count(),
            1,
            "failed swap must keep previous watched_count"
        );
        assert!(w.needs_reload);
        assert!(
            logs.iter().any(|l| l.contains("keeping previous stream")),
            "failed swap should log preservation of old stream: {logs:?}"
        );

        // Verify old stream for `a` is still live and delivering events!
        let f_a = dir_a.join("src/still_alive.rs");
        std::fs::write(&f_a, "fn alive() {}\n").unwrap();
        let seen = collect_until(&rx, &mut w, &both, Duration::from_secs(5), |s| {
            s.contains(&("a".to_string(), f_a.clone()))
        });
        assert!(
            seen.contains(&("a".to_string(), f_a)),
            "surviving old stream must still deliver events: {seen:?}"
        );

        // Next sync retries automatically and starts watching both `a` and `b`.
        w.sync_after_tidy(&both, &mut |s| logs.push(s.to_string()));
        assert_eq!(w.watched_count(), 2);
        assert!(!w.needs_reload);

        // 3. Forced reload (`RootChanged`) failure with unchanged root set sets
        // `needs_reload = true` so the next non-forced reconcile retries.
        w.runloop.fail_next_create.store(true, Ordering::Release);
        logs.clear();
        let _ = w.reconcile_inner(&both, true, &mut |s| logs.push(s.to_string()));
        assert!(w.needs_reload);
        assert_eq!(w.watched_count(), 2);
        assert!(
            logs.iter().any(|l| l.contains("stream update failed")),
            "forced reload failure must be logged: {logs:?}"
        );
        let _ = w.reconcile_inner(&both, false, &mut |s| logs.push(s.to_string()));
        assert!(
            !w.needs_reload,
            "subsequent reconcile must retry failed forced reload even with same roots"
        );

        // 4. Non-UTF-8 bad root is skipped individually (and logged) rather
        // than aborting valid roots; direct `set_projects` with non-UTF-8 also
        // preserves the existing stream.
        let bad_path = PathBuf::from(OsString::from_vec(vec![b'/', b't', b'm', b'p', b'/', 0xff]));
        let bad_proj = Project {
            name: "bad-utf8".into(),
            path: bad_path.clone(),
            git: false,
            dirs: vec![bad_path.clone()],
        };
        logs.clear();
        w.reconcile(&[proj_a.clone(), bad_proj], &mut |s| {
            logs.push(s.to_string())
        });
        assert_eq!(
            w.watched_count(),
            1,
            "valid root must stay watched despite non-UTF-8 sibling"
        );
        assert!(
            logs.iter().any(|l| l.contains("non-UTF-8")),
            "non-UTF-8 root skip must be logged: {logs:?}"
        );

        let err = w
            .runloop
            .set_projects(vec![bad_path])
            .expect_err("CFStringCreateWithBytes must reject non-UTF-8");
        assert!(
            err.old_stream_alive,
            "direct set_projects error must preserve existing stream"
        );
        let f_after_bad = dir_a.join("src/after_bad.rs");
        std::fs::write(&f_after_bad, "fn ok() {}\n").unwrap();
        let seen = collect_until(
            &rx,
            &mut w,
            std::slice::from_ref(&proj_a),
            Duration::from_secs(5),
            |s| s.contains(&("a".to_string(), f_after_bad.clone())),
        );
        assert!(
            seen.contains(&("a".to_string(), f_after_bad)),
            "stream preserved after CFString failure must still deliver events: {seen:?}"
        );
    }

    #[test]
    fn live_fsevents_stream_swap_does_not_drop_events() {
        let t = tempfile::Builder::new().prefix("aid2-").tempdir().unwrap();
        let dir_a = t.path().join("a");
        let dir_b = t.path().join("b");
        std::fs::create_dir_all(dir_a.join("src")).unwrap();
        std::fs::create_dir_all(dir_b.join("src")).unwrap();

        let proj_a = Project {
            name: "a".into(),
            path: dir_a.clone(),
            git: false,
            dirs: vec![dir_a.clone(), dir_a.join("src")],
        };
        let proj_b = Project {
            name: "b".into(),
            path: dir_b.clone(),
            git: false,
            dirs: vec![dir_b.clone(), dir_b.join("src")],
        };
        let only_a = vec![proj_a.clone()];
        let both = vec![proj_a.clone(), proj_b.clone()];

        let (tx, rx) = mpsc::channel();
        let mut w = DarwinWatcher::new(tx).expect("start DarwinWatcher");
        w.watch_initial(&only_a, &mut |_| {});

        // 1. Write immediately before a stream swap (still within fseventsd's
        // 10 ms buffer) and immediately after: neither may be lost.
        let before_swap = dir_a.join("src/before_swap.rs");
        std::fs::write(&before_swap, "fn before() {}\n").unwrap();
        w.reconcile(&both, &mut |_| {});
        let after_swap = dir_a.join("src/after_swap.rs");
        let in_b = dir_b.join("src/in_b.rs");
        std::fs::write(&after_swap, "fn after() {}\n").unwrap();
        std::fs::write(&in_b, "fn b() {}\n").unwrap();

        let seen = collect_until(&rx, &mut w, &both, Duration::from_secs(5), |s| {
            s.contains(&("a".to_string(), before_swap.clone()))
                && s.contains(&("a".to_string(), after_swap.clone()))
                && s.contains(&("b".to_string(), in_b.clone()))
        });
        assert!(
            seen.contains(&("a".to_string(), before_swap)),
            "event buffered right before swap was lost: {seen:?}"
        );
        assert!(
            seen.contains(&("a".to_string(), after_swap)),
            "event right after swap was lost: {seen:?}"
        );
        assert!(
            seen.contains(&("b".to_string(), in_b)),
            "event in newly added root b was lost: {seen:?}"
        );

        // 2. Concurrent writes to `a` while swapping `[a, b]` <-> `[a]` three
        // times: every single file written during the swaps must be delivered.
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let writer_barrier = Arc::clone(&barrier);
        let writer_dir = dir_a.join("src");
        let expected: Vec<PathBuf> = (0..20)
            .map(|i| writer_dir.join(format!("swap_{i}.rs")))
            .collect();
        let writer_files = expected.clone();
        let writer = std::thread::spawn(move || {
            writer_barrier.wait();
            for (i, path) in writer_files.iter().enumerate() {
                std::fs::write(path, format!("fn s{i}() {{}}\n")).unwrap();
                std::thread::sleep(Duration::from_millis(2));
            }
        });

        barrier.wait();
        w.reconcile(&only_a, &mut |_| {});
        w.reconcile(&both, &mut |_| {});
        w.reconcile(&only_a, &mut |_| {});
        w.reconcile(&both, &mut |_| {});
        writer.join().unwrap();

        let seen = collect_until(&rx, &mut w, &both, Duration::from_secs(5), |s| {
            expected
                .iter()
                .all(|p| s.contains(&("a".to_string(), p.clone())))
        });
        for p in &expected {
            assert!(
                seen.contains(&("a".to_string(), p.clone())),
                "concurrent swap dropped event for {}: {seen:?}",
                p.display()
            );
        }
    }

    #[test]
    fn unexpected_runloop_exit_drains_commands_without_hanging() {
        let (tx, rx) = mpsc::channel();
        let w = DarwinWatcher::new(tx).expect("start DarwinWatcher");

        // Stop the CFRunLoop directly without going through Shutdown.
        // SAFETY: `CFRunLoopStop` is thread-safe and `w` retains `runloop`.
        unsafe { ffi::CFRunLoopStop(w.runloop.runloop.0) };

        // The thread must emit `Msg::FsEnded` and close/drain its queue.
        let msg = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("expected Msg::FsEnded after unexpected CFRunLoopStop");
        assert!(matches!(msg, Msg::FsEnded));

        // Subsequent commands must return Err immediately (never block forever).
        let t0 = Instant::now();
        assert!(w.runloop.set_projects(Vec::new()).is_err());
        assert!(w.runloop.set_wake_dir(None).is_err());
        assert!(
            t0.elapsed() < Duration::from_secs(1),
            "commands on exited runloop took too long: {:?}",
            t0.elapsed()
        );
    }
}
