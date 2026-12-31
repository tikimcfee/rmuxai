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

use std::cell::Cell;
use std::collections::{BTreeSet, VecDeque};
use std::ffi::{CStr, CString, OsStr, OsString, c_char, c_void};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Component, Path, PathBuf};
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
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_FINDER_INFO_MOD: FSEventStreamEventFlags =
        0x0000_2000;
    pub const K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CHANGE_OWNER: FSEventStreamEventFlags = 0x0000_4000;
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
const ITEM_CHANGE_MASK: u32 = ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CREATED
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_REMOVED
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_INODE_META_MOD
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_RENAMED
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_MODIFIED
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_FINDER_INFO_MOD
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_CHANGE_OWNER
    | ffi::K_FS_EVENT_STREAM_EVENT_FLAG_ITEM_XATTR_MOD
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

enum Command {
    SetProjects {
        paths: Vec<PathBuf>,
        ack: mpsc::SyncSender<Result<()>>,
    },
    SetWakeDir {
        path: Option<PathBuf>,
        ack: mpsc::SyncSender<Result<()>>,
    },
    Shutdown,
}

struct StreamCallbackCtx {
    kind: StreamKind,
    tx: mpsc::Sender<Msg>,
    /// Set to `true` only during the initial `FSEventStreamFlushSync` right
    /// after `FSEventStreamStart`, draining any pre-watermark events cleanly
    /// without delivering stale pre-start noise.
    suppress_flush: Cell<bool>,
}

struct ThreadState {
    runloop: ffi::CFRunLoopRef,
    cmds: Arc<Mutex<VecDeque<Command>>>,
    shutting_down: Arc<AtomicBool>,
    tx: mpsc::Sender<Msg>,
    projects_stream: Option<ffi::FSEventStreamRef>,
    wake_stream: Option<ffi::FSEventStreamRef>,
    /// Pinned contexts passed as `FSEventStreamContext.info`. Both live inside
    /// `ThreadState` and are dropped strictly AFTER `stop_and_release_stream`
    /// runs on the same `CFRunLoop` thread, so callbacks never see dangling state.
    projects_cb_ctx: Box<StreamCallbackCtx>,
    wake_cb_ctx: Box<StreamCallbackCtx>,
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
/// `FSEventStreamRef` on the owning `CFRunLoop` thread.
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

/// Creates, schedules, starts, and synchronously watermarks one `FSEventStream`
/// covering `paths` on `runloop`. Returns `Ok(None)` when `paths` is empty.
unsafe fn create_and_start_stream(
    paths: &[PathBuf],
    cb_ctx: &StreamCallbackCtx,
    runloop: ffi::CFRunLoopRef,
) -> Result<Option<ffi::FSEventStreamRef>> {
    if paths.is_empty() {
        return Ok(None);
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
        info: (cb_ctx as *const StreamCallbackCtx)
            .cast::<c_void>()
            .cast_mut(),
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
            ffi::K_FS_EVENT_STREAM_EVENT_ID_SINCE_NOW,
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

    // Establish the fseventsd startup watermark synchronously before returning,
    // suppressing any pre-start boundary events during this flush.
    cb_ctx.suppress_flush.set(true);
    // SAFETY: `stream` is started and scheduled on this thread's runloop.
    unsafe { ffi::FSEventStreamFlushSync(stream) };
    cb_ctx.suppress_flush.set(false);

    Ok(Some(stream))
}

/// CoreServices `FSEventStreamCallback`: runs synchronously on the dedicated
/// `CFRunLoop` thread and forwards raw `(path, flags)` batches into `watch.rs`.
extern "C" fn fsevents_callback(
    _stream_ref: ffi::ConstFSEventStreamRef,
    client_callback_info: *mut c_void,
    num_events: usize,
    event_paths: *mut c_void,
    event_flags: *const ffi::FSEventStreamEventFlags,
    _event_ids: *const ffi::FSEventStreamEventId,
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
        if ctx.suppress_flush.get() {
            return;
        }

        let paths_ptr = event_paths as *const *const c_char;
        let mut events = Vec::with_capacity(num_events);
        for i in 0..num_events {
            // SAFETY: CoreServices guarantees `event_paths` and `event_flags`
            // each contain `num_events` valid elements for the callback duration.
            let c_path = unsafe { *paths_ptr.add(i) };
            let flags = unsafe { *event_flags.add(i) };
            if c_path.is_null() {
                continue;
            }
            // SAFETY: CoreServices supplies NUL-terminated C path strings when
            // `kFSEventStreamCreateFlagUseCFTypes` is not set.
            let bytes = unsafe { CStr::from_ptr(c_path) }.to_bytes();
            if bytes.is_empty() {
                continue;
            }
            let path = PathBuf::from(OsStr::from_bytes(bytes));
            events.push(DarwinEvent { path, flags });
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
                q.pop_front()
            };
            let Some(cmd) = cmd else {
                break;
            };
            match cmd {
                Command::SetProjects { paths, ack } => {
                    // SAFETY: running on the owning `CFRunLoop` thread.
                    unsafe { stop_and_release_stream(&mut state.projects_stream) };
                    // SAFETY: `projects_cb_ctx` outlives the created stream.
                    let res = unsafe {
                        create_and_start_stream(&paths, &state.projects_cb_ctx, state.runloop)
                    };
                    match res {
                        Ok(stream) => {
                            state.projects_stream = stream;
                            let _ = ack.send(Ok(()));
                        }
                        Err(e) => {
                            let _ = ack.send(Err(e));
                        }
                    }
                }
                Command::SetWakeDir { path, ack } => {
                    // SAFETY: running on the owning `CFRunLoop` thread.
                    unsafe { stop_and_release_stream(&mut state.wake_stream) };
                    let slice: Vec<PathBuf> = path.into_iter().collect();
                    // SAFETY: `wake_cb_ctx` outlives the created stream.
                    let res = unsafe {
                        create_and_start_stream(&slice, &state.wake_cb_ctx, state.runloop)
                    };
                    match res {
                        Ok(stream) => {
                            state.wake_stream = stream;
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
    cmds: Arc<Mutex<VecDeque<Command>>>,
    shutting_down: Arc<AtomicBool>,
    #[cfg(test)]
    exited: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl RunLoopHandle {
    fn start(tx: mpsc::Sender<Msg>) -> Result<Self> {
        let cmds = Arc::new(Mutex::new(VecDeque::new()));
        let shutting_down = Arc::new(AtomicBool::new(false));
        #[cfg(test)]
        let exited = Arc::new(AtomicBool::new(false));
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(SendPtr, SendPtr)>>(1);

        let thread_cmds = Arc::clone(&cmds);
        let thread_shutting_down = Arc::clone(&shutting_down);
        #[cfg(test)]
        let thread_exited = Arc::clone(&exited);

        let thread = std::thread::Builder::new()
            .name("agent-index-fsevents".into())
            .spawn(move || {
                #[cfg(test)]
                let _exit_guard = ExitFlagGuard(thread_exited);

                // SAFETY: returns this thread's CFRunLoop (always non-null).
                let rl = unsafe { ffi::CFRunLoopGetCurrent() };
                // Retain once for this thread's own cleanup and once for the handle.
                // SAFETY: `rl` is a valid CFRunLoopRef.
                unsafe {
                    ffi::CFRetain(rl);
                    ffi::CFRetain(rl);
                }

                let projects_cb_ctx = Box::new(StreamCallbackCtx {
                    kind: StreamKind::Projects,
                    tx: tx.clone(),
                    suppress_flush: Cell::new(false),
                });
                let wake_cb_ctx = Box::new(StreamCallbackCtx {
                    kind: StreamKind::WakeDir,
                    tx: tx.clone(),
                    suppress_flush: Cell::new(false),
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

    fn set_projects(&self, paths: Vec<PathBuf>) -> Result<()> {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        self.cmds
            .lock()
            .map_err(|_| anyhow!("FSEvents command queue poisoned"))?
            .push_back(Command::SetProjects { paths, ack: ack_tx });
        self.wake();
        ack_rx
            .recv()
            .map_err(|_| anyhow!("FSEvents runloop thread stopped during reload"))?
    }

    fn set_wake_dir(&self, path: Option<PathBuf>) -> Result<()> {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        self.cmds
            .lock()
            .map_err(|_| anyhow!("FSEvents command queue poisoned"))?
            .push_back(Command::SetWakeDir { path, ack: ack_tx });
        self.wake();
        ack_rx
            .recv()
            .map_err(|_| anyhow!("FSEvents runloop thread stopped during wake-dir setup"))?
    }
}

impl Drop for RunLoopHandle {
    fn drop(&mut self) {
        self.shutting_down.store(true, Ordering::Release);
        if let Ok(mut q) = self.cmds.lock() {
            q.push_back(Command::Shutdown);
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
    wake_dir: Option<PathBuf>,
}

impl DarwinWatcher {
    pub(crate) fn new(tx: mpsc::Sender<Msg>) -> Result<Self> {
        let runloop = RunLoopHandle::start(tx)?;
        Ok(Self {
            runloop,
            watched_roots: Vec::new(),
            active_stream_paths: BTreeSet::new(),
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
        let _ = self.reconcile_inner(projects, false);
        log(&format!(
            "watching {} roots of {} projects via FSEvents",
            self.watched_roots.len(),
            projects.len()
        ));
    }

    pub(crate) fn start(&mut self) -> Result<()> {
        // The dedicated `CFRunLoop` thread is already live since `new()`.
        Ok(())
    }

    pub(crate) fn reconcile(&mut self, projects: &[Project], log: &mut impl FnMut(&str)) {
        let (added, dropped) = self.reconcile_inner(projects, false);
        log(&format!(
            "watching {} roots of {} projects via FSEvents ({added} added, {dropped} dropped)",
            self.watched_roots.len(),
            projects.len()
        ));
    }

    pub(crate) fn sync_after_flush(&mut self, projects: &[Project], _flushed_names: &[String]) {
        // Only reloads the FSEventStream if the watched project root set changed.
        let _ = self.reconcile_inner(projects, false);
    }

    pub(crate) fn sync_after_tidy(&mut self, projects: &[Project]) {
        let _ = self.reconcile_inner(projects, false);
    }

    pub(crate) fn watched_count(&self) -> usize {
        self.watched_roots.len()
    }

    pub(crate) fn over_limit(&self) -> usize {
        0
    }

    pub(crate) fn ended_message() -> &'static str {
        "FSEvents' runloop stopped"
    }

    fn reconcile_inner(&mut self, projects: &[Project], force_reload: bool) -> (usize, usize) {
        let mut next_roots: Vec<WatchedRoot> = Vec::with_capacity(projects.len());
        let mut seen_canon: BTreeSet<PathBuf> = BTreeSet::new();

        for p in projects {
            let Some(canon) = canonical_dir_path(&p.path) else {
                continue;
            };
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

        if force_reload || seen_canon != self.active_stream_paths {
            let paths: Vec<PathBuf> = seen_canon.iter().cloned().collect();
            if self.runloop.set_projects(paths).is_ok() {
                self.active_stream_paths = seen_canon;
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
    ) -> bool {
        match batch.kind {
            StreamKind::WakeDir => {
                let Some(wake_dir) = self.wake_dir.as_deref() else {
                    return false;
                };
                let Some(f) = feed.as_mut() else {
                    return false;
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
                false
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
                    let _ = self.reconcile_inner(projects, true);
                }

                if relevant == 0 {
                    return false;
                }
                if let Ok(mut st) = status.lock() {
                    st.events += relevant;
                }
                true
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
        let got = drain_project_events(&rx, &mut w, &projects, Duration::from_secs(5));
        assert!(
            got.iter()
                .any(|(name, paths)| name == "alpha" && paths.contains(&file_a)),
            "create event missing: {got:?}"
        );

        // 2. File modify
        std::fs::write(&file_a, "fn a() { let _ = 1; }\n").unwrap();
        let got = drain_project_events(&rx, &mut w, &projects, Duration::from_secs(5));
        assert!(
            got.iter()
                .any(|(name, paths)| name == "alpha" && paths.contains(&file_a)),
            "modify event missing: {got:?}"
        );

        // 3. File rename
        let file_b = proj_dir.join("src/b.rs");
        std::fs::rename(&file_a, &file_b).unwrap();
        let got = drain_project_events(&rx, &mut w, &projects, Duration::from_secs(5));
        assert!(
            got.iter().any(|(name, paths)| {
                name == "alpha" && (paths.contains(&file_a) || paths.contains(&file_b))
            }),
            "rename event missing: {got:?}"
        );

        // 4. File delete
        std::fs::remove_file(&file_b).unwrap();
        let got = drain_project_events(&rx, &mut w, &projects, Duration::from_secs(5));
        assert!(
            got.iter()
                .any(|(name, paths)| name == "alpha" && paths.contains(&file_b)),
            "delete event missing: {got:?}"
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
        let (added, dropped) = w.reconcile_inner(std::slice::from_ref(&renamed_a), false);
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
        let (added, dropped) = w.reconcile_inner(std::slice::from_ref(&proj_b), false);
        assert_eq!((added, dropped), (1, 1));
        assert_eq!(w.watched_count(), 1);

        // Write to dropped `a` AND active `b`: only `b` must be reported.
        std::fs::write(dir_a.join("src/ignored.rs"), "fn old() {}\n").unwrap();
        let f_b = dir_b.join("src/live.rs");
        std::fs::write(&f_b, "fn b() {}\n").unwrap();

        let got = drain_project_events(
            &rx,
            &mut w,
            std::slice::from_ref(&proj_b),
            Duration::from_secs(5),
        );
        assert!(
            got.iter()
                .any(|(name, paths)| name == "b" && paths.contains(&f_b)),
            "reloaded root b missed event: {got:?}"
        );
        assert!(
            !got.iter()
                .any(|(name, _)| name == "a" || name == "a-renamed"),
            "dropped root a should no longer produce events: {got:?}"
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
        let got = drain_project_events(&rx, &mut w, &projects, Duration::from_secs(5));
        assert!(
            got.iter()
                .any(|(name, paths)| name == "proj" && paths.contains(&new_file)),
            "re-attached stream missed write after root replace: {got:?}"
        );

        let exited = Arc::clone(&w.runloop.exited);
        drop(w);
        assert!(exited.load(Ordering::Acquire));
    }
}
