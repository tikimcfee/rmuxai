//! macOS OS wake (IOKit `IORegisterForSystemPower`) and network-change
//! (`NWPathMonitor`) listeners for `agent-busd`.
//!
//! Uses IOKit `IORegisterForSystemPower` rather than `NSWorkspaceDidWakeNotification`
//! because `agent-busd` is a headless daemon with no `NSApplication`, AppKit main run
//! loop, or WindowServer session (Apple Technical Q&A QA1340).

use std::ffi::{c_char, c_void};
use std::ptr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, mpsc as std_mpsc};
use std::thread::JoinHandle;
use std::time::Duration;

use block2::{Block, RcBlock};
use tokio::sync::mpsc;

use crate::probe::{ProbeEvent, ProbeReason};

/// Per-listener upper bound for stopping each macOS OS listener
/// (`IORegisterForSystemPower` and `NWPathMonitor`) during `agent-busd`
/// shutdown. Both cancellations are initiated concurrently before waiting so
/// a stalled listener cannot starve the other, and each receives its own
/// independent deadline.
const OS_STOP_TIMEOUT: Duration = Duration::from_secs(1);

// --- CoreFoundation & IOKit FFI ---

type CFAllocatorRef = *const c_void;
type CFIndex = isize;
type CFRunLoopRef = *mut c_void;
type CFRunLoopSourceRef = *mut c_void;
type CFStringRef = *const c_void;
type IoConnect = u32;
type IoObject = u32;
type IoService = u32;
type IONotificationPortRef = *mut c_void;

type IOServiceInterestCallback = unsafe extern "C" fn(
    refcon: *mut c_void,
    service: IoService,
    message_type: u32,
    message_argument: *mut c_void,
);

/// `<IOKit/IOMessage.h>` (`iokit_common_msg(x) = 0xe000_0000 | x`).
const K_IO_MESSAGE_CAN_SYSTEM_SLEEP: u32 = 0xe000_0270;
const K_IO_MESSAGE_SYSTEM_WILL_SLEEP: u32 = 0xe000_0280;
const K_IO_MESSAGE_SYSTEM_HAS_POWERED_ON: u32 = 0xe000_0300;

#[repr(C)]
struct CFRunLoopSourceContext {
    version: CFIndex,
    info: *mut c_void,
    retain: Option<unsafe extern "C" fn(*const c_void) -> *const c_void>,
    release: Option<unsafe extern "C" fn(*const c_void)>,
    copy_description: Option<unsafe extern "C" fn(*const c_void) -> CFStringRef>,
    equal: Option<unsafe extern "C" fn(*const c_void, *const c_void) -> u8>,
    hash: Option<unsafe extern "C" fn(*const c_void) -> usize>,
    schedule: Option<unsafe extern "C" fn(*mut c_void, CFRunLoopRef, CFStringRef)>,
    cancel: Option<unsafe extern "C" fn(*mut c_void, CFRunLoopRef, CFStringRef)>,
    perform: Option<unsafe extern "C" fn(*mut c_void)>,
}

#[link(name = "CoreFoundation", kind = "framework")]
unsafe extern "C" {
    static kCFRunLoopCommonModes: CFStringRef;
    fn CFRunLoopGetCurrent() -> CFRunLoopRef;
    fn CFRunLoopRun();
    fn CFRunLoopStop(rl: CFRunLoopRef);
    fn CFRunLoopWakeUp(rl: CFRunLoopRef);
    fn CFRunLoopAddSource(rl: CFRunLoopRef, source: CFRunLoopSourceRef, mode: CFStringRef);
    fn CFRunLoopRemoveSource(rl: CFRunLoopRef, source: CFRunLoopSourceRef, mode: CFStringRef);
    fn CFRunLoopSourceCreate(
        allocator: CFAllocatorRef,
        order: CFIndex,
        context: *mut CFRunLoopSourceContext,
    ) -> CFRunLoopSourceRef;
    fn CFRunLoopSourceSignal(source: CFRunLoopSourceRef);
    fn CFRunLoopSourceInvalidate(source: CFRunLoopSourceRef);
    fn CFRetain(cf: *const c_void) -> *const c_void;
    fn CFRelease(cf: *const c_void);
}

#[link(name = "IOKit", kind = "framework")]
unsafe extern "C" {
    fn IORegisterForSystemPower(
        refcon: *mut c_void,
        the_port_ref: *mut IONotificationPortRef,
        callback: IOServiceInterestCallback,
        notifier: *mut IoObject,
    ) -> IoConnect;
    fn IODeregisterForSystemPower(notifier: *mut IoObject) -> i32;
    fn IOAllowPowerChange(kernel_port: IoConnect, notification_id: isize) -> i32;
    fn IOServiceClose(connect: IoConnect) -> i32;
    fn IONotificationPortGetRunLoopSource(notify: IONotificationPortRef) -> CFRunLoopSourceRef;
    fn IONotificationPortDestroy(notify: IONotificationPortRef);
}

// --- Network.framework & libdispatch FFI ---

type DispatchQueueRef = *mut c_void;
type NwPathMonitorRef = *mut c_void;
type NwPathRef = *mut c_void;

unsafe extern "C" {
    fn dispatch_queue_create(label: *const c_char, attr: *const c_void) -> DispatchQueueRef;
    fn dispatch_release(object: *mut c_void);
}

#[link(name = "Network", kind = "framework")]
unsafe extern "C" {
    fn nw_path_monitor_create() -> NwPathMonitorRef;
    fn nw_path_monitor_set_queue(monitor: NwPathMonitorRef, queue: DispatchQueueRef);
    fn nw_path_monitor_set_update_handler(
        monitor: NwPathMonitorRef,
        handler: *const Block<dyn Fn(NwPathRef)>,
    );
    fn nw_path_monitor_set_cancel_handler(
        monitor: NwPathMonitorRef,
        handler: *const Block<dyn Fn()>,
    );
    fn nw_path_monitor_start(monitor: NwPathMonitorRef);
    fn nw_path_monitor_cancel(monitor: NwPathMonitorRef);
    fn nw_path_is_equal(path: NwPathRef, other_path: NwPathRef) -> bool;
    fn nw_path_get_status(path: NwPathRef) -> i32;
    fn nw_path_uses_interface_type(path: NwPathRef, interface_type: i32) -> bool;
    fn nw_retain(obj: *mut c_void) -> *mut c_void;
    fn nw_release(obj: *mut c_void);
}

/// `nw_path_status_t` values from `<Network/path.h>`.
fn nw_path_status_str(status: i32) -> &'static str {
    match status {
        0 => "invalid",
        1 => "satisfied",
        2 => "unsatisfied",
        3 => "satisfiable",
        _ => "unknown",
    }
}

/// `nw_interface_type_t` values from `<Network/interface.h>`.
const NW_IFACE_TYPES: &[(i32, &str)] = &[
    (1, "wifi"),
    (3, "wired"),
    (2, "cellular"),
    (4, "loopback"),
    (0, "other"),
];

fn nw_path_interfaces_str(path: NwPathRef) -> String {
    let mut names = Vec::new();
    for &(ty, label) in NW_IFACE_TYPES {
        // SAFETY: `path` is a non-null valid `nw_path_t` passed to the update handler.
        if unsafe { nw_path_uses_interface_type(path, ty) } {
            names.push(label);
        }
    }
    if names.is_empty() {
        "none".to_string()
    } else {
        names.join(",")
    }
}

/// Active OS event listeners; call [`OsListeners::stop`] on shutdown.
pub struct OsListeners {
    power: Option<PowerListener>,
    path_monitor: Option<PathMonitor>,
}

impl OsListeners {
    pub fn start(probe_tx: mpsc::Sender<ProbeEvent>) -> Self {
        let power = start_power_listener(probe_tx.clone());
        let path_monitor = start_path_monitor(probe_tx);
        Self {
            power,
            path_monitor,
        }
    }

    pub async fn stop(mut self) {
        let power = self.power.take();
        let path_monitor = self.path_monitor.take();
        let _ = tokio::task::spawn_blocking(move || stop_listeners(power, path_monitor)).await;
    }
}

impl Drop for OsListeners {
    fn drop(&mut self) {
        stop_listeners(self.power.take(), self.path_monitor.take());
    }
}

fn stop_listeners(power: Option<PowerListener>, path_monitor: Option<PathMonitor>) {
    // Initiate both teardowns concurrently before waiting so each framework
    // can finish while the other is stopping, then give each its own deadline.
    if let Some(p) = &power {
        p.begin_stop();
    }
    if let Some(m) = &path_monitor {
        m.begin_stop();
    }
    if let Some(p) = power {
        p.finish_stop(OS_STOP_TIMEOUT);
    }
    if let Some(m) = path_monitor {
        m.finish_stop(OS_STOP_TIMEOUT);
    }
}

// --- IOKit sleep/wake listener ---

struct PowerContext {
    root_port: AtomicU32,
    probe_tx: mpsc::Sender<ProbeEvent>,
}

struct RunLoopStopHandle {
    rl: CFRunLoopRef,
    stop_source: CFRunLoopSourceRef,
}

// SAFETY: `CFRunLoopRef` and `CFRunLoopSourceRef` are explicitly thread-safe for
// `CFRunLoopSourceSignal` and `CFRunLoopWakeUp`, and both are retained for this handle.
unsafe impl Send for RunLoopStopHandle {}

impl RunLoopStopHandle {
    fn signal_stop(&self) {
        // SAFETY: `stop_source` and `rl` are retained valid CoreFoundation objects.
        unsafe {
            CFRunLoopSourceSignal(self.stop_source);
            CFRunLoopWakeUp(self.rl);
        }
    }
}

impl Drop for RunLoopStopHandle {
    fn drop(&mut self) {
        // SAFETY: balances the `CFRetain` calls made before sending across threads.
        unsafe {
            CFRelease(self.stop_source.cast::<c_void>());
            CFRelease(self.rl.cast::<c_void>());
        }
    }
}

struct PowerListener {
    stop_handle: RunLoopStopHandle,
    done_rx: std_mpsc::Receiver<()>,
    thread: Option<JoinHandle<()>>,
}

impl PowerListener {
    fn begin_stop(&self) {
        self.stop_handle.signal_stop();
    }

    fn finish_stop(mut self, timeout: Duration) {
        match self.done_rx.recv_timeout(timeout) {
            Ok(()) | Err(std_mpsc::RecvTimeoutError::Disconnected) => {
                if let Some(handle) = self.thread.take() {
                    let _ = handle.join();
                }
            }
            Err(std_mpsc::RecvTimeoutError::Timeout) => {
                tracing::warn!(
                    timeout_ms = timeout.as_millis() as u64,
                    "IOKit power listener stop timed out during shutdown; detaching"
                );
                let _ = self.thread.take();
            }
        }
    }
}

unsafe extern "C" fn stop_source_perform(_info: *mut c_void) {
    // SAFETY: invoked on the power listener's own CFRunLoop thread.
    unsafe {
        CFRunLoopStop(CFRunLoopGetCurrent());
    }
}

unsafe extern "C" fn power_callback(
    refcon: *mut c_void,
    _service: IoService,
    message_type: u32,
    message_argument: *mut c_void,
) {
    if refcon.is_null() {
        return;
    }
    // SAFETY: `refcon` points to the live `PowerContext` boxed for the thread's lifetime.
    let ctx = unsafe { &*(refcon as *const PowerContext) };
    match message_type {
        K_IO_MESSAGE_CAN_SYSTEM_SLEEP | K_IO_MESSAGE_SYSTEM_WILL_SLEEP => {
            let port = ctx.root_port.load(Ordering::Acquire);
            if port != 0 {
                // Must acknowledge immediately or macOS stalls sleep for 30 s.
                // SAFETY: `port` is the active `IORegisterForSystemPower` root port.
                unsafe {
                    let _ = IOAllowPowerChange(port, message_argument as isize);
                }
            }
            if message_type == K_IO_MESSAGE_SYSTEM_WILL_SLEEP {
                let (probe_seq, since_probe_ms) = crate::probe::since_last_probe();
                tracing::info!(
                    msg = "will_sleep",
                    probe_seq,
                    since_probe_ms,
                    "wake-timeline: os_wake"
                );
            }
        }
        K_IO_MESSAGE_SYSTEM_HAS_POWERED_ON => {
            let (probe_seq, since_probe_ms) = crate::probe::since_last_probe();
            let _ = ctx.probe_tx.try_send(ProbeEvent::new(ProbeReason::Wake));
            tracing::info!(
                msg = "powered_on",
                probe_seq,
                since_probe_ms,
                "wake-timeline: os_wake"
            );
        }
        _ => {}
    }
}

fn start_power_listener(probe_tx: mpsc::Sender<ProbeEvent>) -> Option<PowerListener> {
    let (ready_tx, ready_rx) = std_mpsc::sync_channel::<Option<RunLoopStopHandle>>(1);
    let (done_tx, done_rx) = std_mpsc::sync_channel::<()>(1);
    let thread = match std::thread::Builder::new()
        .name("busd-iokit-power".to_string())
        .spawn(move || {
            let _done_guard = done_tx;
            let ctx = Box::new(PowerContext {
                root_port: AtomicU32::new(0),
                probe_tx,
            });
            let refcon = (&*ctx as *const PowerContext) as *mut c_void;

            let mut notify_port: IONotificationPortRef = ptr::null_mut();
            let mut notifier: IoObject = 0;

            // SAFETY: all pointers are valid; `ctx` outlives `IODeregisterForSystemPower`.
            let root_port = unsafe {
                IORegisterForSystemPower(refcon, &mut notify_port, power_callback, &mut notifier)
            };
            if root_port == 0 || notify_port.is_null() {
                tracing::warn!(
                    "IOKit IORegisterForSystemPower failed; continuing without sleep/wake listener"
                );
                let _ = ready_tx.send(None);
                return;
            }
            ctx.root_port.store(root_port, Ordering::Release);

            // SAFETY: creating CoreFoundation run loop sources on the current thread.
            unsafe {
                let rl = CFRunLoopGetCurrent();
                let power_source = IONotificationPortGetRunLoopSource(notify_port);
                let mut src_ctx = CFRunLoopSourceContext {
                    version: 0,
                    info: ptr::null_mut(),
                    retain: None,
                    release: None,
                    copy_description: None,
                    equal: None,
                    hash: None,
                    schedule: None,
                    cancel: None,
                    perform: Some(stop_source_perform),
                };
                let stop_source = CFRunLoopSourceCreate(ptr::null(), 0, &mut src_ctx);
                if power_source.is_null() || stop_source.is_null() {
                    if !stop_source.is_null() {
                        CFRelease(stop_source.cast::<c_void>());
                    }
                    let _ = IODeregisterForSystemPower(&mut notifier);
                    let _ = IOServiceClose(root_port);
                    IONotificationPortDestroy(notify_port);
                    tracing::warn!(
                        "IOKit run loop setup failed; continuing without sleep/wake listener"
                    );
                    let _ = ready_tx.send(None);
                    return;
                }

                CFRunLoopAddSource(rl, power_source, kCFRunLoopCommonModes);
                CFRunLoopAddSource(rl, stop_source, kCFRunLoopCommonModes);

                // Retain both for the parent's stop handle. Because `stop_source` is
                // version-0 sticky, signalling it before `CFRunLoopRun` still stops
                // the loop immediately with zero race window.
                CFRetain(rl.cast::<c_void>());
                CFRetain(stop_source.cast::<c_void>());
                let _ = ready_tx.send(Some(RunLoopStopHandle { rl, stop_source }));

                tracing::info!("listening for macOS IOKit system wake events");
                CFRunLoopRun();

                CFRunLoopSourceInvalidate(stop_source);
                CFRunLoopRemoveSource(rl, stop_source, kCFRunLoopCommonModes);
                CFRunLoopRemoveSource(rl, power_source, kCFRunLoopCommonModes);
                CFRelease(stop_source.cast::<c_void>());

                let _ = IODeregisterForSystemPower(&mut notifier);
                let _ = IOServiceClose(root_port);
                IONotificationPortDestroy(notify_port);
            }
            drop(ctx);
        }) {
        Ok(h) => h,
        Err(e) => {
            tracing::warn!(
                error = %e,
                "spawning IOKit power listener thread failed; continuing without it"
            );
            return None;
        }
    };

    match ready_rx.recv().ok().flatten() {
        Some(stop_handle) => Some(PowerListener {
            stop_handle,
            done_rx,
            thread: Some(thread),
        }),
        None => {
            let _ = thread.join();
            None
        }
    }
}

// --- NWPathMonitor listener ---

struct RetainedNwPath(NwPathRef);

// SAFETY: `nw_path_t` is an immutable reference-counted Network.framework object.
unsafe impl Send for RetainedNwPath {}

impl Drop for RetainedNwPath {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: balances `nw_retain` when stored.
            unsafe { nw_release(self.0) };
        }
    }
}

struct PathMonitor {
    monitor: NwPathMonitorRef,
    queue: DispatchQueueRef,
    cancel_rx: std_mpsc::Receiver<()>,
    // Kept alive until `stop` finishes cancelling (libnetwork copies them too).
    _update_block: RcBlock<dyn Fn(NwPathRef)>,
    _cancel_block: RcBlock<dyn Fn()>,
}

// SAFETY: `nw_path_monitor_t` and `dispatch_queue_t` are thread-safe Apple objects
// used only from `start_path_monitor` and `stop`.
unsafe impl Send for PathMonitor {}

impl PathMonitor {
    fn begin_stop(&self) {
        // SAFETY: `monitor` is a valid started `nw_path_monitor_t`.
        unsafe { nw_path_monitor_cancel(self.monitor) };
    }

    fn finish_stop(self, timeout: Duration) {
        // Wait for `cancel_handler` so no update callback can run after
        // release. If libnetwork stalls cancel delivery past the shutdown
        // budget, leak the monitor/queue/blocks rather than risking UAF or
        // hanging `agent-busd` exit indefinitely.
        match self.cancel_rx.recv_timeout(timeout) {
            Ok(()) | Err(std_mpsc::RecvTimeoutError::Disconnected) => {
                // SAFETY: balances `nw_path_monitor_create` and `dispatch_queue_create`.
                unsafe {
                    nw_release(self.monitor);
                    dispatch_release(self.queue);
                }
            }
            Err(std_mpsc::RecvTimeoutError::Timeout) => {
                tracing::warn!(
                    timeout_ms = timeout.as_millis() as u64,
                    "NWPathMonitor cancel timed out during shutdown; detaching"
                );
                std::mem::forget(self);
            }
        }
    }
}

fn start_path_monitor(probe_tx: mpsc::Sender<ProbeEvent>) -> Option<PathMonitor> {
    // SAFETY: static NUL-terminated label, serial queue (`attr = NULL`).
    let queue = unsafe {
        dispatch_queue_create(c"io.github.tikimcfee.rmuxai.busd.net".as_ptr(), ptr::null())
    };
    if queue.is_null() {
        tracing::warn!("dispatch_queue_create failed; continuing without NWPathMonitor");
        return None;
    }

    // SAFETY: creates a new `nw_path_monitor_t` watching all interfaces.
    let monitor = unsafe { nw_path_monitor_create() };
    if monitor.is_null() {
        // SAFETY: balances `dispatch_queue_create`.
        unsafe { dispatch_release(queue) };
        tracing::warn!("nw_path_monitor_create failed; continuing without NWPathMonitor");
        return None;
    }

    let prev_path: Arc<Mutex<Option<RetainedNwPath>>> = Arc::new(Mutex::new(None));
    let update_block = RcBlock::new(move |path: NwPathRef| {
        if path.is_null() {
            return;
        }
        // SAFETY: `path` is a non-null valid `nw_path_t` passed to the update handler.
        let status = nw_path_status_str(unsafe { nw_path_get_status(path) });
        let ifaces = nw_path_interfaces_str(path);

        let mut guard = prev_path.lock().unwrap();
        let (prev_status, should_probe) = match guard.as_ref() {
            // Skip the initial snapshot delivered immediately on `nw_path_monitor_start`.
            None => ("initial", false),
            // SAFETY: both `guard` and `path` are non-null valid `nw_path_t` objects.
            Some(prev) => (
                nw_path_status_str(unsafe { nw_path_get_status(prev.0) }),
                !unsafe { nw_path_is_equal(prev.0, path) },
            ),
        };
        // SAFETY: retains `path` until replaced or dropped.
        let retained = unsafe { nw_retain(path) };
        *guard = Some(RetainedNwPath(retained));
        drop(guard);

        let (probe_seq, since_probe_ms) = crate::probe::since_last_probe();
        if should_probe {
            let _ = probe_tx.try_send(ProbeEvent::new(ProbeReason::Network));
        }

        tracing::info!(
            prev_status,
            status,
            ifaces = %ifaces,
            changed = should_probe,
            probing = should_probe,
            probe_seq,
            since_probe_ms,
            "wake-timeline: os_path"
        );
    });

    let (cancel_tx, cancel_rx) = std_mpsc::sync_channel::<()>(1);
    let cancel_tx = Mutex::new(Some(cancel_tx));
    let cancel_block = RcBlock::new(move || {
        if let Some(tx) = cancel_tx.lock().unwrap().take() {
            let _ = tx.send(());
        }
    });

    // SAFETY: `monitor`, `queue`, and both heap blocks are valid.
    unsafe {
        nw_path_monitor_set_queue(monitor, queue);
        nw_path_monitor_set_update_handler(monitor, RcBlock::as_ptr(&update_block));
        nw_path_monitor_set_cancel_handler(monitor, RcBlock::as_ptr(&cancel_block));
        nw_path_monitor_start(monitor);
    }

    tracing::info!("listening for macOS NWPathMonitor network path changes");

    Some(PathMonitor {
        monitor,
        queue,
        cancel_rx,
        _update_block: update_block,
        _cancel_block: cancel_block,
    })
}
