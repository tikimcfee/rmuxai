//! Event-driven parent process exit watch for `agent-busd`.
//!
//! - **Linux (glibc and musl):** `pidfd_open(pid, 0)` registered on Tokio's
//!   epoll reactor via [`tokio::io::unix::AsyncFd`] (zero extra threads).
//!   `flags = 0` is deliberate: older kernels with backported `pidfd_open`
//!   (such as Linux 4.19) do not recognize `PIDFD_NONBLOCK`, and epoll
//!   readiness never reads from the pidfd.
//! - **macOS:** `kqueue(2)` watching `EVFILT_PROC` / `NOTE_EXIT` plus
//!   `EVFILT_USER` for clean shutdown on one sleeping thread
//!   (`busd-parent-watch`, zero idle wake-ups).
//!
//! Startup opens the kernel watch *before* checking `getppid() != parent_pid`
//! so an already-exited parent (reaped `ESRCH`, unreaped zombie, or recycled
//! PID) is detected deterministically with zero race window.

/// Outcome of arming a parent-exit watch at startup.
pub enum ParentWatchStart {
    /// Watch is armed on our live parent; await [`ParentWatch::wait`].
    Watching(ParentWatch),
    /// `parent_pid <= 1`: no parent watch needed.
    NotNeeded,
    /// Parent already exited (reaped, zombie, or reparented/PID-reused).
    AlreadyGone,
}

/// Returns the current parent PID.
pub fn current_ppid() -> i32 {
    // SAFETY: `getppid` has no preconditions and always succeeds on Unix.
    unsafe { libc::getppid() as i32 }
}

/// Reports whether our current parent PID differs from `expected_parent`.
pub fn parent_gone(expected_parent: i32) -> bool {
    expected_parent > 1 && current_ppid() != expected_parent
}

#[cfg(target_os = "linux")]
mod imp {
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    use tokio::io::Interest;
    use tokio::io::unix::AsyncFd;

    use super::{ParentWatchStart, parent_gone};

    pub struct ParentWatch {
        parent_pid: i32,
        fd: Option<AsyncFd<OwnedFd>>,
    }

    pub(super) trait PidfdWait {
        async fn next_ready(&self) -> io::Result<bool>;
    }

    impl PidfdWait for AsyncFd<OwnedFd> {
        async fn next_ready(&self) -> io::Result<bool> {
            let mut guard = self.readable().await?;
            if pidfd_is_ready(self.get_ref().as_raw_fd()) {
                return Ok(true);
            }
            guard.clear_ready();
            Ok(false)
        }
    }

    pub(super) async fn wait_with_slot<W: PidfdWait>(slot: &mut Option<W>, parent_pid: i32) {
        loop {
            let Some(waiter) = slot.as_ref() else {
                std::future::pending::<()>().await;
                unreachable!();
            };
            match waiter.next_ready().await {
                Ok(true) => return,
                Ok(false) => continue,
                Err(e) => {
                    // Drop the broken watch descriptor so epoll deregisters it
                    // and future `wait()` calls recreated by `tokio::select!`
                    // pend quietly without repeating the error log (matching macOS).
                    *slot = None;
                    if parent_gone(parent_pid) {
                        return;
                    }
                    tracing::error!(
                        parent_pid,
                        errno = ?e.raw_os_error(),
                        error = %e,
                        "pidfd parent watch readiness failed; parent-exit watch lost"
                    );
                    std::future::pending::<()>().await;
                }
            }
        }
    }

    impl ParentWatch {
        pub fn start(parent_pid: i32) -> io::Result<ParentWatchStart> {
            Self::start_with(parent_pid, Self::watch_pid_raw)
        }

        pub(super) fn start_with<F>(parent_pid: i32, open: F) -> io::Result<ParentWatchStart>
        where
            F: FnOnce(i32) -> io::Result<Option<Self>>,
        {
            if parent_pid <= 1 {
                return Ok(ParentWatchStart::NotNeeded);
            }
            match open(parent_pid) {
                Ok(Some(watch)) => {
                    // Re-check getppid() AFTER pidfd_open so a parent that became a
                    // zombie or whose PID was recycled before pidfd_open is caught.
                    if parent_gone(parent_pid) {
                        return Ok(ParentWatchStart::AlreadyGone);
                    }
                    Ok(ParentWatchStart::Watching(watch))
                }
                Ok(None) => Ok(ParentWatchStart::AlreadyGone),
                Err(err) => {
                    if parent_gone(parent_pid) {
                        return Ok(ParentWatchStart::AlreadyGone);
                    }
                    Err(err)
                }
            }
        }

        pub(super) fn watch_pid_raw(pid: i32) -> io::Result<Option<Self>> {
            // SAFETY: pidfd_open(2) with flags = 0 returns a fresh close-on-exec
            // descriptor owned by this process, or -1 on error.
            let raw = unsafe {
                libc::syscall(libc::SYS_pidfd_open, pid as libc::c_int, 0 as libc::c_uint)
            };
            if raw < 0 {
                let err = io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::ESRCH) {
                    return Ok(None);
                }
                return Err(err);
            }
            // SAFETY: `raw` is a freshly created owned pidfd descriptor.
            let pidfd = unsafe { OwnedFd::from_raw_fd(raw as libc::c_int) };
            // SAFETY: `pidfd` is an `OwnedFd` kept open and unchanged for the
            // entire lifetime of `AsyncFd`.
            let fd = unsafe { AsyncFd::register_with_interest(pidfd, Interest::READABLE) }?;
            Ok(Some(Self {
                parent_pid: pid,
                fd: Some(fd),
            }))
        }

        /// Waits until the watched process exits. Cancel-safe for `tokio::select!`.
        pub async fn wait(&mut self) {
            wait_with_slot(&mut self.fd, self.parent_pid).await;
        }

        pub async fn stop(self) {
            // Dropping `AsyncFd<OwnedFd>` deregisters from epoll and closes the pidfd.
        }
    }

    fn pidfd_is_ready(fd: libc::c_int) -> bool {
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        loop {
            // SAFETY: `pfd` references our open `OwnedFd` for a non-blocking poll(2).
            let rc = unsafe { libc::poll(&mut pfd, 1, 0) };
            if rc < 0 {
                if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                return false;
            }
            return rc > 0 && (pfd.revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0;
        }
    }
}

#[cfg(target_os = "macos")]
mod imp {
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::sync::Arc;
    use std::thread::JoinHandle;

    use tokio::sync::oneshot;

    use super::{ParentWatchStart, parent_gone};

    const STOP_USER_IDENT: usize = 1;

    pub struct ParentWatch {
        parent_pid: i32,
        kq: Arc<OwnedFd>,
        exited_rx: Option<oneshot::Receiver<()>>,
        thread: Option<JoinHandle<()>>,
    }

    impl ParentWatch {
        pub fn start(parent_pid: i32) -> io::Result<ParentWatchStart> {
            Self::start_with(parent_pid, open_kqueue_for_pid)
        }

        pub(super) fn start_with<F>(parent_pid: i32, open: F) -> io::Result<ParentWatchStart>
        where
            F: FnOnce(i32) -> io::Result<Option<OwnedFd>>,
        {
            if parent_pid <= 1 {
                return Ok(ParentWatchStart::NotNeeded);
            }
            let kq = match open(parent_pid) {
                Ok(Some(kq)) => kq,
                Ok(None) => return Ok(ParentWatchStart::AlreadyGone),
                Err(err) => {
                    if parent_gone(parent_pid) {
                        return Ok(ParentWatchStart::AlreadyGone);
                    }
                    return Err(err);
                }
            };
            // Re-check getppid() AFTER registering EVFILT_PROC so a parent that
            // became a zombie or whose PID was recycled before kevent is caught.
            if parent_gone(parent_pid) {
                return Ok(ParentWatchStart::AlreadyGone);
            }
            Self::spawn_waiter(parent_pid, kq).map(ParentWatchStart::Watching)
        }

        #[cfg(test)]
        pub(super) fn watch_pid_raw(pid: i32) -> io::Result<Option<Self>> {
            let Some(kq) = open_kqueue_for_pid(pid)? else {
                return Ok(None);
            };
            Self::spawn_waiter(pid, kq).map(Some)
        }

        fn spawn_waiter(parent_pid: i32, kq: OwnedFd) -> io::Result<Self> {
            let kq = Arc::new(kq);
            let kq_bg = Arc::clone(&kq);
            let (exited_tx, exited_rx) = oneshot::channel::<()>();
            let thread = std::thread::Builder::new()
                .name("busd-parent-watch".to_string())
                .spawn(move || {
                    loop {
                        // SAFETY: zeroed `kevent` is valid output storage for kevent(2).
                        let mut ev: libc::kevent = unsafe { std::mem::zeroed() };
                        // SAFETY: `kq_bg` is a valid open kqueue fd kept alive by `Arc`.
                        let rc = unsafe {
                            libc::kevent(
                                kq_bg.as_raw_fd(),
                                std::ptr::null(),
                                0,
                                &mut ev,
                                1,
                                std::ptr::null(),
                            )
                        };
                        if rc < 0 {
                            let err = io::Error::last_os_error();
                            if err.raw_os_error() == Some(libc::EINTR) {
                                continue;
                            }
                            tracing::error!(
                                parent_pid,
                                errno = ?err.raw_os_error(),
                                error = %err,
                                "kqueue parent watch failed; parent-exit watch lost"
                            );
                            break;
                        }
                        if rc > 0 {
                            if ev.filter == libc::EVFILT_PROC {
                                let _ = exited_tx.send(());
                                break;
                            }
                            if ev.filter == libc::EVFILT_USER {
                                break;
                            }
                        }
                    }
                })?;
            Ok(Self {
                parent_pid,
                kq,
                exited_rx: Some(exited_rx),
                thread: Some(thread),
            })
        }

        fn signal_stop(&self) -> io::Result<()> {
            let trigger = libc::kevent {
                ident: STOP_USER_IDENT,
                filter: libc::EVFILT_USER,
                flags: 0,
                fflags: libc::NOTE_TRIGGER,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            let zero = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            loop {
                // SAFETY: `self.kq` is a valid kqueue fd; kevent(2) is thread-safe for
                // triggering a registered `EVFILT_USER` filter.
                let rc = unsafe {
                    libc::kevent(
                        self.kq.as_raw_fd(),
                        &trigger,
                        1,
                        std::ptr::null_mut(),
                        0,
                        &zero,
                    )
                };
                if rc >= 0 {
                    return Ok(());
                }
                let err = io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                return Err(err);
            }
        }

        /// Waits until the watched process exits. Cancel-safe for `tokio::select!`.
        pub async fn wait(&mut self) {
            if let Some(rx) = self.exited_rx.as_mut() {
                let res = rx.await;
                self.exited_rx = None;
                if res.is_ok() {
                    return;
                }
                if parent_gone(self.parent_pid) {
                    return;
                }
                tracing::error!(
                    parent_pid = self.parent_pid,
                    "kqueue parent watch ended without exit event; parent-exit watch lost"
                );
            }
            std::future::pending::<()>().await;
        }

        pub async fn stop(mut self) {
            let Some(handle) = self.thread.take() else {
                return;
            };
            if let Err(err) = self.signal_stop() {
                tracing::warn!(
                    parent_pid = self.parent_pid,
                    errno = ?err.raw_os_error(),
                    error = %err,
                    "kqueue parent watch stop trigger failed; detaching watcher thread"
                );
                drop(handle);
                return;
            }
            let _ = tokio::task::spawn_blocking(move || {
                let _ = handle.join();
            })
            .await;
        }
    }

    impl Drop for ParentWatch {
        fn drop(&mut self) {
            let Some(handle) = self.thread.take() else {
                return;
            };
            if let Err(err) = self.signal_stop() {
                tracing::warn!(
                    parent_pid = self.parent_pid,
                    errno = ?err.raw_os_error(),
                    error = %err,
                    "kqueue parent watch stop trigger failed; detaching watcher thread"
                );
                drop(handle);
                return;
            }
            let _ = handle.join();
        }
    }

    fn open_kqueue_for_pid(pid: i32) -> io::Result<Option<OwnedFd>> {
        // SAFETY: kqueue(2) takes no arguments and returns a new fd or -1.
        let fd = unsafe { libc::kqueue() };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` is a freshly created owned kqueue descriptor.
        let kq = unsafe { OwnedFd::from_raw_fd(fd) };
        // SAFETY: setting FD_CLOEXEC on a descriptor this function owns.
        if unsafe { libc::fcntl(kq.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
            return Err(io::Error::last_os_error());
        }
        let zero = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let proc_ev = libc::kevent {
            ident: pid as usize,
            filter: libc::EVFILT_PROC,
            flags: libc::EV_ADD | libc::EV_ONESHOT,
            fflags: libc::NOTE_EXIT,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        // SAFETY: `kq` is valid and `proc_ev` / `zero` are initialized stack structs.
        let rc =
            unsafe { libc::kevent(kq.as_raw_fd(), &proc_ev, 1, std::ptr::null_mut(), 0, &zero) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ESRCH) {
                return Ok(None);
            }
            return Err(err);
        }
        let stop_ev = libc::kevent {
            ident: STOP_USER_IDENT,
            filter: libc::EVFILT_USER,
            flags: libc::EV_ADD | libc::EV_CLEAR,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        // SAFETY: `kq` is valid and `stop_ev` / `zero` are initialized stack structs.
        let rc =
            unsafe { libc::kevent(kq.as_raw_fd(), &stop_ev, 1, std::ptr::null_mut(), 0, &zero) };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Some(kq))
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod imp {
    use std::io;

    use super::{ParentWatchStart, parent_gone};

    pub struct ParentWatch;

    impl ParentWatch {
        pub fn start(parent_pid: i32) -> io::Result<ParentWatchStart> {
            if parent_pid <= 1 {
                return Ok(ParentWatchStart::NotNeeded);
            }
            if parent_gone(parent_pid) {
                return Ok(ParentWatchStart::AlreadyGone);
            }
            Err(io::Error::from_raw_os_error(libc::ENOSYS))
        }

        pub async fn wait(&mut self) {
            std::future::pending::<()>().await;
        }

        pub async fn stop(self) {}
    }
}

pub use imp::ParentWatch;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn start_handles_init_and_mismatched_pids() {
        assert!(matches!(
            ParentWatch::start(0).unwrap(),
            ParentWatchStart::NotNeeded
        ));
        assert!(matches!(
            ParentWatch::start(1).unwrap(),
            ParentWatchStart::NotNeeded
        ));
        // Own PID is alive, but differs from getppid(): must report AlreadyGone
        // immediately (same path that catches PID reuse after parent exit).
        let self_pid = std::process::id() as i32;
        if self_pid > 1 {
            assert!(matches!(
                ParentWatch::start(self_pid).unwrap(),
                ParentWatchStart::AlreadyGone
            ));
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn watch_fires_when_child_exits_and_reaped_pid_returns_none() {
        use std::io::Read;
        use std::process::{Command, Stdio};

        let mut child = Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn cat");
        let pid = child.id() as i32;
        let mut watch = ParentWatch::watch_pid_raw(pid)
            .expect("open watch")
            .expect("live child");

        // Must remain pending while the watched child is still running.
        tokio::select! {
            biased;
            _ = watch.wait() => panic!("parent watch fired while child was still alive"),
            _ = tokio::task::yield_now() => {}
        }

        // Close stdin so cat exits on EOF; its stdout closing confirms it ran.
        drop(child.stdin.take());
        let mut out = String::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut out)
            .unwrap();

        // Watch must fire even before `child.wait()` reaps the zombie.
        tokio::time::timeout(std::time::Duration::from_secs(10), watch.wait())
            .await
            .expect("parent watch did not fire on child exit");
        watch.stop().await;

        child.wait().expect("reap cat");
        // After reaping, opening a watch on the dead PID must report gone (ESRCH).
        assert!(
            ParentWatch::watch_pid_raw(pid)
                .expect("open reaped")
                .is_none()
        );
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn start_with_checks_parent_gone_on_non_esrch_error_and_surfaces_live_parent_error() {
        // When open fails with ENOSYS on a mismatched PID (already reparented),
        // start_with still reports AlreadyGone.
        let self_pid = std::process::id() as i32;
        if self_pid > 1 {
            assert!(matches!(
                ParentWatch::start_with(self_pid, |_| Err(std::io::Error::from_raw_os_error(
                    libc::ENOSYS
                )))
                .unwrap(),
                ParentWatchStart::AlreadyGone
            ));
        }
        // When open fails with ENOSYS on our actual live parent, start_with
        // surfaces the error so the caller can warn and fall back without
        // aborting startup.
        let ppid = current_ppid();
        if ppid > 1 {
            let err = match ParentWatch::start_with(ppid, |_| {
                Err(std::io::Error::from_raw_os_error(libc::ENOSYS))
            }) {
                Ok(_) => panic!("expected ENOSYS error for live parent"),
                Err(e) => e,
            };
            assert_eq!(err.raw_os_error(), Some(libc::ENOSYS));
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn linux_wait_latches_readable_error_and_logs_once() {
        use std::io::Write;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};

        struct FailingWaiter(Arc<AtomicUsize>);

        impl imp::PidfdWait for FailingWaiter {
            async fn next_ready(&self) -> std::io::Result<bool> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Err(std::io::Error::from_raw_os_error(libc::EIO))
            }
        }

        #[derive(Clone, Default)]
        struct BufWriter(Arc<Mutex<Vec<u8>>>);

        impl Write for BufWriter {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufWriter {
            type Writer = BufWriter;
            fn make_writer(&'a self) -> Self::Writer {
                self.clone()
            }
        }

        let ppid = current_ppid();
        if ppid > 1 {
            let calls = Arc::new(AtomicUsize::new(0));
            let mut slot = Some(FailingWaiter(Arc::clone(&calls)));
            let logs = BufWriter::default();
            let sub = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(logs.clone())
                .finish();
            let _guard = tracing::subscriber::set_default(sub);

            for _ in 0..3 {
                tokio::select! {
                    biased;
                    _ = imp::wait_with_slot(&mut slot, ppid) => {
                        panic!("live parent watch must pend after readiness error");
                    }
                    _ = tokio::task::yield_now() => {}
                }
            }

            assert!(
                slot.is_none(),
                "broken watch descriptor must be latched/dropped"
            );
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "broken watch must not be polled again on subsequent select! turns"
            );
            let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
            assert_eq!(
                text.matches("parent-exit watch lost").count(),
                1,
                "error must be logged exactly once, got:\n{text}"
            );
        }

        // If the parent is already gone when readable() errors, wait returns at once.
        let self_pid = std::process::id() as i32;
        if self_pid > 1 {
            let calls = Arc::new(AtomicUsize::new(0));
            let mut slot = Some(FailingWaiter(Arc::clone(&calls)));
            imp::wait_with_slot(&mut slot, self_pid).await;
            assert!(slot.is_none());
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }
}
