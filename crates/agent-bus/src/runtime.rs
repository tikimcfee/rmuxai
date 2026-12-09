//! Internal Tokio runtime and blocking cancellation `Context`.
//!
//! Per rule 4, only `agent-bus` uses Tokio, hidden behind plain blocking
//! functions and synchronous types.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Condvar, LazyLock, Mutex};
use std::time::{Duration, Instant};

use crate::contract::Caller;

static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .thread_name("agent-bus")
        .build()
        .expect("building agent-bus tokio runtime")
});

pub(crate) fn handle() -> &'static tokio::runtime::Handle {
    RUNTIME.handle()
}

pub(crate) fn block_on<F: Future>(fut: F) -> F::Output {
    if tokio::runtime::Handle::try_current().is_ok() {
        tokio::task::block_in_place(|| RUNTIME.handle().block_on(fut))
    } else {
        RUNTIME.block_on(fut)
    }
}

/// Go's `context.Canceled` and `context.DeadlineExceeded`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ContextError {
    #[error("context canceled")]
    Canceled,
    #[error("context deadline exceeded")]
    DeadlineExceeded,
}

pub fn is_deadline_exceeded(err: &anyhow::Error) -> bool {
    err.chain()
        .any(|c| c.downcast_ref::<ContextError>() == Some(&ContextError::DeadlineExceeded))
}

pub fn is_canceled(err: &anyhow::Error) -> bool {
    err.chain()
        .any(|c| c.downcast_ref::<ContextError>() == Some(&ContextError::Canceled))
}

type DoneCallback = Box<dyn FnOnce() + Send + 'static>;

struct DoneState {
    reason: Option<ContextError>,
    next_id: u64,
    callbacks: HashMap<u64, DoneCallback>,
    /// Unregisters a child `with_cancel` context from its parent on `finish`
    /// or drop without spawning a parked Tokio task.
    parent_guard: Option<DoneGuard>,
}

impl DoneState {
    fn new(reason: Option<ContextError>) -> Self {
        Self {
            reason,
            next_id: 0,
            callbacks: HashMap::new(),
            parent_guard: None,
        }
    }
}

struct ContextInner {
    state: Mutex<DoneState>,
    cond: Condvar,
    notify: tokio::sync::Notify,
    deadline: Option<Instant>,
}

impl ContextInner {
    fn finish(&self, reason: ContextError) {
        let (callbacks, parent_guard) = {
            let mut guard = self.state.lock().unwrap();
            if guard.reason.is_some() {
                return;
            }
            guard.reason = Some(reason);
            (
                std::mem::take(&mut guard.callbacks),
                guard.parent_guard.take(),
            )
        };
        drop(parent_guard);
        self.cond.notify_all();
        self.notify.notify_waiters();
        for (_, cb) in callbacks {
            cb();
        }
    }
}

/// Unregisters a callback installed by [`Context::on_done`] when dropped.
pub struct DoneGuard {
    inner: Arc<ContextInner>,
    id: u64,
}

impl Drop for DoneGuard {
    fn drop(&mut self) {
        let cb = self.inner.state.lock().unwrap().callbacks.remove(&self.id);
        drop(cb);
    }
}

/// A synchronous cancellation and deadline token mirroring Go's `context.Context`. One an RPC
/// handler gets also says who called it ([`Context::caller`]), which the contexts made from it
/// keep.
#[derive(Clone, Default)]
pub struct Context {
    inner: Option<Arc<ContextInner>>,
    caller: Option<Arc<Caller>>,
}

impl std::fmt::Debug for Context {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Context")
            .field("err", &self.err())
            .field("deadline", &self.deadline())
            .field("caller", &self.caller)
            .finish()
    }
}

/// Cancels a [`Context`] when called or dropped if desired via [`CancelGuard`].
/// Calling [`CancelFn::cancel`] is idempotent and cheap; dropping `CancelFn`
/// does not implicitly cancel unless [`CancelFn::cancel`] is called, except in
/// [`Context::with_timeout`] where the background timer exits once canceled.
#[derive(Clone)]
pub struct CancelFn {
    inner: Arc<ContextInner>,
}

impl CancelFn {
    pub fn cancel(&self) {
        self.inner.finish(ContextError::Canceled);
    }
}

impl Context {
    /// Go's `context.Background()`: never canceled, no deadline.
    pub fn background() -> Self {
        Self::default()
    }

    /// This context, saying `caller` called the op it serves.
    pub fn with_caller(&self, caller: Caller) -> Self {
        Self {
            inner: self.inner.clone(),
            caller: Some(Arc::new(caller)),
        }
    }

    /// Who called the op this context serves, when an RPC server made it (`serve_rpc`);
    /// `None` for any other context (a local command's).
    pub fn caller(&self) -> Option<&Caller> {
        self.caller.as_deref()
    }

    /// Go's `context.WithCancel(parent)`.
    pub fn with_cancel(parent: &Context) -> (Self, CancelFn) {
        let deadline = parent.deadline();
        let initial = parent.err();
        let inner = Arc::new(ContextInner {
            state: Mutex::new(DoneState::new(initial)),
            cond: Condvar::new(),
            notify: tokio::sync::Notify::new(),
            deadline,
        });
        if initial.is_none()
            && let Some(p) = &parent.inner
        {
            let p_for_cb = Arc::clone(p);
            let child_weak = Arc::downgrade(&inner);
            let guard = parent.on_done(move || {
                if let Some(child) = child_weak.upgrade() {
                    let err = p_for_cb
                        .state
                        .lock()
                        .unwrap()
                        .reason
                        .unwrap_or(ContextError::Canceled);
                    child.finish(err);
                }
            });
            if let Some(g) = guard {
                let mut st = inner.state.lock().unwrap();
                if st.reason.is_some() {
                    drop(st);
                    drop(g);
                } else {
                    st.parent_guard = Some(g);
                }
            }
        }
        let cancel = CancelFn {
            inner: Arc::clone(&inner),
        };
        (
            Self {
                inner: Some(inner),
                caller: parent.caller.clone(),
            },
            cancel,
        )
    }

    /// Go's `context.WithTimeout(parent, timeout)`.
    pub fn with_timeout(parent: &Context, timeout: Duration) -> (Self, CancelFn) {
        let now = Instant::now();
        let own_deadline = now.checked_add(timeout).unwrap_or(now);
        let deadline = match parent.deadline() {
            Some(pd) if pd < own_deadline => pd,
            _ => own_deadline,
        };
        let initial = if let Some(err) = parent.err() {
            Some(err)
        } else if timeout.is_zero() {
            Some(ContextError::DeadlineExceeded)
        } else {
            None
        };
        let inner = Arc::new(ContextInner {
            state: Mutex::new(DoneState::new(initial)),
            cond: Condvar::new(),
            notify: tokio::sync::Notify::new(),
            deadline: Some(deadline),
        });
        if initial.is_none() {
            let child = Arc::clone(&inner);
            let parent_inner = parent.inner.clone();
            handle().spawn(async move {
                let sleep_dur = deadline.saturating_duration_since(Instant::now());
                tokio::select! {
                    () = tokio::time::sleep(sleep_dur) => {
                        child.finish(ContextError::DeadlineExceeded);
                    }
                    err = async {
                        match &parent_inner {
                            Some(p) => wait_inner_async(p).await,
                            None => std::future::pending().await,
                        }
                    } => {
                        child.finish(err);
                    }
                    _ = wait_inner_async_ref(&child) => {}
                }
            });
        }
        let cancel = CancelFn {
            inner: Arc::clone(&inner),
        };
        (
            Self {
                inner: Some(inner),
                caller: parent.caller.clone(),
            },
            cancel,
        )
    }

    /// Registers a one-shot callback invoked when this context is canceled or
    /// reaches its deadline.
    ///
    /// If the context is already done, `f` runs immediately on the caller
    /// thread and `None` is returned. For [`Context::background`] (never done),
    /// returns `None` without running `f`. Otherwise returns a [`DoneGuard`]
    /// whose drop unregisters `f` so repeated calls never leak callbacks.
    ///
    /// **Callback contract:** `f` runs synchronously on whichever thread
    /// cancels or expires the context — including a thread calling [`Context::is_done`],
    /// [`Context::err`], [`Context::wait_done`], or [`Context::on_done`] itself
    /// once a deadline has passed (always outside `Context`'s internal lock).
    /// Keep `f` strictly non-blocking — wake only (for example, signaling a
    /// wake socket, condvar, or atomic) — and never take any lock that a caller
    /// of `is_done()`, `err()`, or `cancel()` might hold.
    pub fn on_done(&self, f: impl FnOnce() + Send + 'static) -> Option<DoneGuard> {
        let inner = self.inner.as_ref()?;
        let mut guard = inner.state.lock().unwrap();
        if guard.reason.is_some() {
            drop(guard);
            f();
            return None;
        }
        if let Some(dl) = inner.deadline
            && Instant::now() >= dl
        {
            drop(guard);
            inner.finish(ContextError::DeadlineExceeded);
            f();
            return None;
        }
        let id = guard.next_id;
        guard.next_id = guard.next_id.wrapping_add(1);
        guard.callbacks.insert(id, Box::new(f));
        Some(DoneGuard {
            inner: Arc::clone(inner),
            id,
        })
    }

    /// Reports whether the context has been canceled or timed out.
    pub fn is_done(&self) -> bool {
        self.err().is_some()
    }

    /// Go's `ctx.Err()`.
    pub fn err(&self) -> Option<ContextError> {
        let inner = self.inner.as_ref()?;
        let expired = {
            let guard = inner.state.lock().unwrap();
            if let Some(err) = guard.reason {
                return Some(err);
            }
            inner.deadline.is_some_and(|dl| Instant::now() >= dl)
        };
        if expired {
            inner.finish(ContextError::DeadlineExceeded);
            return inner.state.lock().unwrap().reason;
        }
        None
    }

    /// Go's `ctx.Deadline()`.
    pub fn deadline(&self) -> Option<Instant> {
        self.inner.as_ref().and_then(|i| i.deadline)
    }

    /// Blocks the current thread until the context is canceled or reaches its deadline.
    pub fn wait_done(&self) -> ContextError {
        let Some(inner) = &self.inner else {
            loop {
                std::thread::park();
            }
        };
        let mut guard = inner.state.lock().unwrap();
        loop {
            if let Some(err) = guard.reason {
                return err;
            }
            if let Some(dl) = inner.deadline {
                let now = Instant::now();
                if now >= dl {
                    drop(guard);
                    inner.finish(ContextError::DeadlineExceeded);
                    return inner
                        .state
                        .lock()
                        .unwrap()
                        .reason
                        .unwrap_or(ContextError::DeadlineExceeded);
                }
                let (g, _) = inner.cond.wait_timeout(guard, dl - now).unwrap();
                guard = g;
            } else {
                guard = inner.cond.wait(guard).unwrap();
            }
        }
    }

    /// Blocks the current thread for up to `d`, returning `Some(err)` if the
    /// context finished first or `None` if `d` elapsed.
    pub fn sleep_or_done(&self, d: Duration) -> Option<ContextError> {
        if let Some(err) = self.err() {
            return Some(err);
        }
        let Some(inner) = &self.inner else {
            std::thread::sleep(d);
            return None;
        };
        let end = Instant::now() + d;
        let target = match inner.deadline {
            Some(dl) if dl < end => dl,
            _ => end,
        };
        let mut guard = inner.state.lock().unwrap();
        loop {
            if let Some(err) = guard.reason {
                return Some(err);
            }
            let now = Instant::now();
            if now >= target {
                drop(guard);
                return self.err();
            }
            let (g, _) = inner.cond.wait_timeout(guard, target - now).unwrap();
            guard = g;
        }
    }

    pub(crate) async fn done(&self) -> ContextError {
        match &self.inner {
            Some(inner) => wait_inner_async(inner).await,
            None => std::future::pending().await,
        }
    }
}

async fn wait_inner_async(inner: &Arc<ContextInner>) -> ContextError {
    wait_inner_async_ref(inner).await
}

async fn wait_inner_async_ref(inner: &ContextInner) -> ContextError {
    loop {
        let notified = inner.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(err) = inner.state.lock().unwrap().reason {
            return err;
        }
        notified.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn on_done_fires_on_cancel_already_done_and_unregisters_on_guard_drop() {
        // Background context never cancels.
        let bg_hits = Arc::new(AtomicUsize::new(0));
        let h = Arc::clone(&bg_hits);
        assert!(
            Context::background()
                .on_done(move || {
                    h.fetch_add(1, Ordering::SeqCst);
                })
                .is_none()
        );
        assert_eq!(bg_hits.load(Ordering::SeqCst), 0);

        // Live context: guard-dropped callback does not fire; live callback fires once on cancel.
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let dropped_hits = Arc::new(AtomicUsize::new(0));
        let d = Arc::clone(&dropped_hits);
        let guard_drop = ctx.on_done(move || {
            d.fetch_add(1, Ordering::SeqCst);
        });
        assert!(guard_drop.is_some());
        drop(guard_drop);

        let live_hits = Arc::new(AtomicUsize::new(0));
        let l = Arc::clone(&live_hits);
        let _guard_live = ctx.on_done(move || {
            l.fetch_add(1, Ordering::SeqCst);
        });
        assert_eq!(live_hits.load(Ordering::SeqCst), 0);

        cancel.cancel();
        assert_eq!(dropped_hits.load(Ordering::SeqCst), 0);
        assert_eq!(live_hits.load(Ordering::SeqCst), 1);

        // Registering after cancel invokes immediately and returns None.
        let late_hits = Arc::new(AtomicUsize::new(0));
        let late = Arc::clone(&late_hits);
        assert!(
            ctx.on_done(move || {
                late.fetch_add(1, Ordering::SeqCst);
            })
            .is_none()
        );
        assert_eq!(late_hits.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn on_done_fires_on_timeout_expiry() {
        let (ctx, _cancel) =
            Context::with_timeout(&Context::background(), Duration::from_millis(20));
        let (tx, rx) = std::sync::mpsc::sync_channel::<()>(1);
        let _guard = ctx.on_done(move || {
            let _ = tx.send(());
        });
        rx.recv_timeout(Duration::from_secs(5))
            .expect("on_done did not fire when timeout context expired");
        assert_eq!(ctx.err(), Some(ContextError::DeadlineExceeded));
    }

    #[test]
    fn context_error_helpers_match_through_anyhow_context_chains() {
        let canceled = anyhow::Error::new(ContextError::Canceled)
            .context("waiting for worker's turn to end")
            .context("restart failed");
        assert!(is_canceled(&canceled));
        assert!(!is_deadline_exceeded(&canceled));

        let deadline = anyhow::Error::new(ContextError::DeadlineExceeded)
            .context("waiting for worker to exit");
        assert!(is_deadline_exceeded(&deadline));
        assert!(!is_canceled(&deadline));

        let other = anyhow::anyhow!("unrelated failure");
        assert!(!is_canceled(&other));
        assert!(!is_deadline_exceeded(&other));
    }

    #[test]
    fn with_cancel_unregisters_from_parent_on_cancel_and_on_drop() {
        let (parent, parent_cancel) = Context::with_cancel(&Context::background());
        let parent_inner = parent.inner.as_ref().unwrap();
        assert_eq!(parent_inner.state.lock().unwrap().callbacks.len(), 0);

        // Cancelling a child unregisters its callback from the parent immediately.
        let mut live_children = Vec::new();
        for _ in 0..25 {
            let (child, child_cancel) = Context::with_cancel(&parent);
            child_cancel.cancel();
            assert_eq!(child.err(), Some(ContextError::Canceled));
            assert_eq!(parent_inner.state.lock().unwrap().callbacks.len(), 0);
        }

        // Dropping a child without explicitly calling `cancel()` also unregisters
        // it once all strong references drop (zero leaked callbacks or tasks).
        for _ in 0..25 {
            let (child, child_cancel) = Context::with_cancel(&parent);
            assert_eq!(parent_inner.state.lock().unwrap().callbacks.len(), 1);
            drop(child);
            drop(child_cancel);
            assert_eq!(parent_inner.state.lock().unwrap().callbacks.len(), 0);
        }

        // Parent cancellation propagates synchronously to still-live children.
        for _ in 0..3 {
            live_children.push(Context::with_cancel(&parent));
        }
        assert_eq!(parent_inner.state.lock().unwrap().callbacks.len(), 3);
        parent_cancel.cancel();
        assert_eq!(parent_inner.state.lock().unwrap().callbacks.len(), 0);
        for (child, _) in &live_children {
            assert_eq!(child.err(), Some(ContextError::Canceled));
        }
    }

    #[test]
    fn done_guard_drop_releases_lock_before_dropping_closure() {
        struct CheckOnDrop {
            ctx: Context,
            dropped: Arc<AtomicUsize>,
        }
        impl Drop for CheckOnDrop {
            fn drop(&mut self) {
                // Re-enters `ctx.inner.state`: would deadlock if `DoneGuard::drop`
                // dropped the removed closure while holding `inner.state`.
                assert!(!self.ctx.is_done());
                self.dropped.fetch_add(1, Ordering::SeqCst);
            }
        }

        let (ctx, _cancel) = Context::with_cancel(&Context::background());
        let dropped = Arc::new(AtomicUsize::new(0));
        let token = CheckOnDrop {
            ctx: ctx.clone(),
            dropped: Arc::clone(&dropped),
        };
        let guard = ctx
            .on_done(move || {
                let _keep = token;
            })
            .expect("live context returns DoneGuard");
        drop(guard);
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }
}
