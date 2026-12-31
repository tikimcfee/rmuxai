//! Per-stream Zenoh RX state, publisher matching watch, and frame publishing helpers.

use std::collections::VecDeque;
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use zenoh::Wait;
use zenoh::matching::MatchingListener;
use zenoh::pubsub::{Publisher, Subscriber};
use zenoh::qos::CongestionControl;
use zenoh::sample::Sample;

use crate::client::Conn;
use crate::runtime::{Context, ContextError, block_on};

use super::io::{StreamAbort, WakeSender};
use super::{STREAM_PRIORITY, StreamFrame};

pub(super) struct RxInner {
    pub(super) expected_seq: u64,
    pub(super) buffered_bytes: usize,
    pub(super) data_queue: VecDeque<Vec<u8>>,
    pub(super) max_win_acked: u64,
    pub(super) remote_fin: bool,
    pub(super) remote_rst: bool,
    pub(super) protocol_err: Option<&'static str>,
    /// Optional `PubMatch` watch sender woken on `FIN` or `RST` so
    /// `PubMatch::wait_matched` cannot time out if Zenoh's async
    /// `MatchingListener` coalesces a fast `false -> true -> false` peer
    /// lifecycle into zero callbacks.
    peer_terminal_tx: Option<tokio::sync::watch::Sender<bool>>,
}

pub(super) struct RxState {
    window_limit: u32,
    pub(super) wake: WakeSender,
    pub(super) inner: Mutex<RxInner>,
    /// Test-only seam to drop the next `N` inbound `WIN` frames and verify
    /// cumulative `WIN` heals on the next one (L3).
    #[cfg(test)]
    pub(super) drop_next_wins: AtomicU64,
}

impl RxState {
    pub(super) fn new(window_limit: u32, wake: WakeSender) -> Arc<Self> {
        Arc::new(Self {
            window_limit,
            wake,
            inner: Mutex::new(RxInner {
                expected_seq: 1,
                buffered_bytes: 0,
                data_queue: VecDeque::new(),
                max_win_acked: 0,
                remote_fin: false,
                remote_rst: false,
                protocol_err: None,
                peer_terminal_tx: None,
            }),
            #[cfg(test)]
            drop_next_wins: AtomicU64::new(0),
        })
    }

    /// Invoked from Zenoh's subscriber callback: leaf mutex only, O(1), never blocks.
    pub(super) fn on_sample(&self, sample: &Sample) {
        let raw = sample.payload().to_bytes();
        let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if st.protocol_err.is_some() || st.remote_rst {
            return;
        }
        match StreamFrame::decode(&raw) {
            Err(_) => {
                st.protocol_err = Some("malformed_frame");
            }
            Ok(StreamFrame::Data { seq, payload }) => {
                if st.remote_fin {
                    st.protocol_err = Some("data_after_fin");
                } else if seq != st.expected_seq {
                    st.protocol_err = Some("seq_gap");
                } else if st.buffered_bytes.saturating_add(payload.len())
                    > self.window_limit as usize
                {
                    st.protocol_err = Some("window_overflow");
                } else if let Some(next_seq) = st.expected_seq.checked_add(1) {
                    st.expected_seq = next_seq;
                    st.buffered_bytes += payload.len();
                    st.data_queue.push_back(payload);
                } else {
                    st.protocol_err = Some("seq_overflow");
                }
            }
            Ok(StreamFrame::Win { acked_total }) => {
                #[cfg(test)]
                {
                    let mut dropped = false;
                    loop {
                        let v = self.drop_next_wins.load(Ordering::SeqCst);
                        if v == 0 {
                            break;
                        }
                        if self
                            .drop_next_wins
                            .compare_exchange_weak(v, v - 1, Ordering::SeqCst, Ordering::SeqCst)
                            .is_ok()
                        {
                            dropped = true;
                            break;
                        }
                    }
                    if dropped {
                        return;
                    }
                }
                if acked_total > st.max_win_acked {
                    st.max_win_acked = acked_total;
                }
            }
            Ok(StreamFrame::Fin) => {
                st.remote_fin = true;
                if let Some(tx) = st.peer_terminal_tx.take() {
                    let _ = tx.send(true);
                }
            }
            Ok(StreamFrame::Rst) => {
                st.remote_rst = true;
                if let Some(tx) = st.peer_terminal_tx.take() {
                    let _ = tx.send(true);
                }
            }
        }
        drop(st);
        self.wake.wake();
    }

    /// Registers a `PubMatch` watch sender to be signaled `true` on `FIN` or
    /// `RST` (or immediately if `FIN`/`RST` has already arrived).
    pub(super) fn notify_on_peer_terminal(&self, tx: tokio::sync::watch::Sender<bool>) {
        let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if st.remote_fin || st.remote_rst {
            let _ = tx.send(true);
        } else {
            st.peer_terminal_tx = Some(tx);
        }
    }

    pub(super) fn note_written(&self, n: usize) {
        let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        st.buffered_bytes = st.buffered_bytes.saturating_sub(n);
    }

    #[cfg(feature = "test-seams")]
    pub(super) fn buffered_bytes(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .buffered_bytes
    }
}

pub(super) struct PubMatch {
    tx: tokio::sync::watch::Sender<bool>,
    rx: tokio::sync::watch::Receiver<bool>,
    peer_gone: Arc<AtomicBool>,
    _listener: MatchingListener<()>,
}

impl PubMatch {
    pub(super) fn attach(pub_: &Publisher<'static>, wake: WakeSender) -> anyhow::Result<Self> {
        // Monotonic latch (`false -> true` only): once the peer's subscriber
        // has matched at least once (or `FIN`/`RST` arrives via
        // `terminal_notifier`), `rx` stays `true`.
        //
        // Zenoh's `declare_matches_listener_inner` checks live
        // `matching_status()` synchronously before `.wait()` returns and sets
        // its internal `current = true` + calls `callback(true)` when already
        // matched. Driving `ever_matched` solely from this callback keeps it in
        // lockstep with Zenoh's internal `current` flag.
        let (tx, rx) = tokio::sync::watch::channel(false);
        let ever_matched = Arc::new(AtomicBool::new(false));
        let peer_gone = Arc::new(AtomicBool::new(false));
        let ever_cl = Arc::clone(&ever_matched);
        let gone_cl = Arc::clone(&peer_gone);
        let wake_cb = wake;
        let tx_cl = tx.clone();
        let listener = pub_
            .matching_listener()
            .callback(move |status| {
                let m = status.matching();
                if m {
                    ever_cl.store(true, Ordering::Release);
                    let _ = tx_cl.send(true);
                } else if ever_cl.load(Ordering::Acquire) {
                    gone_cl.store(true, Ordering::Release);
                    wake_cb.wake();
                }
            })
            .wait()
            .map_err(|e| anyhow::anyhow!("attaching matching listener: {e}"))?;
        Ok(Self {
            tx,
            rx,
            peer_gone,
            _listener: listener,
        })
    }

    /// Watch sender that `RxState::notify_on_peer_terminal` signals on `FIN` or
    /// `RST` so `wait_matched` cannot stall when Zenoh coalesces a fast
    /// `false -> true -> false` matching lifecycle into zero callbacks.
    pub(super) fn terminal_notifier(&self) -> tokio::sync::watch::Sender<bool> {
        self.tx.clone()
    }

    /// Single synchronous check/re-arm called **once** by `run_stream_pump`
    /// after `remote_fin && write_buf.is_empty()` when `is_peer_gone()` is
    /// still `false`.
    ///
    /// Zenoh 1.10.2's `update_matching_status` dispatches transitions
    /// asynchronously on `ZRuntime::Net` and re-checks live `matching_status()`
    /// before flipping its listener's `current` flag; if a short-lived peer
    /// declares its subscriber, sends `FIN`, and drops its subscriber before
    /// `ZRuntime::Net` runs the `true` task, both `true` and `false` callbacks
    /// are dropped and `peer_gone` stays `false` forever.
    ///
    /// Attaching a fresh `MatchingListener` here executes Zenoh's synchronous
    /// `matching_status()` check under `current.lock()` inside
    /// `declare_matches_listener_inner`:
    /// - If the peer's subscriber is already absent (`matched_at_attach == false`
    ///   on return), peer departure is proven (we already received its `FIN`),
    ///   so we latch `peer_gone = true` and return `true`.
    /// - If the peer's subscriber is still present (true half-close or about to
    ///   drop), Zenoh synchronously sets the fresh listener's `current = true`
    ///   and invokes its callback with `true` (`matched_at_attach == true`).
    ///   Installing that fresh listener into `self._listener` guarantees that
    ///   **this fresh listener's callback** will receive `matching == false`,
    ///   latch `self.peer_gone = true`, and call `wake.wake()` when the peer
    ///   drops its subscriber later.
    pub(super) fn confirm_or_rearm_after_fin(
        &mut self,
        pub_: &Publisher<'static>,
        wake: &WakeSender,
    ) -> bool {
        if self.is_peer_gone() {
            return true;
        }
        let matched_at_attach = Arc::new(AtomicBool::new(false));
        let matched_cl = Arc::clone(&matched_at_attach);
        let gone_cl = Arc::clone(&self.peer_gone);
        let wake_cb = wake.clone();
        let fresh_listener = match pub_
            .matching_listener()
            .callback(move |status| {
                if status.matching() {
                    matched_cl.store(true, Ordering::Release);
                } else if matched_cl.load(Ordering::Acquire) {
                    gone_cl.store(true, Ordering::Release);
                    wake_cb.wake();
                }
            })
            .wait()
        {
            Ok(l) => l,
            Err(_) => {
                // Session closed: peer cannot remain matched.
                self.peer_gone.store(true, Ordering::Release);
                return true;
            }
        };
        if !matched_at_attach.load(Ordering::Acquire) {
            drop(fresh_listener);
            self.peer_gone.store(true, Ordering::Release);
            return true;
        }
        self._listener = fresh_listener;
        self.is_peer_gone()
    }

    pub(super) fn wait_matched(&mut self, ctx: &Context) -> Result<(), ContextError> {
        if *self.rx.borrow() {
            return Ok(());
        }
        block_on(async {
            loop {
                if *self.rx.borrow() {
                    return Ok(());
                }
                tokio::select! {
                    biased;
                    cerr = ctx.done() => return Err(cerr),
                    res = self.rx.changed() => {
                        if res.is_err() {
                            return Err(ContextError::Canceled);
                        }
                    }
                }
            }
        })
    }

    pub(super) fn is_peer_gone(&self) -> bool {
        self.peer_gone.load(Ordering::Acquire)
    }
}

/// Publishes one encoded frame on `tx_pub` (`Priority::DataLow`,
/// `CongestionControl::Block`). Zenoh's put future runs synchronously when
/// waited on, so an abort checks before/after `wait()`; a `put` blocked on a
/// full transport queue is bounded by Zenoh's `wait_before_close` (5 s default).
/// Returns `Err((reason, put_failed))` where `put_failed` is `true` iff the
/// underlying Zenoh `put()` returned an error (so the epilogue skips a second
/// `RST` `put()`).
pub(super) fn publish_frame(
    tx_pub: &Publisher<'static>,
    bytes: Vec<u8>,
    abort: &StreamAbort,
    abort_ctx: &Context,
) -> Result<(), (&'static str, bool)> {
    if abort.is_aborted() || abort_ctx.is_done() {
        return Err((abort.reason(), false));
    }
    match tx_pub.put(bytes).wait() {
        Ok(()) => Ok(()),
        Err(_) => {
            if abort.is_aborted() || abort_ctx.is_done() {
                Err((abort.reason(), true))
            } else {
                Err(("publish_error", true))
            }
        }
    }
}

pub(super) fn declare_stream_publisher(
    conn: &Conn,
    key: &str,
) -> anyhow::Result<Publisher<'static>> {
    conn.session()
        .declare_publisher(key.to_string())
        .congestion_control(CongestionControl::Block)
        .priority(STREAM_PRIORITY)
        .wait()
        .map_err(|e| anyhow::anyhow!("declaring stream publisher on {key}: {e}"))
}

pub(super) fn declare_stream_subscriber(
    conn: &Conn,
    key: &str,
    rx_state: Arc<RxState>,
) -> anyhow::Result<Subscriber<()>> {
    conn.session()
        .declare_subscriber(key.to_string())
        .callback(move |s| rx_state.on_sample(&s))
        .wait()
        .map_err(|e| anyhow::anyhow!("declaring stream subscriber on {key}: {e}"))
}
