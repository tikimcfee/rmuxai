//! Active TLS link registry, fast socket abort, and wakeable connect backoff
//! for `agent-busd` wake and network-change probes (rmuxai patch #3).
//!
//! Zenoh 1.10.2 does not expose an API (stable, unstable, or internal) to close
//! an individual transport/link or wake `Runtime::peers_connector_retry` out of
//! its backoff sleep. Keeping the registry and wakeable backoff here lets
//! `agent-busd` abort links whose local address or route disappeared and wake
//! connect retries at once, without vendoring the entire `zenoh` crate.

use std::{
    collections::HashMap,
    future::Future,
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::Duration,
};

#[cfg(unix)]
use std::os::fd::RawFd;

use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use zenoh_result::{bail, ZResult};

/// Initial connect-retry backoff (matches `agent_bus::zconfig`).
pub const BACKOFF_INIT: Duration = Duration::from_millis(250);
/// Maximum connect-retry backoff (matches `agent_bus::zconfig`).
pub const BACKOFF_MAX: Duration = Duration::from_millis(2000);

/// Metadata for a live [`crate::LinkUnicastTls`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActiveTlsLink {
    pub src_addr: SocketAddr,
    pub dst_addr: SocketAddr,
    pub is_outbound: bool,
}

struct LinkEntry {
    id: u64,
    info: ActiveTlsLink,
    #[cfg(unix)]
    fd: Arc<Mutex<Option<RawFd>>>,
}

static NEXT_LINK_ID: AtomicU64 = AtomicU64::new(1);
static ACTIVE_LINKS: OnceLock<Mutex<Vec<LinkEntry>>> = OnceLock::new();

fn links_table() -> &'static Mutex<Vec<LinkEntry>> {
    ACTIVE_LINKS.get_or_init(|| Mutex::new(Vec::new()))
}

/// Drops the link's registry entry and clears its raw fd handle *before* the
/// owning `LinkUnicastTls` drops its `TlsStream<TcpStream>`.
pub(crate) struct LinkGuard {
    id: u64,
    #[cfg(unix)]
    fd: Arc<Mutex<Option<RawFd>>>,
    endpoint_key: Option<String>,
    created_at: std::time::Instant,
}

impl LinkGuard {
    pub(crate) fn register(
        info: ActiveTlsLink,
        #[cfg(unix)] raw_fd: RawFd,
        endpoint_key: Option<String>,
    ) -> Self {
        let id = NEXT_LINK_ID.fetch_add(1, Ordering::Relaxed);
        #[cfg(unix)]
        let fd = Arc::new(Mutex::new(Some(raw_fd)));
        let entry = LinkEntry {
            id,
            info,
            #[cfg(unix)]
            fd: Arc::clone(&fd),
        };
        links_table().lock().unwrap().push(entry);
        Self {
            id,
            #[cfg(unix)]
            fd,
            endpoint_key,
            created_at: std::time::Instant::now(),
        }
    }
}

impl Drop for LinkGuard {
    fn drop(&mut self) {
        // Clear the fd under its lock BEFORE `LinkUnicastTls`'s `reader`/`writer`
        // fields drop and close the OS descriptor, so `abort_links_matching` can
        // never call `shutdown()` on a recycled fd.
        #[cfg(unix)]
        {
            *self.fd.lock().unwrap() = None;
        }
        let mut table = links_table().lock().unwrap();
        if let Some(pos) = table.iter().position(|e| e.id == self.id) {
            table.swap_remove(pos);
        }
        drop(table);

        // If an outbound link stayed alive at least one backoff window, reset its
        // backoff so Zenoh's immediate reconnect after a drop starts at 0 ms.
        // Short-lived links (e.g. rejected during Zenoh handshake) keep backing off.
        if let Some(ref ep) = self.endpoint_key {
            if self.created_at.elapsed() >= BACKOFF_INIT {
                if let Some(ctrl) = DIAL_CONTROLLER.get() {
                    ctrl.on_established_link_dropped(ep);
                }
            }
        }
    }
}

/// Snapshot of every currently live TLS link in this process.
pub fn active_links() -> Vec<ActiveTlsLink> {
    links_table()
        .lock()
        .unwrap()
        .iter()
        .map(|e| e.info)
        .collect()
}

/// Aborts every live TLS link for which `pred` returns `true` by calling
/// `shutdown(SHUT_RDWR)` on its underlying TCP socket, immediately waking Zenoh's
/// blocked `rx_task` without waiting for TLS flush or lease expiry.
#[cfg(unix)]
pub fn abort_links_matching(mut pred: impl FnMut(ActiveTlsLink) -> bool) -> usize {
    let targets: Vec<Arc<Mutex<Option<RawFd>>>> = {
        let table = links_table().lock().unwrap();
        table
            .iter()
            .filter(|e| pred(e.info))
            .map(|e| Arc::clone(&e.fd))
            .collect()
    };
    let mut closed = 0;
    for fd_lock in targets {
        let guard = fd_lock.lock().unwrap();
        if let Some(raw_fd) = *guard {
            // SAFETY: `LinkUnicastTls`'s `Drop` acquires this same mutex and sets
            // `None` before closing the `TcpStream`, so `raw_fd` is guaranteed to
            // stay open and belong to this link for the duration of the lock.
            let borrowed = unsafe { std::os::fd::BorrowedFd::borrow_raw(raw_fd) };
            let _ = socket2::SockRef::from(&borrowed).shutdown(std::net::Shutdown::Both);
            closed += 1;
        }
    }
    closed
}

#[cfg(not(unix))]
pub fn abort_links_matching(_pred: impl FnMut(ActiveTlsLink) -> bool) -> usize {
    0
}

/// Computes the exponential backoff delay after `failures` consecutive dial attempts:
/// `0 -> 0 ms`, `1 -> 250 ms`, `2 -> 500 ms`, `3 -> 1000 ms`, `4+ -> 2000 ms`.
pub fn backoff_delay(failures: u32) -> Duration {
    if failures == 0 {
        return Duration::ZERO;
    }
    let shift = (failures - 1).min(10);
    let ms = (BACKOFF_INIT.as_millis() as u64)
        .saturating_mul(1u64 << shift)
        .min(BACKOFF_MAX.as_millis() as u64);
    Duration::from_millis(ms)
}

#[derive(Debug, Clone)]
struct EndpointState {
    attempts: u32,
    next_allowed: Option<Instant>,
    seen_gen: u64,
    total_dials: u64,
}

impl Default for EndpointState {
    fn default() -> Self {
        Self {
            attempts: 0,
            next_allowed: None,
            seen_gen: 0,
            total_dials: 0,
        }
    }
}

/// Decision returned by [`BackoffTable::check_or_start`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DialSlot {
    /// Proceed with the dial now (attempt has been counted and scheduled).
    Start,
    /// Must wait until `deadline` (unless `redial_gen` or shutdown wakes first).
    WaitUntil(Instant),
}

/// Pure, time-injectable per-endpoint backoff table (unit-tested without real clocks).
#[derive(Debug, Default)]
struct BackoffTable {
    endpoints: HashMap<String, EndpointState>,
}

impl BackoffTable {
    fn check_or_start(&mut self, endpoint: &str, cur_gen: u64, now: Instant) -> DialSlot {
        let st = self.endpoints.entry(endpoint.to_string()).or_default();
        if st.seen_gen != cur_gen {
            st.attempts = 0;
            st.next_allowed = None;
            st.seen_gen = cur_gen;
        }
        if let Some(deadline) = st.next_allowed {
            if now < deadline {
                return DialSlot::WaitUntil(deadline);
            }
        }
        // Count the attempt immediately before dialing so even a post-TLS Zenoh
        // handshake rejection cannot turn Zenoh's 1 ms retry into a busy loop.
        st.attempts = st.attempts.saturating_add(1);
        st.total_dials = st.total_dials.saturating_add(1);
        st.seen_gen = cur_gen;
        st.next_allowed = Some(now + backoff_delay(st.attempts));
        DialSlot::Start
    }

    fn record_failure(&mut self, endpoint: &str, dial_gen: u64, now: Instant) {
        if let Some(st) = self.endpoints.get_mut(endpoint) {
            if st.seen_gen == dial_gen {
                let delay = backoff_delay(st.attempts.max(1));
                let next = now + delay;
                st.next_allowed = Some(match st.next_allowed {
                    Some(prev) if prev > next => prev,
                    _ => next,
                });
            }
        }
    }

    fn reset_endpoint(&mut self, endpoint: &str, new_gen: u64) {
        if let Some(st) = self.endpoints.get_mut(endpoint) {
            st.attempts = 0;
            st.next_allowed = None;
            st.seen_gen = new_gen;
        }
    }

    fn on_established_link_dropped(&mut self, endpoint: &str) {
        if let Some(st) = self.endpoints.get_mut(endpoint) {
            st.attempts = 0;
            st.next_allowed = None;
        }
    }

    fn total_dials(&self, endpoint: &str) -> u64 {
        self.endpoints.get(endpoint).map_or(0, |st| st.total_dials)
    }
}

/// Process-wide wakeable dial controller enabled by `agent-busd`.
pub struct DialController {
    table: Mutex<BackoffTable>,
    redial_tx: watch::Sender<u64>,
    shutdown: CancellationToken,
}

impl DialController {
    pub fn new(shutdown: CancellationToken) -> Self {
        let (redial_tx, _) = watch::channel(0u64);
        Self {
            table: Mutex::new(BackoffTable::default()),
            redial_tx,
            shutdown,
        }
    }

    /// Bumps the redial generation, waking any sleeping connect-retry backoff or
    /// cancelling an in-flight dial so Zenoh retries immediately.
    pub fn wake_redial(&self) -> u64 {
        let mut next = 0;
        self.redial_tx.send_modify(|g| {
            *g = g.wrapping_add(1);
            next = *g;
        });
        next
    }

    fn record_failure(&self, endpoint: &str, dial_gen: u64) {
        self.table
            .lock()
            .unwrap()
            .record_failure(endpoint, dial_gen, Instant::now());
    }

    fn reset_endpoint(&self, endpoint: &str, new_gen: u64) {
        self.table.lock().unwrap().reset_endpoint(endpoint, new_gen);
    }

    fn on_established_link_dropped(&self, endpoint: &str) {
        self.table
            .lock()
            .unwrap()
            .on_established_link_dropped(endpoint);
    }

    /// Total dial attempts initiated for `endpoint` (or all endpoints when `None`).
    pub fn total_dials(&self, endpoint: Option<&str>) -> u64 {
        let table = self.table.lock().unwrap();
        match endpoint {
            Some(ep) => table.total_dials(ep),
            None => table.endpoints.values().map(|s| s.total_dials).sum(),
        }
    }

    pub async fn before_dial(self: &Arc<Self>, endpoint: &str) -> ZResult<DialAttempt> {
        let mut redial_rx = self.redial_tx.subscribe();
        loop {
            if self.shutdown.is_cancelled() {
                bail!("TLS dial cancelled (shutdown)");
            }
            let cur_gen = *redial_rx.borrow_and_update();
            let slot = self
                .table
                .lock()
                .unwrap()
                .check_or_start(endpoint, cur_gen, Instant::now());
            match slot {
                DialSlot::Start => {
                    if redial_rx.has_changed().unwrap_or(false) {
                        let new_gen = *redial_rx.borrow_and_update();
                        self.reset_endpoint(endpoint, new_gen);
                        continue;
                    }
                    return Ok(DialAttempt {
                        controller: Arc::clone(self),
                        endpoint_key: endpoint.to_string(),
                        dial_gen: cur_gen,
                        redial_rx,
                        shutdown: self.shutdown.clone(),
                    });
                }
                DialSlot::WaitUntil(deadline) => {
                    tokio::select! {
                        biased;
                        _ = self.shutdown.cancelled() => {
                            bail!("TLS dial cancelled (shutdown)");
                        }
                        res = redial_rx.changed() => {
                            if res.is_err() {
                                bail!("TLS dial channel closed");
                            }
                            continue;
                        }
                        _ = tokio::time::sleep_until(deadline) => {
                            continue;
                        }
                    }
                }
            }
        }
    }

    pub async fn run_dial<T, F>(attempt: DialAttempt, fut: F) -> ZResult<T>
    where
        F: Future<Output = ZResult<T>>,
    {
        let DialAttempt {
            controller,
            endpoint_key,
            dial_gen,
            mut redial_rx,
            shutdown,
        } = attempt;
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => {
                bail!("TLS dial cancelled (shutdown)");
            }
            res = redial_rx.changed() => {
                if res.is_ok() {
                    let new_gen = *redial_rx.borrow_and_update();
                    controller.reset_endpoint(&endpoint_key, new_gen);
                }
                bail!("TLS dial aborted for immediate redial");
            }
            res = fut => {
                if res.is_err() {
                    controller.record_failure(&endpoint_key, dial_gen);
                }
                res
            }
        }
    }
}

pub struct DialAttempt {
    controller: Arc<DialController>,
    endpoint_key: String,
    dial_gen: u64,
    redial_rx: watch::Receiver<u64>,
    shutdown: CancellationToken,
}

static DIAL_CONTROLLER: OnceLock<Arc<DialController>> = OnceLock::new();

/// Enables wakeable connect-retry backoff in `LinkManagerUnicastTls::new_link`
/// for this process (`agent-busd`). Call once before opening the Zenoh router.
pub fn enable_wakeable_dial(shutdown: CancellationToken) -> Arc<DialController> {
    Arc::clone(DIAL_CONTROLLER.get_or_init(|| Arc::new(DialController::new(shutdown))))
}

/// Wakes any connect-retry backoff or in-flight dial managed by [`enable_wakeable_dial`].
/// Returns `true` if wakeable dial is enabled.
pub fn wake_redial() -> bool {
    if let Some(ctrl) = DIAL_CONTROLLER.get() {
        ctrl.wake_redial();
        true
    } else {
        false
    }
}

pub(crate) async fn before_dial(endpoint: &str) -> ZResult<Option<DialAttempt>> {
    match DIAL_CONTROLLER.get() {
        Some(ctrl) => ctrl.before_dial(endpoint).await.map(Some),
        None => Ok(None),
    }
}

pub(crate) async fn run_dial<T, F>(attempt: Option<DialAttempt>, fut: F) -> ZResult<T>
where
    F: Future<Output = ZResult<T>>,
{
    match attempt {
        Some(a) => DialController::run_dial(a, fut).await,
        None => fut.await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_schedule_matches_zconfig() {
        assert_eq!(backoff_delay(0), Duration::ZERO);
        assert_eq!(backoff_delay(1), Duration::from_millis(250));
        assert_eq!(backoff_delay(2), Duration::from_millis(500));
        assert_eq!(backoff_delay(3), Duration::from_millis(1000));
        assert_eq!(backoff_delay(4), Duration::from_millis(2000));
        assert_eq!(backoff_delay(5), Duration::from_millis(2000));
        assert_eq!(backoff_delay(100), Duration::from_millis(2000));
    }

    #[test]
    fn backoff_table_bounds_attempts_and_wakes_on_gen() {
        let mut table = BackoffTable::default();
        let t0 = Instant::now();
        let ep = "127.0.0.1:7422";

        // Attempt 1 runs immediately; retry 1 ms later is blocked until +250 ms.
        assert_eq!(table.check_or_start(ep, 0, t0), DialSlot::Start);
        assert_eq!(table.total_dials(ep), 1);
        table.record_failure(ep, 0, t0);
        assert_eq!(
            table.check_or_start(ep, 0, t0 + Duration::from_millis(1)),
            DialSlot::WaitUntil(t0 + Duration::from_millis(250))
        );
        assert_eq!(table.total_dials(ep), 1);

        // Even without record_failure (e.g. post-TLS Zenoh handshake reject),
        // the start-time deadline prevents a busy loop.
        assert_eq!(
            table.check_or_start(ep, 0, t0 + Duration::from_millis(249)),
            DialSlot::WaitUntil(t0 + Duration::from_millis(250))
        );

        // Attempt 2 at +250 ms -> next wait 500 ms (until +750 ms).
        let t2 = t0 + Duration::from_millis(250);
        assert_eq!(table.check_or_start(ep, 0, t2), DialSlot::Start);
        assert_eq!(table.total_dials(ep), 2);
        assert_eq!(
            table.check_or_start(ep, 0, t2 + Duration::from_millis(1)),
            DialSlot::WaitUntil(t2 + Duration::from_millis(500))
        );

        // Attempt 3 at +750 ms -> next wait 1000 ms.
        let t3 = t2 + Duration::from_millis(500);
        assert_eq!(table.check_or_start(ep, 0, t3), DialSlot::Start);
        assert_eq!(table.total_dials(ep), 3);

        // Attempt 4 at +1750 ms -> next wait 2000 ms.
        let t4 = t3 + Duration::from_millis(1000);
        assert_eq!(table.check_or_start(ep, 0, t4), DialSlot::Start);
        assert_eq!(table.total_dials(ep), 4);
        assert_eq!(
            table.check_or_start(ep, 0, t4 + Duration::from_millis(10)),
            DialSlot::WaitUntil(t4 + Duration::from_millis(2000))
        );

        // Bumping redial_gen wakes immediately (0 ms wait) and resets the schedule.
        assert_eq!(
            table.check_or_start(ep, 1, t4 + Duration::from_millis(10)),
            DialSlot::Start
        );
        assert_eq!(table.total_dials(ep), 5);
        // After the woken attempt fails, backoff restarts at 250 ms.
        assert_eq!(
            table.check_or_start(ep, 1, t4 + Duration::from_millis(11)),
            DialSlot::WaitUntil(t4 + Duration::from_millis(260))
        );
    }

    #[test]
    fn established_link_drop_resets_backoff_to_zero() {
        let mut table = BackoffTable::default();
        let t0 = Instant::now();
        let ep = "127.0.0.1:7422";

        assert_eq!(table.check_or_start(ep, 0, t0), DialSlot::Start);
        table.on_established_link_dropped(ep);
        assert_eq!(
            table.check_or_start(ep, 0, t0 + Duration::from_millis(1)),
            DialSlot::Start
        );
        assert_eq!(table.total_dials(ep), 2);
    }
}
