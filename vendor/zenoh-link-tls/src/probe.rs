//! Active TLS link registry, fast socket abort, and wakeable connect backoff
//! for `agent-busd` wake and network-change probes (rmuxai patch #3).
//!
//! Zenoh 1.10.2 does not expose an API (stable, unstable, or internal) to close
//! an individual transport/link or wake `Runtime::peers_connector_retry` out of
//! its backoff sleep. Keeping the registry and wakeable backoff here lets
//! `agent-busd` abort links whose local address or route disappeared and wake
//! connect retries at once, without vendoring the entire `zenoh` crate.

use std::{
    collections::{HashMap, HashSet},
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

/// Summary of links aborted by [`abort_links_matching`] or [`abort_untrusted_links`].
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct AbortResult {
    pub closed: usize,
    /// Deduplicated configured outbound endpoint keys whose link was aborted.
    pub closed_endpoints: Vec<String>,
}

struct LinkEntry {
    id: u64,
    info: ActiveTlsLink,
    #[cfg(unix)]
    fd: Arc<Mutex<Option<RawFd>>>,
    endpoint_key: Option<String>,
    /// The peer's end-entity certificate (DER) as presented in the TLS handshake, on both
    /// accepted and dialed links; `None` when the peer presented none.
    peer_cert: Option<Arc<[u8]>>,
    /// Set strictly on Zenoh's transport link-added event (`LinkEvent::Put`),
    /// never on wall-clock age.
    established: bool,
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
    dial_gen: Option<u64>,
}

impl LinkGuard {
    pub(crate) fn register(
        info: ActiveTlsLink,
        #[cfg(unix)] raw_fd: RawFd,
        endpoint_key: Option<String>,
        dial_gen: Option<u64>,
        peer_cert: Option<Arc<[u8]>>,
    ) -> Self {
        let id = NEXT_LINK_ID.fetch_add(1, Ordering::Relaxed);
        #[cfg(unix)]
        let fd = Arc::new(Mutex::new(Some(raw_fd)));
        let entry = LinkEntry {
            id,
            info,
            #[cfg(unix)]
            fd: Arc::clone(&fd),
            endpoint_key: endpoint_key.clone(),
            peer_cert: peer_cert.clone(),
            established: false,
        };
        links_table().lock().unwrap().push(entry);
        // rmuxai patch #4: the certificate was verified during the handshake, possibly under
        // anchors a reload has since replaced, and that reload's scan may have run before the
        // push above. A reload swaps the anchors then scans the table; registration pushes then
        // checks the anchors; so one of the two always sees a link the new anchors refuse.
        if crate::trust::dynamic_trust_enabled() {
            if let Some(der) = peer_cert.as_deref() {
                if !crate::trust::peer_cert_trusted(der, info.is_outbound) {
                    tracing::warn!(
                        "TLS link {} => {}: the peer's certificate is no longer trusted; closing it",
                        info.src_addr,
                        info.dst_addr
                    );
                    #[cfg(unix)]
                    shutdown_fd(&fd);
                }
            }
        }
        Self {
            id,
            #[cfg(unix)]
            fd,
            endpoint_key,
            dial_gen,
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
        let was_established = {
            let mut table = links_table().lock().unwrap();
            if let Some(pos) = table.iter().position(|e| e.id == self.id) {
                table.swap_remove(pos).established
            } else {
                false
            }
        };

        // If an outbound TLS link dropped before Zenoh's transport handshake
        // established it (for example, a hub rejecting the client certificate
        // after TLS 1.3 finished), push its backoff forward from failure time.
        // Established links already had their backoff reset by
        // `mark_link_established`, so they redial immediately on drop.
        if !was_established {
            if let (Some(ep), Some(dial_gen)) = (self.endpoint_key.as_deref(), self.dial_gen) {
                if let Some(ctrl) = DIAL_CONTROLLER.get() {
                    ctrl.on_unestablished_link_dropped(ep, dial_gen);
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

/// Snapshot of configured outbound endpoint keys that currently hold a live TLS link.
pub fn active_outbound_endpoints() -> HashSet<String> {
    links_table()
        .lock()
        .unwrap()
        .iter()
        .filter(|e| e.info.is_outbound)
        .filter_map(|e| e.endpoint_key.clone())
        .collect()
}

/// Marks the live outbound TLS link matching `(src_addr, dst_addr)` as having
/// completed Zenoh's transport handshake, resetting connect-retry backoff for
/// its configured endpoint key.
///
/// Called by `agent-busd` from Zenoh's `link_events_listener` (`SampleKind::Put`),
/// never from a wall-clock timer.
pub fn mark_link_established(src_addr: SocketAddr, dst_addr: SocketAddr) -> bool {
    let endpoint_key = {
        let mut table = links_table().lock().unwrap();
        match table.iter_mut().find(|e| {
            e.info.is_outbound && e.info.src_addr == src_addr && e.info.dst_addr == dst_addr
        }) {
            Some(entry) => {
                entry.established = true;
                entry.endpoint_key.clone()
            }
            None => return false,
        }
    };
    if let (Some(ep), Some(ctrl)) = (endpoint_key.as_deref(), DIAL_CONTROLLER.get()) {
        ctrl.on_transport_established(ep);
    }
    true
}

/// Aborts every live TLS link for which `pred` returns `true` by calling
/// `shutdown(SHUT_RDWR)` on its underlying TCP socket, immediately waking Zenoh's
/// blocked `rx_task` without waiting for TLS flush or lease expiry.
///
/// Snapshots the link table before calling `pred` so syscalls inside `pred`
/// (such as kernel route lookups) never run while holding the global mutex.
pub fn abort_links_matching(mut pred: impl FnMut(ActiveTlsLink) -> bool) -> AbortResult {
    abort_where(|view| pred(view.link))
}

/// One live link, as [`abort_untrusted_links`] shows it to its `also` predicate.
#[derive(Debug, Clone, Copy)]
pub struct LinkView<'a> {
    pub link: ActiveTlsLink,
    /// The configured endpoint a dialed link was opened for (`None` on accepted links).
    pub endpoint_key: Option<&'a str>,
    /// The peer's end-entity certificate (DER) from the handshake; `None` if it presented none.
    pub peer_cert: Option<&'a [u8]>,
}

/// Aborts (as [`abort_links_matching`] does) every live TLS link whose recorded peer
/// certificate no longer verifies against the anchors in force (only with dynamic trust on,
/// and checked as the handshake checked it: see `trust::peer_cert_trusted`), plus every link
/// `also` picks. After an untrust, a rename to a new key, or a key rotation, links whose peer
/// is no longer trusted go down at once instead of living on until they next drop; a peer that
/// re-signed its certificate under a trusted name and key keeps its link. Links whose peer
/// presented no certificate are left to `also`.
pub fn abort_untrusted_links(also: impl FnMut(&LinkView<'_>) -> bool) -> AbortResult {
    abort_untrusted_links_where(|_| true, also)
}

/// [`abort_untrusted_links`], limited to links `scope` accepts (tests use it to stay off links
/// other tests in the same process own).
pub(crate) fn abort_untrusted_links_where(
    mut scope: impl FnMut(&LinkView<'_>) -> bool,
    mut also: impl FnMut(&LinkView<'_>) -> bool,
) -> AbortResult {
    let dynamic = crate::trust::dynamic_trust_enabled();
    abort_where(|view| {
        scope(view)
            && ((dynamic
                && view.peer_cert.is_some_and(|der| {
                    !crate::trust::peer_cert_trusted(der, view.link.is_outbound)
                }))
                || also(view))
    })
}

/// Snapshots the link table, then shuts down every link `pred` picks (given its metadata,
/// endpoint key and peer certificate), never running `pred` under the table lock.
#[cfg(unix)]
fn abort_where(mut pred: impl FnMut(&LinkView<'_>) -> bool) -> AbortResult {
    type Snapshot = (
        ActiveTlsLink,
        Arc<Mutex<Option<RawFd>>>,
        Option<String>,
        Option<Arc<[u8]>>,
    );
    let snapshot: Vec<Snapshot> = {
        let table = links_table().lock().unwrap();
        table
            .iter()
            .map(|e| {
                (
                    e.info,
                    Arc::clone(&e.fd),
                    e.endpoint_key.clone(),
                    e.peer_cert.clone(),
                )
            })
            .collect()
    };
    let mut result = AbortResult::default();
    for (info, fd_lock, endpoint_key, peer_cert) in snapshot {
        let view = LinkView {
            link: info,
            endpoint_key: endpoint_key.as_deref(),
            peer_cert: peer_cert.as_deref(),
        };
        if !pred(&view) {
            continue;
        }
        if shutdown_fd(&fd_lock) {
            result.closed += 1;
            if let Some(ep) = endpoint_key {
                if !result.closed_endpoints.contains(&ep) {
                    result.closed_endpoints.push(ep);
                }
            }
        }
    }
    result
}

/// Shuts down the link's socket if it is still open; returns whether it was.
#[cfg(unix)]
fn shutdown_fd(fd_lock: &Mutex<Option<RawFd>>) -> bool {
    let guard = fd_lock.lock().unwrap();
    let Some(raw_fd) = *guard else {
        return false;
    };
    // SAFETY: `LinkUnicastTls`'s `Drop` acquires this same mutex and sets
    // `None` before closing the `TcpStream`, so `raw_fd` is guaranteed to
    // stay open and belong to this link for the duration of the lock.
    let borrowed = unsafe { std::os::fd::BorrowedFd::borrow_raw(raw_fd) };
    let _ = socket2::SockRef::from(&borrowed).shutdown(std::net::Shutdown::Both);
    true
}

/// A deliberate no-op off unix: the link table keeps no socket handle there (`LinkGuard`
/// records a raw fd only on unix), so nothing can be shut down and nothing is reported closed.
/// Every host the fleet runs on is unix; a non-unix port would need a handle kept here first.
/// The registration re-check (`LinkGuard::register`) is likewise unix-only.
#[cfg(not(unix))]
fn abort_where(_pred: impl FnMut(&LinkView<'_>) -> bool) -> AbortResult {
    AbortResult::default()
}

/// Computes the exponential backoff delay after `failures` consecutive dial attempts
/// using the default `BACKOFF_INIT..=BACKOFF_MAX` schedule:
/// `0 -> 0 ms`, `1 -> 250 ms`, `2 -> 500 ms`, `3 -> 1000 ms`, `4+ -> 2000 ms`.
pub fn backoff_delay(failures: u32) -> Duration {
    backoff_delay_with(failures, BACKOFF_INIT, BACKOFF_MAX)
}

fn backoff_delay_with(failures: u32, init: Duration, max: Duration) -> Duration {
    if failures == 0 {
        return Duration::ZERO;
    }
    let shift = (failures - 1).min(20);
    let init_ms = init.as_millis() as u64;
    let max_ms = (max.as_millis() as u64).max(init_ms);
    let ms = init_ms.saturating_mul(1u64 << shift).min(max_ms);
    Duration::from_millis(ms)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndpointPhase {
    /// Not waiting in `before_dial` and not inside an active TCP/TLS `run_dial`.
    Idle,
    /// Sleeping inside `before_dial` until `next_allowed`.
    BackingOff,
    /// Inside `run_dial` performing TCP/TLS connect.
    Dialing,
}

#[derive(Debug, Clone)]
struct EndpointState {
    attempts: u32,
    next_allowed: Option<Instant>,
    gen: u64,
    phase: EndpointPhase,
    shutdown_bailed: bool,
    total_dials: u64,
}

impl Default for EndpointState {
    fn default() -> Self {
        Self {
            attempts: 0,
            next_allowed: None,
            gen: 0,
            phase: EndpointPhase::Idle,
            shutdown_bailed: false,
            total_dials: 0,
        }
    }
}

/// Decision returned by [`BackoffTable::check_or_start`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DialDecision {
    /// Proceed with the dial now (attempt has been counted and `phase` is `Dialing`).
    Start { dial_gen: u64 },
    /// Must wait until `deadline` (unless this endpoint's gen or shutdown wakes first).
    WaitUntil { deadline: Instant },
    /// Shutdown is active: unwind Zenoh's connector once without starting a dial.
    ShutdownBail,
    /// Shutdown is active and we already bailed recently: wait until `deadline`
    /// without dialing so Zenoh's 1 ms retry never spins at 1 kHz if runtime
    /// cancellation hasn't landed yet.
    ShutdownWaitUntil { deadline: Instant },
}

/// Pure, time-injectable per-endpoint backoff table (unit-tested without real clocks).
#[derive(Debug)]
struct BackoffTable {
    backoff_init: Duration,
    backoff_max: Duration,
    endpoints: HashMap<String, EndpointState>,
}

impl Default for BackoffTable {
    fn default() -> Self {
        Self::new(BACKOFF_INIT, BACKOFF_MAX)
    }
}

impl BackoffTable {
    fn new(backoff_init: Duration, backoff_max: Duration) -> Self {
        Self {
            backoff_init,
            backoff_max: backoff_max.max(backoff_init),
            endpoints: HashMap::new(),
        }
    }

    fn check_or_start(
        &mut self,
        endpoint: &str,
        now: Instant,
        shutting_down: bool,
    ) -> DialDecision {
        let delay_init = self.backoff_init;
        let delay_max = self.backoff_max;
        let st = self.endpoints.entry(endpoint.to_string()).or_default();

        if shutting_down {
            if !st.shutdown_bailed {
                st.shutdown_bailed = true;
                st.phase = EndpointPhase::Idle;
                st.attempts = st.attempts.saturating_add(1);
                st.next_allowed =
                    Some(now + backoff_delay_with(st.attempts, delay_init, delay_max));
                return DialDecision::ShutdownBail;
            }
            if let Some(deadline) = st.next_allowed {
                if now < deadline {
                    st.phase = EndpointPhase::BackingOff;
                    return DialDecision::ShutdownWaitUntil { deadline };
                }
            }
            st.phase = EndpointPhase::Idle;
            st.attempts = st.attempts.saturating_add(1);
            st.next_allowed = Some(now + backoff_delay_with(st.attempts, delay_init, delay_max));
            return DialDecision::ShutdownBail;
        }

        if let Some(deadline) = st.next_allowed {
            if now < deadline {
                st.phase = EndpointPhase::BackingOff;
                return DialDecision::WaitUntil { deadline };
            }
        }

        // Count the attempt immediately before dialing so even a post-TLS Zenoh
        // handshake rejection cannot turn Zenoh's 1 ms retry into a busy loop.
        st.attempts = st.attempts.saturating_add(1);
        st.total_dials = st.total_dials.saturating_add(1);
        st.phase = EndpointPhase::Dialing;
        st.next_allowed = Some(now + backoff_delay_with(st.attempts, delay_init, delay_max));
        DialDecision::Start { dial_gen: st.gen }
    }

    fn mark_shutdown_bailed(&mut self, endpoint: &str, now: Instant) {
        let delay_init = self.backoff_init;
        let delay_max = self.backoff_max;
        let st = self.endpoints.entry(endpoint.to_string()).or_default();
        st.shutdown_bailed = true;
        st.phase = EndpointPhase::Idle;
        st.attempts = st.attempts.saturating_add(1);
        st.next_allowed = Some(now + backoff_delay_with(st.attempts, delay_init, delay_max));
    }

    fn clear_phase(&mut self, endpoint: &str, expected: EndpointPhase) {
        if let Some(st) = self.endpoints.get_mut(endpoint) {
            if st.phase == expected {
                st.phase = EndpointPhase::Idle;
            }
        }
    }

    fn endpoint_gen(&self, endpoint: &str) -> u64 {
        self.endpoints.get(endpoint).map_or(0, |st| st.gen)
    }

    fn record_failure(&mut self, endpoint: &str, dial_gen: u64, now: Instant) {
        let delay_init = self.backoff_init;
        let delay_max = self.backoff_max;
        if let Some(st) = self.endpoints.get_mut(endpoint) {
            if st.gen == dial_gen {
                let delay = backoff_delay_with(st.attempts.max(1), delay_init, delay_max);
                let next = now + delay;
                st.next_allowed = Some(match st.next_allowed {
                    Some(prev) if prev > next => prev,
                    _ => next,
                });
            }
        }
    }

    fn on_transport_established(&mut self, endpoint: &str) {
        if let Some(st) = self.endpoints.get_mut(endpoint) {
            st.attempts = 0;
            st.next_allowed = None;
        }
    }

    /// Bumps the generation and clears backoff ONLY for endpoints that either
    /// had a link closed by the probe (`closed_endpoints`) or are currently down
    /// mid-backoff (`BackingOff`, or in Zenoh's 1 ms retry gap with pending
    /// backoff and no live link). Healthy links and in-flight `Dialing` peers
    /// are left untouched so netlink churn never cancels healthy or active dials.
    fn wake_endpoints(
        &mut self,
        closed_endpoints: &[String],
        active_endpoints: &HashSet<String>,
        now: Instant,
    ) -> usize {
        let mut woken = 0usize;
        for (ep, st) in &mut self.endpoints {
            let closed_hit = closed_endpoints.iter().any(|c| c == ep);
            let mid_backoff = st.phase == EndpointPhase::BackingOff
                || (st.phase == EndpointPhase::Idle
                    && st.next_allowed.is_some_and(|d| d > now)
                    && !active_endpoints.contains(ep));
            if closed_hit || mid_backoff {
                st.gen = st.gen.wrapping_add(1);
                st.attempts = 0;
                st.next_allowed = None;
                woken += 1;
            }
        }
        woken
    }

    fn total_dials(&self, endpoint: &str) -> u64 {
        self.endpoints.get(endpoint).map_or(0, |st| st.total_dials)
    }
}

/// Restores an endpoint's phase back to `Idle` when a wait or dial future ends
/// or is cancelled/dropped.
struct PhaseGuard<'a> {
    ctrl: &'a DialController,
    endpoint: &'a str,
    expected: EndpointPhase,
}

impl<'a> PhaseGuard<'a> {
    fn new(ctrl: &'a DialController, endpoint: &'a str, expected: EndpointPhase) -> Self {
        Self {
            ctrl,
            endpoint,
            expected,
        }
    }
}

impl Drop for PhaseGuard<'_> {
    fn drop(&mut self) {
        self.ctrl
            .table
            .lock()
            .unwrap()
            .clear_phase(self.endpoint, self.expected);
    }
}

/// Process-wide wakeable dial controller enabled by `agent-busd`.
pub struct DialController {
    table: Mutex<BackoffTable>,
    notify_tx: watch::Sender<u64>,
    shutdown: CancellationToken,
}

impl DialController {
    pub fn new(shutdown: CancellationToken) -> Self {
        Self::with_backoff(shutdown, BACKOFF_INIT, BACKOFF_MAX)
    }

    pub fn with_backoff(
        shutdown: CancellationToken,
        backoff_init: Duration,
        backoff_max: Duration,
    ) -> Self {
        let (notify_tx, _) = watch::channel(0u64);
        Self {
            table: Mutex::new(BackoffTable::new(backoff_init, backoff_max)),
            notify_tx,
            shutdown,
        }
    }

    /// Wakes endpoints that are down mid-backoff or whose link was just closed
    /// by a probe (`closed_endpoints`), leaving healthy links and in-flight
    /// dials untouched. Returns how many endpoints were woken.
    pub fn wake_endpoints(
        &self,
        closed_endpoints: &[String],
        active_endpoints: &HashSet<String>,
    ) -> usize {
        let woken = self.table.lock().unwrap().wake_endpoints(
            closed_endpoints,
            active_endpoints,
            Instant::now(),
        );
        if woken > 0 {
            self.notify_tx.send_modify(|n| *n = n.wrapping_add(1));
        }
        woken
    }

    /// Resets connect-retry backoff for `endpoint` when Zenoh's transport
    /// handshake completes (event-driven, never age-based).
    pub fn on_transport_established(&self, endpoint: &str) {
        self.table
            .lock()
            .unwrap()
            .on_transport_established(endpoint);
    }

    /// Pushes backoff forward from failure time when an outbound TLS link drops
    /// before Zenoh's transport handshake established it.
    pub fn on_unestablished_link_dropped(&self, endpoint: &str, dial_gen: u64) {
        self.record_failure(endpoint, dial_gen);
    }

    fn record_failure(&self, endpoint: &str, dial_gen: u64) {
        self.table
            .lock()
            .unwrap()
            .record_failure(endpoint, dial_gen, Instant::now());
    }

    fn mark_shutdown_bailed(&self, endpoint: &str, now: Instant) {
        self.table
            .lock()
            .unwrap()
            .mark_shutdown_bailed(endpoint, now);
    }

    fn endpoint_gen(&self, endpoint: &str) -> u64 {
        self.table.lock().unwrap().endpoint_gen(endpoint)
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
        let mut notify_rx = self.notify_tx.subscribe();
        loop {
            // Observe the current notify generation BEFORE checking the table so
            // any wake occurring concurrently with `check_or_start` marks
            // `notify_rx` as changed and is never missed.
            let _ = notify_rx.borrow_and_update();
            let decision = self.table.lock().unwrap().check_or_start(
                endpoint,
                Instant::now(),
                self.shutdown.is_cancelled(),
            );
            match decision {
                DialDecision::Start { dial_gen } => {
                    return Ok(DialAttempt {
                        controller: Arc::clone(self),
                        endpoint_key: endpoint.to_string(),
                        dial_gen,
                        notify_rx,
                        shutdown: self.shutdown.clone(),
                    });
                }
                DialDecision::ShutdownBail => {
                    bail!("TLS dial cancelled (shutdown)");
                }
                DialDecision::ShutdownWaitUntil { deadline } => {
                    let _guard = PhaseGuard::new(self, endpoint, EndpointPhase::BackingOff);
                    tokio::time::sleep_until(deadline).await;
                    continue;
                }
                DialDecision::WaitUntil { deadline } => {
                    let _guard = PhaseGuard::new(self, endpoint, EndpointPhase::BackingOff);
                    tokio::select! {
                        biased;
                        _ = self.shutdown.cancelled() => {
                            drop(_guard);
                            self.mark_shutdown_bailed(endpoint, Instant::now());
                            bail!("TLS dial cancelled (shutdown)");
                        }
                        res = notify_rx.changed() => {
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
        let mut attempt = attempt;
        tokio::pin!(fut);
        loop {
            tokio::select! {
                biased;
                _ = attempt.shutdown.cancelled() => {
                    attempt
                        .controller
                        .mark_shutdown_bailed(&attempt.endpoint_key, Instant::now());
                    bail!("TLS dial cancelled (shutdown)");
                }
                res = attempt.notify_rx.changed() => {
                    if res.is_err() {
                        bail!("TLS dial channel closed");
                    }
                    let _ = attempt.notify_rx.borrow_and_update();
                    if attempt.controller.endpoint_gen(&attempt.endpoint_key) != attempt.dial_gen {
                        bail!("TLS dial aborted for immediate redial");
                    }
                    // Another endpoint was woken; keep this in-flight dial running.
                }
                res = &mut fut => {
                    if res.is_err() {
                        attempt
                            .controller
                            .record_failure(&attempt.endpoint_key, attempt.dial_gen);
                    }
                    return res;
                }
            }
        }
    }
}

pub struct DialAttempt {
    controller: Arc<DialController>,
    endpoint_key: String,
    dial_gen: u64,
    notify_rx: watch::Receiver<u64>,
    shutdown: CancellationToken,
}

impl DialAttempt {
    pub fn dial_gen(&self) -> u64 {
        self.dial_gen
    }
}

impl Drop for DialAttempt {
    fn drop(&mut self) {
        self.controller
            .table
            .lock()
            .unwrap()
            .clear_phase(&self.endpoint_key, EndpointPhase::Dialing);
    }
}

static DIAL_CONTROLLER: OnceLock<Arc<DialController>> = OnceLock::new();

/// Enables wakeable connect-retry backoff in `LinkManagerUnicastTls::new_link`
/// for this process (`agent-busd`). Call once before opening the Zenoh router.
pub fn enable_wakeable_dial(shutdown: CancellationToken) -> Arc<DialController> {
    enable_wakeable_dial_with_backoff(shutdown, BACKOFF_INIT, BACKOFF_MAX)
}

/// Enables wakeable connect-retry backoff with explicit `backoff_init..=backoff_max`
/// bounds (used by `agent-busd` tests to make backoff wakeups purely event-decided).
pub fn enable_wakeable_dial_with_backoff(
    shutdown: CancellationToken,
    backoff_init: Duration,
    backoff_max: Duration,
) -> Arc<DialController> {
    Arc::clone(DIAL_CONTROLLER.get_or_init(|| {
        Arc::new(DialController::with_backoff(
            shutdown,
            backoff_init,
            backoff_max,
        ))
    }))
}

/// Wakes endpoints managed by [`enable_wakeable_dial`] that are down mid-backoff
/// or whose link was just closed by a probe (`closed_endpoints`).
/// Returns the number of endpoints woken (0 if none needed waking or wakeable
/// dial is not enabled).
pub fn wake_endpoints(closed_endpoints: &[String]) -> usize {
    if let Some(ctrl) = DIAL_CONTROLLER.get() {
        let active = active_outbound_endpoints();
        ctrl.wake_endpoints(closed_endpoints, &active)
    } else {
        0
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
    fn backoff_table_bounds_attempts_and_wakes_only_mid_backoff_or_closed() {
        let mut table = BackoffTable::default();
        let t0 = Instant::now();
        let ep = "127.0.0.1:7422";
        let empty = HashSet::new();

        // Attempt 1 runs immediately; retry 1 ms later is blocked until +250 ms.
        assert_eq!(
            table.check_or_start(ep, t0, false),
            DialDecision::Start { dial_gen: 0 }
        );
        table.clear_phase(ep, EndpointPhase::Dialing);
        table.record_failure(ep, 0, t0);
        assert_eq!(
            table.check_or_start(ep, t0 + Duration::from_millis(1), false),
            DialDecision::WaitUntil {
                deadline: t0 + Duration::from_millis(250),
            }
        );
        assert_eq!(table.total_dials(ep), 1);

        // Attempt 2 at +250 ms -> next wait 500 ms (until +750 ms).
        let t2 = t0 + Duration::from_millis(250);
        table.clear_phase(ep, EndpointPhase::BackingOff);
        assert_eq!(
            table.check_or_start(ep, t2, false),
            DialDecision::Start { dial_gen: 0 }
        );
        // While Dialing (in-flight), a probe with no closed links does NOT wake ep!
        assert_eq!(table.wake_endpoints(&[], &empty, t2), 0);
        assert_eq!(table.endpoint_gen(ep), 0);
        table.clear_phase(ep, EndpointPhase::Dialing);
        table.record_failure(ep, 0, t2);

        // Parked mid-backoff: wake_endpoints with no closed links DOES wake ep!
        assert_eq!(
            table.check_or_start(ep, t2 + Duration::from_millis(10), false),
            DialDecision::WaitUntil {
                deadline: t2 + Duration::from_millis(500),
            }
        );
        assert_eq!(
            table.wake_endpoints(&[], &empty, t2 + Duration::from_millis(10)),
            1
        );
        assert_eq!(table.endpoint_gen(ep), 1);
        table.clear_phase(ep, EndpointPhase::BackingOff);
        assert_eq!(
            table.check_or_start(ep, t2 + Duration::from_millis(10), false),
            DialDecision::Start { dial_gen: 1 }
        );
        table.clear_phase(ep, EndpointPhase::Dialing);

        // Once established, wake_endpoints with no closed links does NOT bump gen.
        table.on_transport_established(ep);
        let mut active = HashSet::new();
        active.insert(ep.to_string());
        assert_eq!(
            table.wake_endpoints(&[], &active, t2 + Duration::from_millis(20)),
            0
        );
        assert_eq!(table.endpoint_gen(ep), 1);

        // If the probe closed ep's link, wake_endpoints DOES bump gen.
        assert_eq!(
            table.wake_endpoints(&[ep.to_string()], &empty, t2 + Duration::from_millis(20),),
            1
        );
        assert_eq!(table.endpoint_gen(ep), 2);
    }

    #[test]
    fn transport_established_resets_backoff_to_zero() {
        let mut table = BackoffTable::default();
        let t0 = Instant::now();
        let ep = "127.0.0.1:7422";

        assert_eq!(
            table.check_or_start(ep, t0, false),
            DialDecision::Start { dial_gen: 0 }
        );
        table.clear_phase(ep, EndpointPhase::Dialing);
        table.on_transport_established(ep);
        assert_eq!(
            table.check_or_start(ep, t0 + Duration::from_millis(1), false),
            DialDecision::Start { dial_gen: 0 }
        );
        assert_eq!(table.total_dials(ep), 2);
    }
}
