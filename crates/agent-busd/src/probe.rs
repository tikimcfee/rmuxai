//! Single entry point for wake, network-change, and local `probe` requests inside `agent-busd`.
//!
//! A probe does three things, with no deadline of its own:
//! 1. Closes any live peer TLS link whose local address disappeared or whose kernel route to
//!    its peer is unreachable. Healthy links whose local address still exists stay open (even
//!    if the kernel would pick a newer preferred address for new sockets, e.g. after IPv6
//!    temporary-address rotation).
//! 2. Wakes `zenoh-link-tls`'s wakeable connect-retry backoff ONLY for peers that are down
//!    mid-backoff or whose link was closed in step 1, leaving healthy peers and in-flight
//!    dials untouched.
//! 3. Forces a router-level control transmit (`declare_subscriber` + immediate `undeclare` on
//!    `rmux/<host>/agent/_probe/status`) over every surviving peer router link so any half-open
//!    socket the peer already closed fails with TCP RST in one round trip. A silently blackholed
//!    path stays the job of Zenoh's built-in 10 s transport lease.

use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::str::FromStr;
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use agent_bus::dp::DpEndpoint;
use agent_bus::{
    PROBE_REASON_MANUAL, PROBE_REASON_NETWORK, PROBE_REASON_WAKE, ProbeRequest, ProbeResponse,
};
use zenoh_link_tls::ActiveTlsLink;

/// Process-local sequence number and start timestamp of the most recent probe,
/// guarded by one mutex for `wake-timeline:` elapsed-ms annotations in `bus.log`.
static LAST_PROBE: OnceLock<Mutex<(u64, Option<Instant>)>> = OnceLock::new();

fn last_probe_slot() -> &'static Mutex<(u64, Option<Instant>)> {
    LAST_PROBE.get_or_init(|| Mutex::new((0, None)))
}

fn note_probe_start() -> (u64, Instant) {
    let now = Instant::now();
    let mut guard = last_probe_slot().lock().unwrap_or_else(|e| e.into_inner());
    guard.0 += 1;
    guard.1 = Some(now);
    (guard.0, now)
}

/// Returns `(last_probe_seq, elapsed_ms_since_last_probe)` for `wake-timeline:`
/// log correlation (`(0, None)` before the first probe).
pub(crate) fn since_last_probe() -> (u64, Option<u64>) {
    let guard = last_probe_slot().lock().unwrap_or_else(|e| e.into_inner());
    (guard.0, guard.1.map(|at| at.elapsed().as_millis() as u64))
}

pub(crate) fn format_ip_list(addrs: &[IpAddr]) -> String {
    if addrs.is_empty() {
        return String::new();
    }
    addrs
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn format_active_links(links: &[ActiveTlsLink]) -> String {
    if links.is_empty() {
        return String::new();
    }
    links
        .iter()
        .map(|l| {
            let dir = if l.is_outbound { "out" } else { "in" };
            format!("{dir}:{}->{}", l.src_addr, l.dst_addr)
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// Maximum local `probe` request payload accepted by `agent-busd`.
const MAX_PROBE_PAYLOAD: usize = 64 * 1024;
/// Maximum `gone_addrs` entries accepted in one `probe` request.
const MAX_GONE_ADDRS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeReason {
    Wake,
    Network,
    Manual,
}

impl ProbeReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Wake => PROBE_REASON_WAKE,
            Self::Network => PROBE_REASON_NETWORK,
            Self::Manual => PROBE_REASON_MANUAL,
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim() {
            "" | PROBE_REASON_MANUAL => Ok(Self::Manual),
            PROBE_REASON_WAKE => Ok(Self::Wake),
            PROBE_REASON_NETWORK => Ok(Self::Network),
            other => Err(format!(
                "unknown probe reason {other:?} (expected wake, network, or manual)"
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeEvent {
    pub reason: ProbeReason,
    pub gone_addrs: Vec<IpAddr>,
}

impl ProbeEvent {
    pub fn new(reason: ProbeReason) -> Self {
        Self {
            reason,
            gone_addrs: Vec::new(),
        }
    }

    #[cfg(target_os = "linux")]
    pub fn network_with_gone(gone_addrs: Vec<IpAddr>) -> Self {
        Self {
            reason: ProbeReason::Network,
            gone_addrs,
        }
    }
}

/// Parses a local `rmux/<host>/local/probe` JSON request payload (empty means manual probe).
pub fn parse_probe_request(payload: &[u8]) -> Result<ProbeEvent, String> {
    if payload.is_empty() {
        return Ok(ProbeEvent::new(ProbeReason::Manual));
    }
    if payload.len() > MAX_PROBE_PAYLOAD {
        return Err(format!(
            "probe payload too large ({} bytes, max {MAX_PROBE_PAYLOAD})",
            payload.len()
        ));
    }
    let req: ProbeRequest =
        serde_json::from_slice(payload).map_err(|e| format!("decoding probe request: {e}"))?;
    let reason = ProbeReason::parse(&req.reason)?;
    if req.gone_addrs.len() > MAX_GONE_ADDRS {
        return Err(format!(
            "too many gone_addrs ({}, max {MAX_GONE_ADDRS})",
            req.gone_addrs.len()
        ));
    }
    let mut gone_addrs = Vec::with_capacity(req.gone_addrs.len());
    for raw in &req.gone_addrs {
        let ip = IpAddr::from_str(raw.trim())
            .map_err(|e| format!("invalid IP address {raw:?} in gone_addrs: {e}"))?;
        gone_addrs.push(ip);
    }
    Ok(ProbeEvent { reason, gone_addrs })
}

/// Runs one probe against `session`, the process's live TLS links, and the
/// optional Fleet Data Plane QUIC endpoint (`B3`, `M7`).
pub async fn run_probe(
    session: &zenoh::Session,
    host: &str,
    event: &ProbeEvent,
    dp: Option<&DpEndpoint>,
) -> ProbeResponse {
    if let Some(dp_ep) = dp {
        dp_ep.on_probe_event(event.reason.as_str());
        // `on_probe_event("network")` already calls `rebind_on_network_change()`
        // on leaves; on `Wake` also rebind leaves so a post-sleep interface
        // shift starts cleanly on a fresh UDP socket (strict no-op on hub, M7).
        if event.reason == ProbeReason::Wake
            && let Err(err) = dp_ep.rebind_on_network_change()
        {
            tracing::warn!(error = %err, "data plane leaf UDP rebind on wake failed");
        }
    }
    let (probe_seq, started) = note_probe_start();
    let active_before = zenoh_link_tls::active_links().len();
    tracing::info!(
        probe_seq,
        since_probe_ms = 0u64,
        reason = event.reason.as_str(),
        gone_addrs = %format_ip_list(&event.gone_addrs),
        active_tls_links = active_before,
        "wake-timeline: probe_fired"
    );

    let local_ips = local_interface_ips();
    // `abort_links_matching` snapshots the link table before calling our
    // predicate, so UDP route checks never run while holding the global mutex.
    let aborted = zenoh_link_tls::abort_links_matching(|link| {
        if let Some(why) = link_is_dead(link, local_ips.as_ref(), &event.gone_addrs) {
            tracing::info!(
                probe_seq,
                since_probe_ms = started.elapsed().as_millis() as u64,
                reason = event.reason.as_str(),
                why,
                src = %link.src_addr,
                dst = %link.dst_addr,
                outbound = link.is_outbound,
                "wake-timeline: probe_link_closed"
            );
            true
        } else {
            false
        }
    });
    let closed = aborted.closed;
    let kept_links = zenoh_link_tls::active_links();
    tracing::info!(
        probe_seq,
        since_probe_ms = started.elapsed().as_millis() as u64,
        closed,
        kept = kept_links.len(),
        kept_links = %format_active_links(&kept_links),
        "wake-timeline: probe_links_checked"
    );

    // Bump redial generation ONLY for peers that are down mid-backoff or whose
    // link was closed above — never for healthy links or in-flight dials.
    let woken = zenoh_link_tls::wake_endpoints(&aborted.closed_endpoints);
    let redial_woken = woken > 0;
    tracing::info!(
        probe_seq,
        since_probe_ms = started.elapsed().as_millis() as u64,
        woken,
        closed_endpoints = %aborted.closed_endpoints.join(","),
        "wake-timeline: backoff_woken"
    );

    let linked = session.info().routers_zid().await.count();
    let has_tls_links = !zenoh_link_tls::active_links().is_empty();
    let mut transmitted = false;
    let tx_start = Instant::now();
    let mut tx_outcome = "skipped";
    let mut tx_error = String::new();
    if linked > 0 || has_tls_links {
        // Stable Zenoh API: `router_subs` is keyed per exact Resource, so declaring
        // and immediately undeclaring this probe subscriber propagates DeclareSubscriber
        // + UndeclareSubscriber across every connected peer router link (allowed by
        // hub and leaf `events_all()` ACLs, emitting zero application events, and
        // cleaning up the resource on undeclare).
        let probe_key = format!("rmux/{host}/agent/_probe/status");
        match session.declare_subscriber(&probe_key).await {
            Ok(sub) => {
                if let Err(e) = sub.undeclare().await {
                    tx_outcome = "undeclare_err";
                    tx_error = e.to_string();
                } else {
                    tx_outcome = "ok";
                }
                transmitted = true;
            }
            Err(e) => {
                tx_outcome = "declare_err";
                tx_error = e.to_string();
                tracing::debug!(error = %e, "probe transmit skipped");
            }
        }
    }
    tracing::info!(
        probe_seq,
        since_probe_ms = started.elapsed().as_millis() as u64,
        outcome = tx_outcome,
        tx_ms = tx_start.elapsed().as_millis() as u64,
        linked,
        has_tls_links,
        error = %tx_error,
        "wake-timeline: probe_tx"
    );

    tracing::info!(
        reason = event.reason.as_str(),
        closed,
        transmitted,
        redial_woken,
        linked,
        "bus probe completed"
    );

    ProbeResponse {
        closed,
        transmitted,
        redial_woken,
        linked,
    }
}

/// Checks whether a live peer TLS link's local address is gone or its peer
/// has no kernel route. Called ONLY from [`run_probe`], never on a background loop.
fn link_is_dead(
    link: ActiveTlsLink,
    local_ips: Option<&HashSet<IpAddr>>,
    gone_addrs: &[IpAddr],
) -> Option<&'static str> {
    let src_ip = link.src_addr.ip();
    if gone_addrs.contains(&src_ip) {
        return Some("address_gone");
    }
    if let Some(ips) = local_ips
        && !ips.contains(&src_ip)
    {
        return Some("address_missing");
    }
    match route_reachable(link.dst_addr) {
        Ok(()) => None,
        Err(e) if is_route_gone_error(&e) => Some("route_unreachable"),
        Err(_) => None,
    }
}

fn is_route_gone_error(err: &std::io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(libc::ENETUNREACH | libc::EHOSTUNREACH | libc::ENETDOWN | libc::EADDRNOTAVAIL)
    )
}

/// Zero-packet kernel route lookup: checks whether the OS has a route to `dst`.
fn route_reachable(dst: SocketAddr) -> std::io::Result<()> {
    let bind_addr = match dst {
        SocketAddr::V4(_) => SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
        SocketAddr::V6(_) => SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0),
    };
    let sock = UdpSocket::bind(bind_addr)?;
    sock.connect(dst)
}

/// Enumerates all IPv4 and IPv6 addresses currently assigned to interfaces on this host.
/// Returns `None` if `getifaddrs` fails so callers do not spuriously close healthy links.
#[cfg(unix)]
fn local_interface_ips() -> Option<HashSet<IpAddr>> {
    let mut addrs: *mut libc::ifaddrs = std::ptr::null_mut();
    // SAFETY: `getifaddrs` writes a newly allocated linked list into `addrs` on success.
    if unsafe { libc::getifaddrs(&mut addrs) } != 0 {
        return None;
    }
    let mut set = HashSet::new();
    let mut cur = addrs;
    while !cur.is_null() {
        // SAFETY: `cur` is a valid node in the list returned by `getifaddrs`.
        let ifa = unsafe { &*cur };
        let sa = ifa.ifa_addr;
        if !sa.is_null() {
            // SAFETY: `sa` points to a valid `sockaddr` whose `sa_family` determines layout.
            let family = unsafe { (*sa).sa_family } as i32;
            if family == libc::AF_INET {
                // SAFETY: `AF_INET` guarantees `sockaddr_in` layout.
                let sin = unsafe { &*(sa as *const libc::sockaddr_in) };
                let ip = Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr));
                set.insert(IpAddr::V4(ip));
            } else if family == libc::AF_INET6 {
                // SAFETY: `AF_INET6` guarantees `sockaddr_in6` layout.
                let sin6 = unsafe { &*(sa as *const libc::sockaddr_in6) };
                let ip = Ipv6Addr::from(sin6.sin6_addr.s6_addr);
                set.insert(IpAddr::V6(ip));
            }
        }
        cur = ifa.ifa_next;
    }
    // SAFETY: `addrs` was allocated by `getifaddrs` and is freed once here.
    unsafe { libc::freeifaddrs(addrs) };
    Some(set)
}

#[cfg(not(unix))]
fn local_interface_ips() -> Option<HashSet<IpAddr>> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_probe_request_accepts_empty_and_valid_and_rejects_bad() {
        assert_eq!(
            parse_probe_request(b"").unwrap(),
            ProbeEvent::new(ProbeReason::Manual)
        );
        assert_eq!(
            parse_probe_request(br#"{"reason":"wake"}"#).unwrap(),
            ProbeEvent::new(ProbeReason::Wake)
        );
        assert_eq!(
            parse_probe_request(br#"{"reason":"network","gone_addrs":["127.0.0.1","::1"]}"#)
                .unwrap(),
            ProbeEvent {
                reason: ProbeReason::Network,
                gone_addrs: vec![
                    IpAddr::V4(Ipv4Addr::LOCALHOST),
                    IpAddr::V6(Ipv6Addr::LOCALHOST),
                ],
            }
        );
        assert!(parse_probe_request(br#"{"reason":"bogus"}"#).is_err());
        assert!(parse_probe_request(br#"{"gone_addrs":["not-an-ip"]}"#).is_err());
        assert!(parse_probe_request(&vec![b' '; MAX_PROBE_PAYLOAD + 1]).is_err());
    }

    #[test]
    fn local_interface_ips_includes_loopback_and_route_check_works() {
        let ips = local_interface_ips().expect("getifaddrs should succeed");
        assert!(ips.contains(&IpAddr::V4(Ipv4Addr::LOCALHOST)));

        let dst = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7422);
        route_reachable(dst).expect("loopback route lookup");
    }

    #[test]
    fn link_is_dead_checks_gone_missing_and_route_only() {
        let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let alt = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1));
        let mut local = HashSet::new();
        local.insert(lo);

        let healthy = ActiveTlsLink {
            src_addr: SocketAddr::new(lo, 40000),
            dst_addr: SocketAddr::new(lo, 7422),
            is_outbound: true,
        };
        assert_eq!(link_is_dead(healthy, Some(&local), &[]), None);
        assert_eq!(
            link_is_dead(healthy, Some(&local), &[lo]),
            Some("address_gone")
        );

        let missing_ip = ActiveTlsLink {
            src_addr: SocketAddr::new(alt, 40000),
            dst_addr: SocketAddr::new(lo, 7422),
            is_outbound: true,
        };
        assert_eq!(
            link_is_dead(missing_ip, Some(&local), &[]),
            Some("address_missing")
        );

        // If `alt` is still assigned to an interface (for example, a deprecated
        // IPv6 temporary address after rotation), an outbound link bound to it
        // must STAY open even though the kernel prefers `127.0.0.1` for new
        // sockets to `lo`.
        local.insert(alt);
        assert_eq!(link_is_dead(missing_ip, Some(&local), &[]), None);
        let inbound_same = ActiveTlsLink {
            is_outbound: false,
            ..missing_ip
        };
        assert_eq!(link_is_dead(inbound_same, Some(&local), &[]), None);
    }

    #[tokio::test(start_paused = true)]
    async fn refusing_peer_loop_bounds_attempts_and_wakes_immediately() {
        use std::sync::Arc;
        use std::time::Duration;
        use tokio_util::sync::CancellationToken;
        use zenoh_link_tls::DialController;

        let shutdown = CancellationToken::new();
        let ctrl = Arc::new(DialController::new(shutdown.clone()));
        let ep = "127.0.0.1:19999";
        let empty = HashSet::new();

        // Simulate Zenoh's 1 ms retry loop calling new_link against a refusing peer.
        let (dial_tx, mut dial_rx) = tokio::sync::mpsc::unbounded_channel::<u64>();
        let loop_ctrl = Arc::clone(&ctrl);
        let handle = tokio::spawn(async move {
            let mut count = 0u64;
            loop {
                let Ok(attempt) = loop_ctrl.before_dial(ep).await else {
                    break;
                };
                let _ = DialController::run_dial(attempt, async {
                    count += 1;
                    let _ = dial_tx.send(count);
                    Err::<(), _>(anyhow::anyhow!("connection refused").into())
                })
                .await;
                // Zenoh's 1 ms retry period: must never turn into a busy loop.
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });

        // Attempt 1 fires immediately at t = 0.
        assert_eq!(dial_rx.recv().await, Some(1));
        assert_eq!(ctrl.total_dials(Some(ep)), 1);

        // 249 ms later -> still only 1 attempt; at 250 ms -> attempt 2.
        tokio::time::advance(Duration::from_millis(249)).await;
        tokio::task::yield_now().await;
        assert!(dial_rx.try_recv().is_err());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(dial_rx.recv().await, Some(2));

        // +500 ms -> attempt 3.
        tokio::time::advance(Duration::from_millis(499)).await;
        tokio::task::yield_now().await;
        assert!(dial_rx.try_recv().is_err());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(dial_rx.recv().await, Some(3));

        // +1000 ms -> attempt 4.
        tokio::time::advance(Duration::from_millis(999)).await;
        tokio::task::yield_now().await;
        assert!(dial_rx.try_recv().is_err());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(dial_rx.recv().await, Some(4));

        // +2000 ms -> attempt 5 (capped at BACKOFF_MAX).
        tokio::time::advance(Duration::from_millis(1999)).await;
        tokio::task::yield_now().await;
        assert!(dial_rx.try_recv().is_err());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(dial_rx.recv().await, Some(5));

        // Parked in a 2000 ms backoff: advance 50 ms, then wake_endpoints(&[]).
        // Attempt 6 fires immediately with zero further time advance.
        tokio::time::advance(Duration::from_millis(50)).await;
        tokio::task::yield_now().await;
        assert!(dial_rx.try_recv().is_err());
        assert_eq!(ctrl.wake_endpoints(&[], &empty), 1);
        assert_eq!(dial_rx.recv().await, Some(6));

        // Shutdown cancels the waiting loop immediately.
        shutdown.cancel();
        handle.await.expect("dial loop exited cleanly");
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_rejecting_hub_follows_full_backoff_schedule() {
        use std::sync::Arc;
        use std::time::Duration;
        use tokio_util::sync::CancellationToken;
        use zenoh_link_tls::DialController;

        // Repro for review item (1): a hub that rejects the leaf's cert 300 ms
        // AFTER TLS 1.3 finishes (never completing Zenoh's transport handshake).
        // Because backoff resets only on transport establishment (never on link
        // age), attempts must grow 250 -> 500 -> 1000 -> 2000 ms after each
        // rejection instead of staying pinned around 300 ms forever.
        let shutdown = CancellationToken::new();
        let ctrl = Arc::new(DialController::new(shutdown.clone()));
        let ep = "127.0.0.1:19998";
        let reject_delay = Duration::from_millis(300);

        let (dial_tx, mut dial_rx) = tokio::sync::mpsc::unbounded_channel::<u64>();
        let loop_ctrl = Arc::clone(&ctrl);
        let handle = tokio::spawn(async move {
            let mut count = 0u64;
            loop {
                let Ok(attempt) = loop_ctrl.before_dial(ep).await else {
                    break;
                };
                let dial_gen = attempt.dial_gen();
                let res = DialController::run_dial(attempt, async {
                    count += 1;
                    let _ = dial_tx.send(count);
                    Ok::<(), zenoh::Error>(())
                })
                .await;
                if res.is_ok() {
                    // Simulate TLS 1.3 finishing, then hub rejecting after 300 ms
                    // without Zenoh ever completing transport establishment.
                    tokio::time::sleep(reject_delay).await;
                    loop_ctrl.on_unestablished_link_dropped(ep, dial_gen);
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });

        // Attempt 1 fires at t = 0, rejected at t = 300 ms -> backoff 250 ms -> attempt 2 at t = 550 ms.
        assert_eq!(dial_rx.recv().await, Some(1));
        tokio::time::advance(reject_delay + Duration::from_millis(249)).await;
        tokio::task::yield_now().await;
        assert!(dial_rx.try_recv().is_err());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(dial_rx.recv().await, Some(2));

        // Attempt 2 rejected +300 ms -> backoff 500 ms -> attempt 3 at +800 ms.
        tokio::time::advance(reject_delay + Duration::from_millis(499)).await;
        tokio::task::yield_now().await;
        assert!(dial_rx.try_recv().is_err());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(dial_rx.recv().await, Some(3));

        // Attempt 3 rejected +300 ms -> backoff 1000 ms -> attempt 4 at +1300 ms.
        tokio::time::advance(reject_delay + Duration::from_millis(999)).await;
        tokio::task::yield_now().await;
        assert!(dial_rx.try_recv().is_err());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(dial_rx.recv().await, Some(4));

        // Attempt 4 rejected +300 ms -> backoff 2000 ms -> attempt 5 at +2300 ms.
        tokio::time::advance(reject_delay + Duration::from_millis(1999)).await;
        tokio::task::yield_now().await;
        assert!(dial_rx.try_recv().is_err());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(dial_rx.recv().await, Some(5));

        // Advance past the 300 ms rejection so the loop parks in before_dial, then stop.
        tokio::time::advance(reject_delay + Duration::from_millis(5)).await;
        tokio::task::yield_now().await;
        shutdown.cancel();
        handle.await.expect("rejecting-hub loop exited cleanly");

        // Contrast: when transport establishment IS reported (Zenoh LinkEvent::Put),
        // backoff resets immediately regardless of how short-lived the link was.
        let shutdown2 = CancellationToken::new();
        let ctrl2 = Arc::new(DialController::new(shutdown2));
        let a1 = ctrl2.before_dial(ep).await.unwrap();
        let _ = DialController::run_dial(a1, async { Ok::<(), zenoh::Error>(()) }).await;
        ctrl2.on_transport_established(ep);
        // Immediate redial succeeds with zero virtual time advance.
        let a2 = ctrl2.before_dial(ep).await.unwrap();
        drop(a2);
        assert_eq!(ctrl2.total_dials(Some(ep)), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn netlink_churn_does_not_cancel_inflight_dial_or_reset_healthy_peer() {
        use std::sync::Arc;
        use tokio_util::sync::CancellationToken;
        use zenoh_link_tls::DialController;

        let shutdown = CancellationToken::new();
        let ctrl = Arc::new(DialController::new(shutdown.clone()));
        let ep_dialing = "127.0.0.1:20001";
        let ep_backoff = "127.0.0.1:20002";
        let ep_healthy = "127.0.0.1:20003";

        // Put ep_backoff into BackingOff after one failed attempt.
        let b1 = ctrl.before_dial(ep_backoff).await.unwrap();
        let _ = DialController::run_dial(b1, async {
            Err::<(), _>(anyhow::anyhow!("refused").into())
        })
        .await;
        let ctrl_b = Arc::clone(&ctrl);
        let backoff_task = tokio::spawn(async move { ctrl_b.before_dial(ep_backoff).await });
        tokio::task::yield_now().await;

        // Put ep_healthy into established idle state.
        let h1 = ctrl.before_dial(ep_healthy).await.unwrap();
        let _ = DialController::run_dial(h1, async { Ok::<(), zenoh::Error>(()) }).await;
        ctrl.on_transport_established(ep_healthy);

        // Start an in-flight dial on ep_dialing that takes 100 ms to connect.
        let d1 = ctrl.before_dial(ep_dialing).await.unwrap();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let dial_task = tokio::spawn(async move {
            DialController::run_dial(d1, async move {
                let _ = done_rx.await;
                Ok::<(), zenoh::Error>(())
            })
            .await
        });
        tokio::task::yield_now().await;

        // Simulate netlink churn (RTM_NEWADDR / RTM_NEWROUTE) with no closed links.
        let mut active = HashSet::new();
        active.insert(ep_healthy.to_string());
        let woken = ctrl.wake_endpoints(&[], &active);
        // Only ep_backoff should wake; ep_dialing (in-flight) and ep_healthy stay untouched.
        assert_eq!(woken, 1);

        let b2 = backoff_task
            .await
            .unwrap()
            .expect("mid-backoff peer woken immediately");
        drop(b2);
        assert_eq!(ctrl.total_dials(Some(ep_backoff)), 2);
        ctrl.on_transport_established(ep_backoff);
        active.insert(ep_backoff.to_string());

        // In-flight dial on ep_dialing must NOT have been cancelled by netlink churn.
        tokio::task::yield_now().await;
        assert!(!dial_task.is_finished());
        let _ = done_tx.send(());
        dial_task
            .await
            .unwrap()
            .expect("in-flight dial completed without cancellation");
        ctrl.on_transport_established(ep_dialing);
        active.insert(ep_dialing.to_string());

        // Second netlink churn when every peer is established wakes nobody.
        assert_eq!(ctrl.wake_endpoints(&[], &active), 0);

        // Closing ep_healthy's link DOES wake ep_healthy specifically.
        active.remove(ep_healthy);
        assert_eq!(ctrl.wake_endpoints(&[ep_healthy.to_string()], &active), 1);

        shutdown.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_never_busy_loops_if_reentered_before_runtime_cancels() {
        use std::sync::Arc;
        use std::time::Duration;
        use tokio_util::sync::CancellationToken;
        use zenoh_link_tls::DialController;

        let shutdown = CancellationToken::new();
        let ctrl = Arc::new(DialController::new(shutdown.clone()));
        let ep = "127.0.0.1:20004";

        shutdown.cancel();

        // Simulate Zenoh's 1 ms retry loop calling before_dial repeatedly after
        // dial_shutdown.cancel() before Zenoh's own cancellation token fires.
        let (err_tx, mut err_rx) = tokio::sync::mpsc::unbounded_channel::<u64>();
        let loop_ctrl = Arc::clone(&ctrl);
        let handle = tokio::spawn(async move {
            let mut errs = 0u64;
            loop {
                match loop_ctrl.before_dial(ep).await {
                    Ok(_) => panic!("must never start a dial after shutdown"),
                    Err(_) => {
                        errs += 1;
                        if err_tx.send(errs).is_err() {
                            break;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });

        // First call returns Err immediately so a cancelled runtime exits in one hop.
        assert_eq!(err_rx.recv().await, Some(1));
        assert_eq!(ctrl.total_dials(Some(ep)), 0);

        // Re-entering 1 ms later must NOT spin at 1 kHz: it waits 250 ms.
        tokio::time::advance(Duration::from_millis(249)).await;
        tokio::task::yield_now().await;
        assert!(err_rx.try_recv().is_err());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(err_rx.recv().await, Some(2));
        assert_eq!(ctrl.total_dials(Some(ep)), 0);

        // Next re-entry waits 500 ms.
        tokio::time::advance(Duration::from_millis(499)).await;
        tokio::task::yield_now().await;
        assert!(err_rx.try_recv().is_err());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(err_rx.recv().await, Some(3));
        assert_eq!(ctrl.total_dials(Some(ep)), 0);

        handle.abort();
    }
}
