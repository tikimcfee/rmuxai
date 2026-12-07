//! Single entry point for wake, network-change, and local `probe` requests inside `agent-busd`.
//!
//! A probe does three things, with no deadline of its own:
//! 1. Closes any live peer TLS link whose local address disappeared or whose kernel route is
//!    unreachable / (for outbound links) now picks a different local source IP. This check runs
//!    only inside a probe, never on its own.
//! 2. Wakes `zenoh-link-tls`'s wakeable connect-retry backoff (and cancels any in-flight hung dial)
//!    so Zenoh redials immediately instead of waiting up to 2 s.
//! 3. Forces a router-level control transmit (`declare_subscriber` + immediate `undeclare` on
//!    `rmux/<host>/agent/_probe/status`) over every surviving peer router link so any half-open
//!    socket the peer already closed fails with TCP RST in one round trip. A silently blackholed
//!    path stays the job of Zenoh's built-in 10 s transport lease.

use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::str::FromStr;

use agent_bus::{
    PROBE_REASON_MANUAL, PROBE_REASON_NETWORK, PROBE_REASON_WAKE, ProbeRequest, ProbeResponse,
};
use zenoh_link_tls::ActiveTlsLink;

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

/// Runs one probe against `session` and the process's live TLS links.
pub async fn run_probe(session: &zenoh::Session, host: &str, event: &ProbeEvent) -> ProbeResponse {
    let local_ips = local_interface_ips();
    let closed = zenoh_link_tls::abort_links_matching(|link| {
        if let Some(why) = link_is_dead(link, local_ips.as_ref(), &event.gone_addrs) {
            tracing::info!(
                reason = event.reason.as_str(),
                why,
                src = %link.src_addr,
                dst = %link.dst_addr,
                outbound = link.is_outbound,
                "closing stale peer TLS link on probe"
            );
            true
        } else {
            false
        }
    });

    // Wake connect-retry backoff (and cancel any hung in-flight dial). Done after
    // aborting dead links and before forcing transmit so any link that drops right
    // after this probe (either from our abort or from an incoming TCP RST) also
    // sees the new redial generation and redials at 0 ms.
    let redial_woken = zenoh_link_tls::wake_redial();

    let linked = session.info().routers_zid().await.count();
    let has_tls_links = !zenoh_link_tls::active_links().is_empty();
    let mut transmitted = false;
    if linked > 0 || has_tls_links {
        // Stable Zenoh API: `router_subs` is keyed per exact Resource, so declaring
        // and immediately undeclaring this probe subscriber propagates DeclareSubscriber
        // + UndeclareSubscriber across every connected peer router link (allowed by
        // hub and leaf `events_all()` ACLs, emitting zero application events, and
        // cleaning up the resource on undeclare).
        let probe_key = format!("rmux/{host}/agent/_probe/status");
        match session.declare_subscriber(&probe_key).await {
            Ok(sub) => {
                let _ = sub.undeclare().await;
                transmitted = true;
            }
            Err(e) => {
                tracing::debug!(error = %e, "probe transmit skipped");
            }
        }
    }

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

/// Checks whether a live peer TLS link's local address or route is no longer valid.
/// Called ONLY from [`run_probe`], never on a background loop.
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
    match preferred_route_src(link.dst_addr) {
        Ok(preferred) => {
            if link.is_outbound && preferred != src_ip {
                Some("route_changed")
            } else {
                None
            }
        }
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

/// Zero-packet kernel route lookup: asks which local IP the OS would choose for
/// a new socket to `dst`.
fn preferred_route_src(dst: SocketAddr) -> std::io::Result<IpAddr> {
    let bind_addr = match dst {
        SocketAddr::V4(_) => SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
        SocketAddr::V6(_) => SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0),
    };
    let sock = UdpSocket::bind(bind_addr)?;
    sock.connect(dst)?;
    Ok(sock.local_addr()?.ip())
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
        let src = preferred_route_src(dst).expect("loopback route lookup");
        assert_eq!(src, IpAddr::V4(Ipv4Addr::LOCALHOST));
    }

    #[test]
    fn link_is_dead_checks_gone_missing_and_outbound_route() {
        let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let fake = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1));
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
            src_addr: SocketAddr::new(fake, 40000),
            dst_addr: SocketAddr::new(lo, 7422),
            is_outbound: true,
        };
        assert_eq!(
            link_is_dead(missing_ip, Some(&local), &[]),
            Some("address_missing")
        );

        // If `fake` is still on an interface, an outbound link to loopback whose src is
        // `fake` sees the kernel prefer `127.0.0.1` -> route_changed; an inbound link does not.
        local.insert(fake);
        assert_eq!(
            link_is_dead(missing_ip, Some(&local), &[]),
            Some("route_changed")
        );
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

        // Parked in a 2000 ms backoff: advance 50 ms, then wake_redial().
        // Attempt 6 fires immediately with zero further time advance.
        tokio::time::advance(Duration::from_millis(50)).await;
        tokio::task::yield_now().await;
        assert!(dial_rx.try_recv().is_err());
        ctrl.wake_redial();
        assert_eq!(dial_rx.recv().await, Some(6));

        // Shutdown cancels the waiting loop immediately.
        shutdown.cancel();
        handle.await.expect("dial loop exited cleanly");
    }
}
