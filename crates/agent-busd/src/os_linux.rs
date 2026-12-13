//! Linux OS wake (`systemd-logind` `PrepareForSleep(false)` over system D-Bus)
//! and network-change (`AF_NETLINK` `NETLINK_ROUTE`) listeners for `agent-busd`.
//!
//! Both listeners degrade gracefully: on hosts without logind or with restricted
//! netlink (for example, a phone user session), a listener that cannot start logs
//! once at `warn` in `bus.log` and `agent-busd` runs on without it.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::num::NonZeroUsize;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::thread::JoinHandle;

use futures_util::StreamExt;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::probe::{ProbeEvent, ProbeReason};

/// Size of the stack/heap receive buffer for a single `NETLINK_ROUTE` datagram.
const NETLINK_BUF_SIZE: usize = 16 * 1024;

/// Active OS event listeners; call [`OsListeners::stop`] on shutdown to end
/// every blocking thread and async task via its shutdown event.
pub struct OsListeners {
    shutdown: CancellationToken,
    netlink_stop_wr: Option<OwnedFd>,
    netlink_thread: Option<JoinHandle<()>>,
    dbus_task: Option<tokio::task::JoinHandle<()>>,
}

impl OsListeners {
    pub fn start(probe_tx: mpsc::Sender<ProbeEvent>) -> Self {
        let shutdown = CancellationToken::new();
        let (netlink_stop_wr, netlink_thread) = start_netlink_listener(probe_tx.clone());
        let dbus_task = Some(tokio::spawn(run_logind_listener(
            probe_tx,
            shutdown.clone(),
        )));
        Self {
            shutdown,
            netlink_stop_wr,
            netlink_thread,
            dbus_task,
        }
    }

    pub async fn stop(mut self) {
        self.shutdown.cancel();
        // Closing the write end of the stop pipe wakes `poll` with POLLHUP immediately.
        self.netlink_stop_wr.take();
        if let Some(handle) = self.netlink_thread.take() {
            let _ = tokio::task::spawn_blocking(move || {
                let _ = handle.join();
            })
            .await;
        }
        if let Some(task) = self.dbus_task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for OsListeners {
    fn drop(&mut self) {
        self.shutdown.cancel();
        self.netlink_stop_wr.take();
        if let Some(task) = self.dbus_task.take() {
            task.abort();
        }
        if let Some(handle) = self.netlink_thread.take() {
            let _ = handle.join();
        }
    }
}

async fn run_logind_listener(probe_tx: mpsc::Sender<ProbeEvent>, shutdown: CancellationToken) {
    let conn = tokio::select! {
        biased;
        _ = shutdown.cancelled() => return,
        res = zbus::Connection::system() => match res {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "logind sleep/wake listener unavailable; continuing without it"
                );
                return;
            }
        }
    };

    let rule = match zbus::MatchRule::builder()
        .msg_type(zbus::message::Type::Signal)
        .sender("org.freedesktop.login1")
        .interface("org.freedesktop.login1.Manager")
        .member("PrepareForSleep")
        .path("/org/freedesktop/login1")
        .build()
    {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!(
                error = %e,
                "logind match rule invalid; continuing without sleep/wake listener"
            );
            return;
        }
    };

    let mut stream = tokio::select! {
        biased;
        _ = shutdown.cancelled() => return,
        res = zbus::MessageStream::for_match_rule(rule, &conn, NonZeroUsize::new(16)) => match res {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "logind PrepareForSleep subscription failed; continuing without it"
                );
                return;
            }
        }
    };

    tracing::info!("listening for logind PrepareForSleep wake events");

    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            item = stream.next() => match item {
                Some(Ok(msg)) => {
                    match msg.body().deserialize::<bool>() {
                        Ok(false) => {
                            let (probe_seq, since_probe_ms) = crate::probe::since_last_probe();
                            let _ = probe_tx.try_send(ProbeEvent::new(ProbeReason::Wake));
                            tracing::info!(
                                msg = "powered_on",
                                probe_seq,
                                since_probe_ms,
                                "wake-timeline: os_wake"
                            );
                        }
                        Ok(true) => {
                            let (probe_seq, since_probe_ms) = crate::probe::since_last_probe();
                            tracing::info!(
                                msg = "will_sleep",
                                probe_seq,
                                since_probe_ms,
                                "wake-timeline: os_wake"
                            );
                        }
                        Err(e) => {
                            tracing::debug!(error = %e, "ignoring malformed PrepareForSleep signal");
                        }
                    }
                }
                Some(Err(e)) => {
                    tracing::warn!(
                        error = %e,
                        "logind D-Bus stream failed; continuing without sleep/wake listener"
                    );
                    break;
                }
                None => {
                    tracing::warn!("logind D-Bus stream closed; continuing without sleep/wake listener");
                    break;
                }
            }
        }
    }
}

fn start_netlink_listener(
    probe_tx: mpsc::Sender<ProbeEvent>,
) -> (Option<OwnedFd>, Option<JoinHandle<()>>) {
    let nl_fd = match open_netlink_route_socket() {
        Ok(fd) => fd,
        Err(e) => {
            tracing::warn!(
                error = %e,
                "netlink route listener unavailable; continuing without it"
            );
            return (None, None);
        }
    };

    let (stop_rd, stop_wr) = match make_stop_pipe() {
        Ok(pair) => pair,
        Err(e) => {
            tracing::warn!(
                error = %e,
                "netlink stop pipe failed; continuing without netlink listener"
            );
            return (None, None);
        }
    };

    match std::thread::Builder::new()
        .name("busd-netlink".to_string())
        .spawn(move || run_netlink_loop(nl_fd, stop_rd, probe_tx))
    {
        Ok(handle) => {
            tracing::info!("listening for Linux NETLINK_ROUTE address and route changes");
            (Some(stop_wr), Some(handle))
        }
        Err(e) => {
            tracing::warn!(
                error = %e,
                "spawning netlink listener thread failed; continuing without it"
            );
            (None, None)
        }
    }
}

fn open_netlink_route_socket() -> std::io::Result<OwnedFd> {
    // SAFETY: standard Linux socket creation with close-on-exec and non-blocking flags.
    let raw = unsafe {
        libc::socket(
            libc::AF_NETLINK,
            libc::SOCK_RAW | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
            libc::NETLINK_ROUTE,
        )
    };
    if raw < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `raw` is a freshly created owned socket descriptor.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };

    let groups = (libc::RTMGRP_IPV4_IFADDR
        | libc::RTMGRP_IPV6_IFADDR
        | libc::RTMGRP_IPV4_ROUTE
        | libc::RTMGRP_IPV6_ROUTE) as u32;
    let mut addr: libc::sockaddr_nl = unsafe { std::mem::zeroed() };
    addr.nl_family = libc::AF_NETLINK as libc::sa_family_t;
    addr.nl_pid = 0;
    addr.nl_groups = groups;

    // SAFETY: `addr` is a properly initialized `sockaddr_nl` for `fd`.
    let rc = unsafe {
        libc::bind(
            fd.as_raw_fd(),
            (&addr as *const libc::sockaddr_nl).cast::<libc::sockaddr>(),
            std::mem::size_of::<libc::sockaddr_nl>() as libc::socklen_t,
        )
    };
    if rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(fd)
}

fn make_stop_pipe() -> std::io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as libc::c_int; 2];
    // SAFETY: `pipe2` initializes both descriptors on success.
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: both descriptors are newly created and owned.
    Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
}

fn run_netlink_loop(nl_fd: OwnedFd, stop_rd: OwnedFd, probe_tx: mpsc::Sender<ProbeEvent>) {
    let mut buf = vec![0u8; NETLINK_BUF_SIZE];
    loop {
        let mut pfds = [
            libc::pollfd {
                fd: nl_fd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_rd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: `pfds` is a valid 2-element array of open file descriptors.
        let rc = unsafe { libc::poll(pfds.as_mut_ptr(), pfds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            tracing::warn!(error = %err, "netlink poll failed; stopping netlink listener");
            break;
        }
        if pfds[1].revents != 0 {
            break;
        }
        if pfds[0].revents == 0 {
            continue;
        }

        // Drain all immediately queued netlink datagrams so a burst of route/addr
        // updates produces one coalesced network probe without any timer.
        let mut changed = false;
        let mut gone_addrs = Vec::new();
        let mut fatal = false;
        loop {
            // SAFETY: reading into `buf` from a valid non-blocking netlink socket.
            let n = unsafe {
                libc::recv(
                    nl_fd.as_raw_fd(),
                    buf.as_mut_ptr().cast::<libc::c_void>(),
                    buf.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n > 0 {
                let batch = parse_netlink_batch(&buf[..n as usize]);
                if batch.changed {
                    changed = true;
                }
                for ip in batch.gone_addrs {
                    if !gone_addrs.contains(&ip) {
                        gone_addrs.push(ip);
                    }
                }
            } else if n == 0 {
                fatal = true;
                break;
            } else {
                let err = std::io::Error::last_os_error();
                match err.raw_os_error() {
                    Some(libc::EINTR) => continue,
                    Some(libc::EAGAIN) => break,
                    Some(libc::ENOBUFS) => {
                        // Kernel queue overflowed during a burst: still trigger a probe.
                        changed = true;
                        continue;
                    }
                    _ => {
                        tracing::warn!(error = %err, "netlink recv failed; stopping netlink listener");
                        fatal = true;
                        break;
                    }
                }
            }
        }

        if changed {
            let (probe_seq, since_probe_ms) = crate::probe::since_last_probe();
            let gone_str = crate::probe::format_ip_list(&gone_addrs);
            let _ = probe_tx.try_send(ProbeEvent::network_with_gone(gone_addrs));
            tracing::info!(
                gone_addrs = %gone_str,
                probe_seq,
                since_probe_ms,
                "wake-timeline: os_netlink"
            );
        }
        if fatal {
            break;
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct NetlinkBatch {
    changed: bool,
    gone_addrs: Vec<IpAddr>,
}

const NLMSG_HDR_LEN: usize = 16;
const IFADDR_MSG_LEN: usize = 8;
const RTATTR_HDR_LEN: usize = 4;

fn nlmsg_align(len: usize) -> usize {
    (len + 3) & !3
}

/// Parses one raw `NETLINK_ROUTE` datagram containing one or more `nlmsghdr` records.
fn parse_netlink_batch(data: &[u8]) -> NetlinkBatch {
    let mut out = NetlinkBatch::default();
    let mut offset = 0usize;

    while offset + NLMSG_HDR_LEN <= data.len() {
        let hdr = &data[offset..offset + NLMSG_HDR_LEN];
        let nlmsg_len = u32::from_ne_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
        let nlmsg_type = u16::from_ne_bytes([hdr[4], hdr[5]]);
        if nlmsg_len < NLMSG_HDR_LEN || offset.saturating_add(nlmsg_len) > data.len() {
            break;
        }
        let payload = &data[offset + NLMSG_HDR_LEN..offset + nlmsg_len];
        match nlmsg_type {
            libc::RTM_NEWADDR | libc::RTM_NEWROUTE | libc::RTM_DELROUTE => {
                out.changed = true;
            }
            libc::RTM_DELADDR => {
                out.changed = true;
                if let Some(ip) = parse_ifaddrmsg_ip(payload)
                    && !out.gone_addrs.contains(&ip)
                {
                    out.gone_addrs.push(ip);
                }
            }
            _ => {}
        }
        let step = nlmsg_align(nlmsg_len);
        if step == 0 {
            break;
        }
        offset = offset.saturating_add(step);
    }
    out
}

/// Extracts the local IP from an `RTM_DELADDR` payload (`ifaddrmsg` + `rtattr`s),
/// preferring `IFA_LOCAL` over `IFA_ADDRESS` (so point-to-point/VPN interfaces yield
/// this host's local address rather than the remote peer address).
fn parse_ifaddrmsg_ip(payload: &[u8]) -> Option<IpAddr> {
    if payload.len() < IFADDR_MSG_LEN {
        return None;
    }
    let family = payload[0] as i32;
    let mut offset = IFADDR_MSG_LEN;
    let mut local_ip: Option<IpAddr> = None;
    let mut addr_ip: Option<IpAddr> = None;

    while offset + RTATTR_HDR_LEN <= payload.len() {
        let rta_len = u16::from_ne_bytes([payload[offset], payload[offset + 1]]) as usize;
        let rta_type = u16::from_ne_bytes([payload[offset + 2], payload[offset + 3]]);
        if rta_len < RTATTR_HDR_LEN || offset.saturating_add(rta_len) > payload.len() {
            break;
        }
        let val = &payload[offset + RTATTR_HDR_LEN..offset + rta_len];
        let parsed = match family {
            libc::AF_INET if val.len() == 4 => {
                Some(IpAddr::V4(Ipv4Addr::new(val[0], val[1], val[2], val[3])))
            }
            libc::AF_INET6 if val.len() == 16 => {
                let mut octets = [0u8; 16];
                octets.copy_from_slice(val);
                Some(IpAddr::V6(Ipv6Addr::from(octets)))
            }
            _ => None,
        };
        if let Some(ip) = parsed {
            if rta_type == libc::IFA_LOCAL {
                local_ip = Some(ip);
            } else if rta_type == libc::IFA_ADDRESS {
                addr_ip = Some(ip);
            }
        }
        let step = nlmsg_align(rta_len);
        if step == 0 {
            break;
        }
        offset = offset.saturating_add(step);
    }
    local_ip.or(addr_ip)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push_nlmsg(buf: &mut Vec<u8>, msg_type: u16, payload: &[u8]) {
        let total = NLMSG_HDR_LEN + payload.len();
        buf.extend_from_slice(&(total as u32).to_ne_bytes());
        buf.extend_from_slice(&msg_type.to_ne_bytes());
        buf.extend_from_slice(&0u16.to_ne_bytes()); // flags
        buf.extend_from_slice(&0u32.to_ne_bytes()); // seq
        buf.extend_from_slice(&0u32.to_ne_bytes()); // pid
        buf.extend_from_slice(payload);
        let pad = nlmsg_align(total) - total;
        buf.extend(std::iter::repeat_n(0u8, pad));
    }

    fn push_rta(buf: &mut Vec<u8>, rta_type: u16, val: &[u8]) {
        let len = RTATTR_HDR_LEN + val.len();
        buf.extend_from_slice(&(len as u16).to_ne_bytes());
        buf.extend_from_slice(&rta_type.to_ne_bytes());
        buf.extend_from_slice(val);
        let pad = nlmsg_align(len) - len;
        buf.extend(std::iter::repeat_n(0u8, pad));
    }

    #[test]
    fn parse_netlink_batch_extracts_deladdr_and_route_changes() {
        let mut msg = Vec::new();
        // RTM_DELADDR with both IFA_ADDRESS (peer) and IFA_LOCAL (local IPv4).
        let mut p1 = vec![libc::AF_INET as u8, 24, 0, 0, 1, 0, 0, 0];
        push_rta(&mut p1, libc::IFA_ADDRESS, &[10, 0, 0, 1]);
        push_rta(&mut p1, libc::IFA_LOCAL, &[10, 0, 0, 2]);
        push_nlmsg(&mut msg, libc::RTM_DELADDR, &p1);

        // RTM_DELADDR with IPv6 IFA_ADDRESS only.
        let v6 = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);
        let mut p2 = vec![libc::AF_INET6 as u8, 64, 0, 0, 2, 0, 0, 0];
        push_rta(&mut p2, libc::IFA_ADDRESS, &v6.octets());
        push_nlmsg(&mut msg, libc::RTM_DELADDR, &p2);

        // RTM_NEWROUTE.
        push_nlmsg(&mut msg, libc::RTM_NEWROUTE, &[0u8; 12]);

        let batch = parse_netlink_batch(&msg);
        assert!(batch.changed);
        assert_eq!(
            batch.gone_addrs,
            vec![IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)), IpAddr::V6(v6)]
        );
    }

    #[test]
    fn parse_netlink_batch_ignores_unrelated_and_truncated() {
        let mut msg = Vec::new();
        push_nlmsg(&mut msg, libc::NLMSG_NOOP as u16, &[]);
        assert_eq!(parse_netlink_batch(&msg), NetlinkBatch::default());
        assert_eq!(parse_netlink_batch(&[0u8; 4]), NetlinkBatch::default());
    }
}
