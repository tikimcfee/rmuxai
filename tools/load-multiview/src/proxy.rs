//! Userspace TCP bounce proxy between a leaf host's `agent-busd` and the hub's
//! `agent-busd`, supporting simultaneous RST sever, half-open wake-probe sever,
//! and clean link restoration with zero root/firewall rules.

use std::io::{Read, Write};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

/// Source-IP filter applied to connections accepted by [`BounceProxy`] and the
/// cross-host control listener.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IpAllowList {
    LoopbackOnly,
    /// Allows the given IPv4 `/24` prefix as well as `127.0.0.1` (for local self-connect unblock).
    Subnet24([u8; 3]),
}

impl IpAllowList {
    /// Derives a safe allow-list from a bind address: loopback stays loopback-only;
    /// an IPv4 LAN address restricts incoming peers to its `/24` subnet.
    pub fn for_bind(bind: SocketAddr) -> Self {
        match bind.ip() {
            IpAddr::V4(v4) if !v4.is_loopback() && !v4.is_unspecified() => {
                let o = v4.octets();
                Self::Subnet24([o[0], o[1], o[2]])
            }
            _ => Self::LoopbackOnly,
        }
    }

    pub fn permits(self, peer: IpAddr) -> bool {
        match (self, peer) {
            (Self::LoopbackOnly, ip) => ip.is_loopback(),
            (Self::Subnet24(pfx), IpAddr::V4(v4)) => {
                if v4.is_loopback() {
                    return true;
                }
                let o = v4.octets();
                o[0] == pfx[0] && o[1] == pfx[1] && o[2] == pfx[2]
            }
            (Self::Subnet24(_), IpAddr::V6(v6)) => v6.is_loopback(),
        }
    }
}

type SharedWriter = Arc<Mutex<Option<TcpStream>>>;

#[derive(Default)]
struct ActiveSockets {
    client_writers: Vec<SharedWriter>,
    client_readers: Vec<TcpStream>,
    server_sockets: Vec<TcpStream>,
}

/// Userspace TCP relay forwarding `<bind_addr>` -> `target`.
pub struct BounceProxy {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    offline: Arc<AtomicBool>,
    half_open: Arc<AtomicBool>,
    active: Arc<Mutex<ActiveSockets>>,
    accept_thread: Option<JoinHandle<()>>,
}

impl BounceProxy {
    pub fn start(target: SocketAddr) -> anyhow::Result<Self> {
        let bind: SocketAddr = "127.0.0.1:0".parse()?;
        Self::start_on(bind, target, IpAllowList::LoopbackOnly)
    }

    /// Binds `bind_addr` explicitly (failing cleanly if the port is already in use)
    /// and forwards permitted peers to `target`.
    pub fn start_on(
        bind_addr: SocketAddr,
        target: SocketAddr,
        allow: IpAllowList,
    ) -> anyhow::Result<Self> {
        let listener = TcpListener::bind(bind_addr).map_err(|e| {
            anyhow::anyhow!(
                "BounceProxy failed to bind {bind_addr} (port busy or unavailable): {e}"
            )
        })?;
        let addr = listener.local_addr()?;

        let stop = Arc::new(AtomicBool::new(false));
        let offline = Arc::new(AtomicBool::new(false));
        let half_open = Arc::new(AtomicBool::new(false));
        let active: Arc<Mutex<ActiveSockets>> = Arc::default();

        let stop_cl = Arc::clone(&stop);
        let off_cl = Arc::clone(&offline);
        let ho_cl = Arc::clone(&half_open);
        let active_cl = Arc::clone(&active);

        let accept_thread = std::thread::spawn(move || {
            let mut workers: Vec<JoinHandle<()>> = Vec::new();
            for incoming in listener.incoming() {
                if stop_cl.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(client) = incoming else {
                    if stop_cl.load(Ordering::SeqCst) {
                        break;
                    }
                    continue;
                };
                if !client
                    .peer_addr()
                    .is_ok_and(|peer| allow.permits(peer.ip()))
                {
                    rst_close(client);
                    continue;
                }
                if off_cl.load(Ordering::SeqCst) || ho_cl.load(Ordering::SeqCst) {
                    rst_close(client);
                    continue;
                }
                let Ok(server) = TcpStream::connect(target) else {
                    drop(client);
                    continue;
                };
                let _ = client.set_nodelay(true);
                let _ = server.set_nodelay(true);

                let Ok(mut c_rd) = client.try_clone() else {
                    continue;
                };
                let Ok(c_rd_handle) = client.try_clone() else {
                    continue;
                };
                let Ok(mut s_rd) = server.try_clone() else {
                    continue;
                };
                let Ok(s_handle) = server.try_clone() else {
                    continue;
                };
                let c_wr = Arc::new(Mutex::new(Some(client)));
                let mut s_wr = server;

                {
                    let mut guard = active_cl.lock().unwrap();
                    guard.client_writers.push(Arc::clone(&c_wr));
                    guard.client_readers.push(c_rd_handle);
                    guard.server_sockets.push(s_handle);
                }

                let ho1 = Arc::clone(&ho_cl);
                let off1 = Arc::clone(&off_cl);
                let c_wr_rd = Arc::clone(&c_wr);
                workers.push(std::thread::spawn(move || {
                    let mut buf = [0u8; 16 * 1024];
                    loop {
                        match c_rd.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if ho1.load(Ordering::SeqCst) || off1.load(Ordering::SeqCst) {
                                    // Drop duplicate writer so rst_close emits TCP RST at once.
                                    c_wr_rd.lock().unwrap().take();
                                    rst_close(c_rd);
                                    let _ = s_wr.shutdown(Shutdown::Both);
                                    return;
                                }
                                if s_wr.write_all(&buf[..n]).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    let _ = s_wr.shutdown(Shutdown::Both);
                    if let Some(ref wr) = *c_wr_rd.lock().unwrap() {
                        let _ = wr.shutdown(Shutdown::Both);
                    }
                }));

                let ho2 = Arc::clone(&ho_cl);
                let off2 = Arc::clone(&off_cl);
                workers.push(std::thread::spawn(move || {
                    let mut buf = [0u8; 16 * 1024];
                    loop {
                        match s_rd.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if ho2.load(Ordering::SeqCst) || off2.load(Ordering::SeqCst) {
                                    break;
                                }
                                let mut guard = c_wr.lock().unwrap();
                                let Some(ref mut wr) = *guard else { break };
                                if wr.write_all(&buf[..n]).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    if !ho2.load(Ordering::SeqCst)
                        && let Some(ref wr) = *c_wr.lock().unwrap()
                    {
                        let _ = wr.shutdown(Shutdown::Both);
                    }
                }));

                // Prune finished worker handles so long runs don't accumulate JoinHandles.
                workers.retain(|h| !h.is_finished());
            }
            for w in workers {
                let _ = w.join();
            }
        });

        Ok(Self {
            addr,
            stop,
            offline,
            half_open,
            active,
            accept_thread: Some(accept_thread),
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Immediately severs all active TCP streams (RST on both ends) and rejects
    /// new dials until [`Self::restore`].
    pub fn sever_rst(&self) {
        self.offline.store(true, Ordering::SeqCst);
        self.half_open.store(false, Ordering::SeqCst);
        let mut guard = self.active.lock().unwrap();
        for cw in guard.client_writers.drain(..) {
            if let Some(s) = cw.lock().unwrap().take() {
                let _ = s.shutdown(Shutdown::Both);
                rst_close(s);
            }
        }
        for cr in guard.client_readers.drain(..) {
            let _ = cr.shutdown(Shutdown::Both);
            rst_close(cr);
        }
        for sv in guard.server_sockets.drain(..) {
            let _ = sv.shutdown(Shutdown::Both);
            rst_close(sv);
        }
    }

    /// Cuts the server end silently while leaving the client socket open until
    /// the client transmits (e.g. via `probe`), then RSTs the client immediately.
    pub fn sever_half_open(&self) {
        self.half_open.store(true, Ordering::SeqCst);
        let mut guard = self.active.lock().unwrap();
        for cw in guard.client_writers.drain(..) {
            cw.lock().unwrap().take();
        }
        for sv in guard.server_sockets.drain(..) {
            let _ = sv.shutdown(Shutdown::Both);
        }
    }

    /// Re-enables accepting and forwarding connections to the hub.
    pub fn restore(&self) {
        self.half_open.store(false, Ordering::SeqCst);
        self.offline.store(false, Ordering::SeqCst);
    }
}

impl Drop for BounceProxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.sever_rst();
        // Unblock listener.incoming() via one self-connect (pure event, no poll).
        let _ = TcpStream::connect(self.addr);
        if let Some(t) = self.accept_thread.take() {
            let _ = t.join();
        }
    }
}

fn rst_close(sock: TcpStream) {
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    // SAFETY: valid SO_LINGER struct on an open socket descriptor.
    unsafe {
        libc::setsockopt(
            sock.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            (&raw const linger).cast(),
            std::mem::size_of::<libc::linger>() as libc::socklen_t,
        );
    }
    drop(sock);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn bounce_proxy_forwards_severs_and_restores() {
        let echo_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let echo_addr = echo_listener.local_addr().unwrap();
        let stop_echo = Arc::new(AtomicBool::new(false));
        let stop_cl = Arc::clone(&stop_echo);
        let echo_t = std::thread::spawn(move || {
            for conn in echo_listener.incoming() {
                if stop_cl.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(mut s) = conn else { continue };
                std::thread::spawn(move || {
                    let mut buf = [0u8; 256];
                    while let Ok(n) = s.read(&mut buf) {
                        if n == 0 || s.write_all(&buf[..n]).is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let proxy = BounceProxy::start(echo_addr).unwrap();
        let mut c = TcpStream::connect(proxy.addr()).unwrap();
        c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        c.write_all(b"ping").unwrap();
        let mut buf = [0u8; 4];
        c.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"ping");

        // Sever -> existing connection observes EOF/reset and new connections fail.
        proxy.sever_rst();
        let mut drop_buf = [0u8; 16];
        let res = c.read(&mut drop_buf);
        assert!(
            matches!(res, Ok(0) | Err(_)),
            "expected EOF/error after sever, got {res:?}"
        );

        // Restore -> new connection forwards cleanly again.
        proxy.restore();
        let mut c2 = TcpStream::connect(proxy.addr()).unwrap();
        c2.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        c2.write_all(b"pong").unwrap();
        c2.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"pong");

        drop(c2);
        drop(proxy);
        stop_echo.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(echo_addr);
        let _ = echo_t.join();
    }

    #[test]
    fn ip_allow_list_enforces_loopback_and_subnet24() {
        let lo = IpAllowList::for_bind("127.0.0.1:5201".parse().unwrap());
        assert_eq!(lo, IpAllowList::LoopbackOnly);
        assert!(lo.permits("127.0.0.1".parse().unwrap()));
        assert!(!lo.permits("192.0.2.10".parse().unwrap()));

        let lan = IpAllowList::for_bind("192.0.2.50:5201".parse().unwrap());
        assert_eq!(lan, IpAllowList::Subnet24([192, 0, 2]));
        assert!(lan.permits("192.0.2.99".parse().unwrap()));
        assert!(lan.permits("127.0.0.1".parse().unwrap()));
        assert!(!lan.permits("198.51.100.5".parse().unwrap()));
    }
}
