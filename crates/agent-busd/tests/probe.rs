//! Integration tests for `agent-busd` wake/network-change probes, address-gone
//! close+redial, wakeable connect-retry backoff, and local-only ACL enforcement.
//!
//! All tests are event-driven (zero `sleep` calls): they wait on `BusEvent::Alive`
//! events and proxy accept channels.

use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agent_bus::{
    AllKinds, BusEvent, Conn, Daemon, DaemonConfig, Identity, LOCAL_PROBE, PROBE_REASON_NETWORK,
    PROBE_REASON_WAKE, PeerBundle, ProbeRequest, StatusEvent, Time, connect_local, init_identity,
    is_no_responders, publish_status, start_daemon, subject_alive, subject_local, subject_status,
    subscribe_all_kinds, trust_peer,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc as tokio_mpsc, watch};
use tokio_util::sync::CancellationToken;

const BIN: &str = env!("CARGO_BIN_EXE_agent-busd");
const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_SOCKET_PATH: usize = 103;

fn tempdir() -> TempDir {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::Builder::new()
        .prefix("abp-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .expect("creating tempdir");
    let sock = dir.path().join("bus.sock");
    assert!(
        sock.as_os_str().len() <= MAX_SOCKET_PATH,
        "socket path {} exceeds sun_path limit",
        sock.display()
    );
    dir
}

struct ScratchHost {
    temp: TempDir,
    name: String,
    id: Identity,
}

impl ScratchHost {
    fn new(name: &str) -> Self {
        let temp = tempdir();
        let id = init_identity(temp.path(), name).expect("init_identity");
        Self {
            temp,
            name: name.to_string(),
            id,
        }
    }

    fn dir(&self) -> &Path {
        self.temp.path()
    }

    fn bundle(&self, url: &str) -> PeerBundle {
        self.id.public_bundle(url)
    }

    fn trust(&self, peer: PeerBundle) {
        trust_peer(self.dir(), peer).expect("trust_peer");
    }

    fn start(&self, listen: &str) -> Daemon {
        start_daemon(DaemonConfig {
            dir: self.dir().to_path_buf(),
            host: self.name.clone(),
            leaf_listen: listen.to_string(),
            remote_ops: None,
            busd_path: Some(BIN.into()),
        })
        .expect("starting scratch agent-busd")
    }

    fn connect(&self) -> Conn {
        connect_local(self.dir(), &self.name).expect("connect_local")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProxyMode {
    Forward,
    Refuse,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnFault {
    None,
    /// Close far side immediately; arm near side with SO_LINGER 0 and close
    /// (sending TCP RST) as soon as the near side transmits any byte.
    PeerClosedRstOnNextBytes,
    /// Close far side immediately; silently drain near side without sending
    /// FIN/RST (pure blackhole for measuring Zenoh's lease baseline).
    SilentBlackhole,
}

#[derive(Debug, Clone, Copy)]
struct AcceptedConn {
    id: usize,
    at: Instant,
}

struct ProxyState {
    mode: ProxyMode,
    next_id: usize,
    active_faults: Vec<watch::Sender<ConnFault>>,
}

/// Controllable userspace TCP proxy between a leaf and hub `agent-busd`.
struct TcpProxy {
    addr: SocketAddr,
    state: Arc<Mutex<ProxyState>>,
    accept_rx: std::sync::mpsc::Receiver<AcceptedConn>,
    shutdown: CancellationToken,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl TcpProxy {
    fn start(upstream: SocketAddr, initial_mode: ProxyMode) -> Self {
        let state = Arc::new(Mutex::new(ProxyState {
            mode: initial_mode,
            next_id: 0,
            active_faults: Vec::new(),
        }));
        let shutdown = CancellationToken::new();
        let (addr_tx, addr_rx) = std::sync::mpsc::sync_channel::<SocketAddr>(1);
        let (accept_tx, accept_rx) = std::sync::mpsc::channel::<AcceptedConn>();

        let st_bg = Arc::clone(&state);
        let sd_bg = shutdown.clone();
        let thread = std::thread::Builder::new()
            .name("test-tcp-proxy".to_string())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("proxy runtime");
                rt.block_on(async move {
                    let listener = TcpListener::bind("127.0.0.1:0")
                        .await
                        .expect("binding proxy listener");
                    let local_addr = listener.local_addr().expect("proxy local_addr");
                    let _ = addr_tx.send(local_addr);

                    let mut tasks = Vec::new();
                    loop {
                        tokio::select! {
                            biased;
                            _ = sd_bg.cancelled() => break,
                            accepted = listener.accept() => {
                                let Ok((near, _)) = accepted else {
                                    break;
                                };
                                let (conn_id, mode, fault_rx) = {
                                    let mut guard = st_bg.lock().unwrap();
                                    guard.next_id += 1;
                                    let id = guard.next_id;
                                    let (ftx, frx) = watch::channel(ConnFault::None);
                                    if guard.mode == ProxyMode::Forward {
                                        guard.active_faults.push(ftx);
                                    }
                                    (id, guard.mode, frx)
                                };
                                let _ = accept_tx.send(AcceptedConn {
                                    id: conn_id,
                                    at: Instant::now(),
                                });

                                if mode == ProxyMode::Refuse {
                                    set_linger_zero(&near);
                                    drop(near);
                                    continue;
                                }

                                let conn_sd = sd_bg.clone();
                                tasks.push(tokio::spawn(async move {
                                    proxy_conn(near, upstream, fault_rx, conn_sd).await;
                                }));
                            }
                        }
                    }
                    for t in tasks {
                        let _ = t.await;
                    }
                });
            })
            .expect("spawning tcp proxy");

        let addr = addr_rx.recv().expect("proxy bound address");
        Self {
            addr,
            state,
            accept_rx,
            shutdown,
            thread: Some(thread),
        }
    }

    fn set_mode(&self, mode: ProxyMode) {
        self.state.lock().unwrap().mode = mode;
    }

    /// Injects `fault` into all currently active forwarded proxy connections.
    /// Future connections still follow the current `ProxyMode`.
    fn inject_fault(&self, fault: ConnFault) {
        let senders: Vec<watch::Sender<ConnFault>> = {
            let mut guard = self.state.lock().unwrap();
            std::mem::take(&mut guard.active_faults)
        };
        for tx in senders {
            let _ = tx.send(fault);
        }
    }

    fn wait_accept(&self, timeout: Duration) -> AcceptedConn {
        self.accept_rx
            .recv_timeout(timeout)
            .expect("timed out waiting for proxy accept")
    }
}

impl Drop for TcpProxy {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(h) = self.thread.take() {
            let _ = h.join();
        }
    }
}

fn set_linger_zero(stream: &TcpStream) {
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    // SAFETY: valid `SO_LINGER` setsockopt on an open TCP socket descriptor.
    unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            (&linger as *const libc::linger).cast::<libc::c_void>(),
            std::mem::size_of::<libc::linger>() as libc::socklen_t,
        );
    }
}

async fn proxy_conn(
    mut near: TcpStream,
    upstream: SocketAddr,
    mut fault_rx: watch::Receiver<ConnFault>,
    shutdown: CancellationToken,
) {
    let _ = near.set_nodelay(true);
    let Ok(mut far) = TcpStream::connect(upstream).await else {
        set_linger_zero(&near);
        return;
    };
    let _ = far.set_nodelay(true);

    let (mut near_r, mut near_w) = near.split();
    let (mut far_r, mut far_w) = far.split();
    let (done_tx, mut done_rx) = tokio_mpsc::channel::<()>(1);

    let fault = {
        let n2f_done = done_tx.clone();
        let n2f = async {
            let mut buf = [0u8; 8192];
            loop {
                match near_r.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if far_w.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                }
            }
            let _ = n2f_done.try_send(());
        };
        let f2n_done = done_tx;
        let f2n = async {
            let mut buf = [0u8; 8192];
            loop {
                match far_r.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if near_w.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                }
            }
            let _ = f2n_done.try_send(());
        };

        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return,
            Ok(()) = fault_rx.changed() => *fault_rx.borrow_and_update(),
            _ = async { tokio::join!(n2f, f2n) } => return,
            _ = done_rx.recv() => return,
        }
    };

    // Far side is dropped immediately here (simulating the peer having closed
    // while the near host slept).
    drop(far);

    match fault {
        ConnFault::None => {}
        ConnFault::PeerClosedRstOnNextBytes => {
            set_linger_zero(&near);
            let mut buf = [0u8; 1024];
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => {}
                // Wait until the near host transmits anything, then drop `near`
                // with SO_LINGER 0 so the kernel sends TCP RST immediately.
                _ = near.read(&mut buf) => {}
            }
            drop(near);
        }
        ConnFault::SilentBlackhole => {
            let mut buf = [0u8; 4096];
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    res = near.read(&mut buf) => match res {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                }
            }
        }
    }
}

fn wait_alive(sub: &mut AllKinds, host: &str, want_up: bool, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(
            !rem.is_zero(),
            "timed out waiting for Alive {{ host: {host:?}, up: {want_up} }}"
        );
        match sub.next(rem).expect("reading bus event") {
            Some(Ok(BusEvent::Alive { host: h, up, .. })) if h == host && up == want_up => return,
            Some(Ok(_)) => continue,
            Some(Err(e)) => panic!("malformed bus event: {e:#}"),
            None => panic!("timed out waiting for Alive {{ host: {host:?}, up: {want_up} }}"),
        }
    }
}

fn wait_status(sub: &mut AllKinds, host: &str, agent: &str, want_status: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(
            !rem.is_zero(),
            "timed out waiting for Status {{ host: {host:?}, agent: {agent:?}, status: {want_status:?} }}"
        );
        match sub.next(rem).expect("reading bus event") {
            Some(Ok(BusEvent::Status(ev)))
                if ev.host == host && ev.agent == agent && ev.status == want_status =>
            {
                return;
            }
            Some(Ok(_)) => continue,
            Some(Err(e)) => panic!("malformed bus event: {e:#}"),
            None => panic!(
                "timed out waiting for Status {{ host: {host:?}, agent: {agent:?}, status: {want_status:?} }}"
            ),
        }
    }
}

#[test]
fn peer_closed_while_asleep_wake_probe_relinks_under_1s() {
    let hub = ScratchHost::new("hub");
    let leaf = ScratchHost::new("laptop");
    hub.trust(leaf.bundle(""));

    let hub_daemon = hub.start("127.0.0.1:0");
    let upstream: SocketAddr = hub_daemon.leaf_addr().parse().expect("hub addr");
    let proxy = TcpProxy::start(upstream, ProxyMode::Forward);

    leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
    let leaf_daemon = leaf.start("");

    let hub_conn = hub.connect();
    let leaf_conn = leaf.connect();
    let _hub_alive = hub_conn
        .declare_alive(&subject_alive("hub"))
        .expect("hub alive");
    let _leaf_alive = leaf_conn
        .declare_alive(&subject_alive("laptop"))
        .expect("leaf alive");

    let mut leaf_sub = subscribe_all_kinds(&leaf_conn, "hub", "*").expect("leaf sub");
    let mut hub_sub = subscribe_all_kinds(&hub_conn, "laptop", "*").expect("hub sub");

    let c1 = proxy.wait_accept(TIMEOUT);
    assert_eq!(c1.id, 1);
    wait_alive(&mut leaf_sub, "hub", true, TIMEOUT);
    wait_alive(&mut hub_sub, "laptop", true, TIMEOUT);

    // Simulate peer having closed while leaf slept: far side closes cleanly,
    // near side sits half-open until its next transmit triggers TCP RST.
    proxy.inject_fault(ConnFault::PeerClosedRstOnNextBytes);
    wait_alive(&mut hub_sub, "laptop", false, TIMEOUT);

    // Leaf has not noticed yet (no Alive down event queued).
    assert!(
        leaf_sub
            .next(Duration::ZERO)
            .expect("poll leaf_sub")
            .is_none(),
        "leaf should still see half-open link as up before wake probe"
    );

    let t0 = Instant::now();
    let reply = leaf_conn
        .probe(
            &ProbeRequest {
                reason: PROBE_REASON_WAKE.to_string(),
                gone_addrs: Vec::new(),
            },
            Duration::from_secs(5),
        )
        .expect("local wake probe");
    assert!(
        reply.transmitted,
        "wake probe should force a transmit on open peer link: {reply:?}"
    );

    wait_alive(&mut leaf_sub, "hub", false, TIMEOUT);
    let to_down = t0.elapsed();
    wait_alive(&mut leaf_sub, "hub", true, TIMEOUT);
    let to_up = t0.elapsed();
    let c2 = proxy.wait_accept(TIMEOUT);
    assert_eq!(c2.id, 2, "expected fresh redial through proxy");

    eprintln!(
        "MEASURED peer_closed_while_asleep (wake probe): up:false={to_down:?}, up:true={to_up:?}"
    );
    assert!(
        to_down < Duration::from_secs(1),
        "expected Alive up:false under 1s, took {to_down:?}"
    );
    assert!(
        to_up < Duration::from_secs(1),
        "expected Alive up:true under 1s, took {to_up:?}"
    );

    // Verify end-to-end events flow again after relink (wait for leaf's
    // subscriber interest to cross back to hub via matching_listener, zero sleeps).
    hub_conn
        .wait_matching(&subject_status("hub", "probe-check"), TIMEOUT)
        .expect("hub sees leaf subscriber after relink");
    publish_status(
        &hub_conn,
        &StatusEvent {
            host: "hub".to_string(),
            agent: "probe-check".to_string(),
            status: "idle".to_string(),
            at: Time::now(),
            ..Default::default()
        },
    )
    .expect("publish status");
    hub_conn.flush().expect("flush hub");
    wait_status(&mut leaf_sub, "hub", "probe-check", "idle", TIMEOUT);

    drop(leaf_daemon);
    drop(hub_daemon);
}

#[test]
fn address_gone_network_probe_closes_and_redials_under_1s() {
    let hub = ScratchHost::new("hub");
    let leaf = ScratchHost::new("laptop");
    hub.trust(leaf.bundle(""));

    let hub_daemon = hub.start("127.0.0.1:0");
    let upstream: SocketAddr = hub_daemon.leaf_addr().parse().expect("hub addr");
    let proxy = TcpProxy::start(upstream, ProxyMode::Forward);

    leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
    let leaf_daemon = leaf.start("");

    let hub_conn = hub.connect();
    let leaf_conn = leaf.connect();
    let _hub_alive = hub_conn
        .declare_alive(&subject_alive("hub"))
        .expect("hub alive");
    let _leaf_alive = leaf_conn
        .declare_alive(&subject_alive("laptop"))
        .expect("leaf alive");

    let mut leaf_sub = subscribe_all_kinds(&leaf_conn, "hub", "*").expect("leaf sub");
    let c1 = proxy.wait_accept(TIMEOUT);
    assert_eq!(c1.id, 1);
    wait_alive(&mut leaf_sub, "hub", true, TIMEOUT);

    // Inject a simulated network change reporting the link's local IP (127.0.0.1) gone.
    let t0 = Instant::now();
    let reply = leaf_conn
        .probe(
            &ProbeRequest {
                reason: PROBE_REASON_NETWORK.to_string(),
                gone_addrs: vec!["127.0.0.1".to_string()],
            },
            Duration::from_secs(5),
        )
        .expect("local network probe");
    assert!(
        reply.closed >= 1,
        "expected dead link to be closed immediately: {reply:?}"
    );
    assert!(reply.redial_woken, "expected wakeable redial: {reply:?}");

    wait_alive(&mut leaf_sub, "hub", false, TIMEOUT);
    let to_down = t0.elapsed();
    wait_alive(&mut leaf_sub, "hub", true, TIMEOUT);
    let to_up = t0.elapsed();
    let c2 = proxy.wait_accept(TIMEOUT);
    assert_eq!(
        c2.id, 2,
        "expected immediate redial after address-gone close"
    );

    eprintln!("MEASURED address_gone (network probe): up:false={to_down:?}, up:true={to_up:?}");
    assert!(
        to_down < Duration::from_secs(1),
        "expected Alive up:false under 1s, took {to_down:?}"
    );
    assert!(
        to_up < Duration::from_secs(1),
        "expected Alive up:true under 1s, took {to_up:?}"
    );

    drop(leaf_daemon);
    drop(hub_daemon);
}

#[test]
fn mid_backoff_probe_wakes_redial_under_1s() {
    let hub = ScratchHost::new("hub");
    let leaf = ScratchHost::new("laptop");
    hub.trust(leaf.bundle(""));

    let hub_daemon = hub.start("127.0.0.1:0");
    let upstream: SocketAddr = hub_daemon.leaf_addr().parse().expect("hub addr");
    // Start refusing every dial until leaf enters its 2000 ms max backoff.
    let proxy = TcpProxy::start(upstream, ProxyMode::Refuse);

    leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
    let leaf_daemon = leaf.start("");

    let hub_conn = hub.connect();
    let leaf_conn = leaf.connect();
    let _hub_alive = hub_conn
        .declare_alive(&subject_alive("hub"))
        .expect("hub alive");
    let mut leaf_sub = subscribe_all_kinds(&leaf_conn, "hub", "*").expect("leaf sub");

    // Wait for 4 refused dial attempts (after attempt 4, backoff is the full 2000 ms).
    let mut attempts = Vec::with_capacity(4);
    for _ in 0..4 {
        attempts.push(proxy.wait_accept(TIMEOUT));
    }

    // Verify refusing peer followed the 250 -> 500 -> 1000 ms backoff schedule
    // (Guard (a): Zenoh's 1 ms retry never becomes a busy loop).
    let g1 = attempts[1].at.saturating_duration_since(attempts[0].at);
    let g2 = attempts[2].at.saturating_duration_since(attempts[1].at);
    let g3 = attempts[3].at.saturating_duration_since(attempts[2].at);
    eprintln!("MEASURED refusing-peer backoff gaps: g1={g1:?}, g2={g2:?}, g3={g3:?}");
    assert!(
        g1 >= Duration::from_millis(180),
        "gap 1->2 too small (busy loop?): {g1:?}"
    );
    assert!(
        g2 >= Duration::from_millis(380),
        "gap 2->3 too small (busy loop?): {g2:?}"
    );
    assert!(
        g3 >= Duration::from_millis(750),
        "gap 3->4 too small (busy loop?): {g3:?}"
    );

    // Now the leaf is parked in a 2000 ms sleep before attempt 5. Open the proxy
    // and trigger a network probe: it must redial at once without waiting 2000 ms.
    proxy.set_mode(ProxyMode::Forward);
    let t0 = Instant::now();
    let reply = leaf_conn
        .probe(
            &ProbeRequest {
                reason: PROBE_REASON_NETWORK.to_string(),
                gone_addrs: Vec::new(),
            },
            Duration::from_secs(5),
        )
        .expect("mid-backoff probe");
    assert!(reply.redial_woken);

    let c5 = proxy.wait_accept(TIMEOUT);
    assert_eq!(c5.id, 5);
    wait_alive(&mut leaf_sub, "hub", true, TIMEOUT);
    let to_up = t0.elapsed();

    eprintln!("MEASURED mid_backoff wake redial: up:true={to_up:?}");
    assert!(
        to_up < Duration::from_secs(1),
        "expected mid-backoff probe redial under 1s (not 2000 ms backoff), took {to_up:?}"
    );

    drop(leaf_daemon);
    drop(hub_daemon);
}

#[test]
fn remote_host_probe_query_is_refused() {
    let hub = ScratchHost::new("hub");
    let leaf = ScratchHost::new("laptop");
    hub.trust(leaf.bundle(""));

    let hub_daemon = hub.start("127.0.0.1:0");
    leaf.trust(hub.bundle(&format!("tls://{}", hub_daemon.leaf_addr())));
    let leaf_daemon = leaf.start("");

    let hub_conn = hub.connect();
    let leaf_conn = leaf.connect();
    let _hub_alive = hub_conn
        .declare_alive(&subject_alive("hub"))
        .expect("hub alive");
    let _leaf_alive = leaf_conn
        .declare_alive(&subject_alive("laptop"))
        .expect("leaf alive");

    let mut leaf_sub = subscribe_all_kinds(&leaf_conn, "hub", "*").expect("leaf sub");
    wait_alive(&mut leaf_sub, "hub", true, TIMEOUT);

    // Local probes succeed on both hosts.
    leaf_conn
        .probe(&ProbeRequest::default(), Duration::from_secs(3))
        .expect("local probe on leaf");
    hub_conn
        .probe(&ProbeRequest::default(), Duration::from_secs(3))
        .expect("local probe on hub");

    // Remote probe queries are refused immediately by ACL (rmux/<host>/local/** never crosses TLS).
    let t0 = Instant::now();
    let err = leaf_conn
        .request(
            &subject_local("hub", LOCAL_PROBE),
            Vec::new(),
            Duration::from_secs(5),
        )
        .expect_err("leaf must not probe hub remotely");
    assert!(
        is_no_responders(&err),
        "expected NoRespondersError for remote hub probe, got {err:#}"
    );
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "remote refusal should be immediate, took {:?}",
        t0.elapsed()
    );

    let t1 = Instant::now();
    let err = hub_conn
        .request(
            &subject_local("laptop", LOCAL_PROBE),
            Vec::new(),
            Duration::from_secs(5),
        )
        .expect_err("hub must not probe leaf remotely");
    assert!(
        is_no_responders(&err),
        "expected NoRespondersError for remote leaf probe, got {err:#}"
    );
    assert!(
        t1.elapsed() < Duration::from_secs(1),
        "remote refusal should be immediate, took {:?}",
        t1.elapsed()
    );

    drop(leaf_daemon);
    drop(hub_daemon);
}

/// Explicit baseline measurement (ignored during normal `cargo test` because it
/// waits out Zenoh's built-in keep_alive (~2.5 s) and full lease (~10 s)).
/// Run with: `cargo test -p agent-busd --test probe measure_lease_only_baselines -- --ignored --nocapture`
#[test]
#[ignore]
fn measure_lease_only_baselines() {
    // 1. Peer-closed half-open WITHOUT probe (waits on Zenoh keep_alive ~2.5 s).
    {
        let hub = ScratchHost::new("hub");
        let leaf = ScratchHost::new("laptop");
        hub.trust(leaf.bundle(""));
        let hub_daemon = hub.start("127.0.0.1:0");
        let upstream: SocketAddr = hub_daemon.leaf_addr().parse().expect("hub addr");
        let proxy = TcpProxy::start(upstream, ProxyMode::Forward);
        leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
        let leaf_daemon = leaf.start("");

        let hub_conn = hub.connect();
        let leaf_conn = leaf.connect();
        let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
        let _leaf_alive = leaf_conn.declare_alive(&subject_alive("laptop")).unwrap();
        let mut leaf_sub = subscribe_all_kinds(&leaf_conn, "hub", "*").unwrap();
        let mut hub_sub = subscribe_all_kinds(&hub_conn, "laptop", "*").unwrap();

        let _ = proxy.wait_accept(TIMEOUT);
        wait_alive(&mut leaf_sub, "hub", true, TIMEOUT);
        wait_alive(&mut hub_sub, "laptop", true, TIMEOUT);

        let t0 = Instant::now();
        proxy.inject_fault(ConnFault::PeerClosedRstOnNextBytes);
        wait_alive(&mut leaf_sub, "hub", false, Duration::from_secs(15));
        let to_down = t0.elapsed();
        wait_alive(&mut leaf_sub, "hub", true, Duration::from_secs(15));
        let to_up = t0.elapsed();
        eprintln!(
            "BASELINE peer_closed (no probe, keep_alive/RST): up:false={to_down:?}, up:true={to_up:?}"
        );
        drop(leaf_daemon);
        drop(hub_daemon);
    }

    // 2. Silent blackhole WITHOUT probe (waits on Zenoh full 10 s lease).
    {
        let hub = ScratchHost::new("hub");
        let leaf = ScratchHost::new("laptop");
        hub.trust(leaf.bundle(""));
        let hub_daemon = hub.start("127.0.0.1:0");
        let upstream: SocketAddr = hub_daemon.leaf_addr().parse().expect("hub addr");
        let proxy = TcpProxy::start(upstream, ProxyMode::Forward);
        leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
        let leaf_daemon = leaf.start("");

        let hub_conn = hub.connect();
        let leaf_conn = leaf.connect();
        let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
        let _leaf_alive = leaf_conn.declare_alive(&subject_alive("laptop")).unwrap();
        let mut leaf_sub = subscribe_all_kinds(&leaf_conn, "hub", "*").unwrap();
        let mut hub_sub = subscribe_all_kinds(&hub_conn, "laptop", "*").unwrap();

        let _ = proxy.wait_accept(TIMEOUT);
        wait_alive(&mut leaf_sub, "hub", true, TIMEOUT);
        wait_alive(&mut hub_sub, "laptop", true, TIMEOUT);

        let t0 = Instant::now();
        proxy.inject_fault(ConnFault::SilentBlackhole);
        wait_alive(&mut leaf_sub, "hub", false, Duration::from_secs(15));
        let to_down = t0.elapsed();
        wait_alive(&mut leaf_sub, "hub", true, Duration::from_secs(15));
        let to_up = t0.elapsed();
        eprintln!(
            "BASELINE silent_blackhole (no probe, full 10s lease): up:false={to_down:?}, up:true={to_up:?}"
        );
        drop(leaf_daemon);
        drop(hub_daemon);
    }
}
