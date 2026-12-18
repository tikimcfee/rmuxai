//! Integration tests for `agent-busd` wake/network-change probes, address-gone
//! close+redial, wakeable connect-retry backoff, and local-only ACL enforcement.
//!
//! All tests are event-decided (zero `sleep` calls, zero clock-bound assertions):
//! test buses run with a 1-hour Zenoh transport lease and 1-hour keep-alive
//! interval so only the probe can surface a half-open peer link or wake a
//! mid-backoff redial. Generous `TIMEOUT` bounds exist solely to fail a hung
//! test; measured durations are printed for reporting only.

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agent_bus::{
    AllKinds, BusEvent, Conn, Identity, LOCAL_PROBE, PROBE_REASON_NETWORK, PROBE_REASON_WAKE,
    PeerBundle, ProbeRequest, StatusEvent, connect_local, init_identity, is_no_responders,
    publish_status, subject_alive, subject_local, subject_status, subscribe_all_kinds, trust_peer,
};
use serde::Deserialize;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc as tokio_mpsc, watch};
use tokio_util::sync::CancellationToken;

const BIN: &str = env!("CARGO_BIN_EXE_agent-busd");
/// Generous event-wait bound used ONLY to fail a hung test (never to judge speed).
const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_SOCKET_PATH: usize = 103;
/// 1-hour Zenoh transport lease + keep-alive interval for event-decided tests:
/// keeps Zenoh's background lease/keep-alive far beyond any test run so only
/// the probe can surface a half-open link.
const LONG_LEASE_MS: u64 = 3_600_000;
const LONG_KEEP_ALIVE: usize = 1;
/// 1-hour connect-retry backoff for the mid-backoff wake test so only a probe
/// can trigger the next dial.
const LONG_BACKOFF_MS: u64 = 3_600_000;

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

#[derive(Debug, Default, Clone, Copy)]
struct BusdOpts {
    lease_ms: Option<u64>,
    keep_alive: Option<usize>,
    backoff_init_ms: Option<u64>,
    backoff_max_ms: Option<u64>,
}

impl BusdOpts {
    fn long_lease() -> Self {
        Self {
            lease_ms: Some(LONG_LEASE_MS),
            keep_alive: Some(LONG_KEEP_ALIVE),
            backoff_init_ms: None,
            backoff_max_ms: None,
        }
    }

    fn long_lease_and_backoff() -> Self {
        Self {
            lease_ms: Some(LONG_LEASE_MS),
            keep_alive: Some(LONG_KEEP_ALIVE),
            backoff_init_ms: Some(LONG_BACKOFF_MS),
            backoff_max_ms: Some(LONG_BACKOFF_MS),
        }
    }
}

#[derive(Debug, Deserialize)]
struct ReadyReply {
    leaf_addr: String,
}

struct TestBusd {
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    leaf_addr: String,
}

impl TestBusd {
    fn start(dir: &Path, host: &str, listen: &str, opts: BusdOpts) -> Self {
        let mut cmd = Command::new(BIN);
        cmd.arg("--dir").arg(dir).arg("--host").arg(host);
        if !listen.is_empty() {
            cmd.arg("--listen").arg(listen);
        }
        if let Some(ms) = opts.lease_ms {
            cmd.arg("--lease-ms").arg(ms.to_string());
        }
        if let Some(n) = opts.keep_alive {
            cmd.arg("--keep-alive").arg(n.to_string());
        }
        if let Some(ms) = opts.backoff_init_ms {
            cmd.arg("--backoff-init-ms").arg(ms.to_string());
        }
        if let Some(ms) = opts.backoff_max_ms {
            cmd.arg("--backoff-max-ms").arg(ms.to_string());
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawning scratch agent-busd");
        let stdin = child.stdin.take().expect("stdin pipe");
        let stdout = child.stdout.take().expect("stdout pipe");
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .expect("reading agent-busd ready line");
        let ready: ReadyReply = serde_json::from_str(&line)
            .unwrap_or_else(|e| panic!("parsing agent-busd ready line {line:?}: {e}"));
        Self {
            child: Some(child),
            stdin: Some(stdin),
            leaf_addr: ready.leaf_addr,
        }
    }

    fn leaf_addr(&self) -> &str {
        &self.leaf_addr
    }
}

impl Drop for TestBusd {
    fn drop(&mut self) {
        // Closing stdin tells agent-busd to exit cleanly on StdinEvent::Eof.
        self.stdin.take();
        let Some(mut child) = self.child.take() else {
            return;
        };
        let pid = child.id() as libc::pid_t;
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let waiter = std::thread::spawn(move || {
            let _ = child.wait();
            let _ = done_tx.send(());
        });
        if done_rx.recv_timeout(Duration::from_secs(5)).is_err() {
            // SAFETY: `pid` is this un-reaped child until `waiter` finishes `wait()`.
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
        }
        let _ = waiter.join();
    }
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

    fn start(&self, listen: &str, opts: BusdOpts) -> TestBusd {
        TestBusd::start(self.dir(), &self.name, listen, opts)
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
    refused_done_rx: std::sync::mpsc::Receiver<usize>,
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
        let (refused_done_tx, refused_done_rx) = std::sync::mpsc::channel::<usize>();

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
                                let Ok((mut near, _)) = accepted else {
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
                                    // Send FIN and wait for peer EOF so the test has an
                                    // exact event proving the client observed the failure
                                    // and dropped its socket before we trigger a probe.
                                    let done_tx = refused_done_tx.clone();
                                    let conn_sd = sd_bg.clone();
                                    tasks.push(tokio::spawn(async move {
                                        let _ = near.shutdown().await;
                                        let mut buf = [0u8; 256];
                                        loop {
                                            tokio::select! {
                                                biased;
                                                _ = conn_sd.cancelled() => break,
                                                res = near.read(&mut buf) => match res {
                                                    Ok(0) | Err(_) => break,
                                                    Ok(_) => {}
                                                }
                                            }
                                        }
                                        drop(near);
                                        let _ = done_tx.send(conn_id);
                                    }));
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
            refused_done_rx,
            shutdown,
            thread: Some(thread),
        }
    }

    fn set_mode(&self, mode: ProxyMode) {
        self.state.lock().unwrap().mode = mode;
    }

    fn accept_count(&self) -> usize {
        self.state.lock().unwrap().next_id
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

    fn wait_refused_done(&self, timeout: Duration) -> usize {
        self.refused_done_rx
            .recv_timeout(timeout)
            .expect("timed out waiting for refused peer socket EOF")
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

/// Event-decided: with a 1-hour Zenoh lease and 1-hour keep-alive interval,
/// only the probe's control transmit can trigger TCP RST on the half-open link.
/// Without transmit, `wait_alive(false)` fails every single run.
#[test]
fn peer_closed_while_asleep_wake_probe_relinks() {
    let hub = ScratchHost::new("hub");
    let leaf = ScratchHost::new("laptop");
    hub.trust(leaf.bundle(""));

    let opts = BusdOpts::long_lease();
    let hub_daemon = hub.start("127.0.0.1:0", opts);
    let upstream: SocketAddr = hub_daemon.leaf_addr().parse().expect("hub addr");
    let proxy = TcpProxy::start(upstream, ProxyMode::Forward);

    leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
    let leaf_daemon = leaf.start("", opts);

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
    // near side sits half-open (no keep-alive for 1 hour) until probe transmits.
    proxy.inject_fault(ConnFault::PeerClosedRstOnNextBytes);
    wait_alive(&mut hub_sub, "laptop", false, TIMEOUT);

    let t0 = Instant::now();
    let reply = leaf_conn
        .probe(
            &ProbeRequest {
                reason: PROBE_REASON_WAKE.to_string(),
                gone_addrs: Vec::new(),
            },
            TIMEOUT,
        )
        .expect("local wake probe");
    assert!(
        reply.transmitted,
        "wake probe should force a transmit on open peer link: {reply:?}"
    );
    assert_eq!(reply.closed, 0, "local address is still valid: {reply:?}");
    assert!(
        !reply.redial_woken,
        "established link was not mid-backoff and not closed locally: {reply:?}"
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

    // Verify end-to-end events flow again after relink.
    hub_conn
        .wait_matching(&subject_status("hub", "probe-check"), TIMEOUT)
        .expect("hub sees leaf subscriber after relink");
    publish_status(
        &hub_conn,
        &StatusEvent {
            host: "hub".to_string(),
            agent: "probe-check".to_string(),
            status: "idle".to_string(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .expect("publish status");
    hub_conn.flush().expect("flush hub");
    wait_status(&mut leaf_sub, "hub", "probe-check", "idle", TIMEOUT);

    drop(leaf_daemon);
    drop(hub_daemon);
}

/// Event-decided: with a 1-hour lease, only the probe's address-gone abort
/// can drop the live link and force an immediate redial.
#[test]
fn address_gone_network_probe_closes_and_redials() {
    let hub = ScratchHost::new("hub");
    let leaf = ScratchHost::new("laptop");
    hub.trust(leaf.bundle(""));

    let opts = BusdOpts::long_lease();
    let hub_daemon = hub.start("127.0.0.1:0", opts);
    let upstream: SocketAddr = hub_daemon.leaf_addr().parse().expect("hub addr");
    let proxy = TcpProxy::start(upstream, ProxyMode::Forward);

    leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
    let leaf_daemon = leaf.start("", opts);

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
            TIMEOUT,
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

    drop(leaf_daemon);
    drop(hub_daemon);
}

/// Event-decided: leaf runs with a 1-hour backoff after attempt 1 is refused,
/// so attempt 2 can ONLY happen because the probe wakes the mid-backoff peer.
#[test]
fn mid_backoff_probe_wakes_redial() {
    let hub = ScratchHost::new("hub");
    let leaf = ScratchHost::new("laptop");
    hub.trust(leaf.bundle(""));

    let hub_daemon = hub.start("127.0.0.1:0", BusdOpts::long_lease());
    let upstream: SocketAddr = hub_daemon.leaf_addr().parse().expect("hub addr");
    // Refuse attempt 1 so leaf parks in its 1-hour backoff before attempt 2.
    let proxy = TcpProxy::start(upstream, ProxyMode::Refuse);

    leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
    let leaf_daemon = leaf.start("", BusdOpts::long_lease_and_backoff());

    let hub_conn = hub.connect();
    let leaf_conn = leaf.connect();
    let _hub_alive = hub_conn
        .declare_alive(&subject_alive("hub"))
        .expect("hub alive");
    let mut leaf_sub = subscribe_all_kinds(&leaf_conn, "hub", "*").expect("leaf sub");

    // Wait for attempt 1 to be accepted AND for leaf's socket to close (EOF)
    // so attempt 1 has failed and entered the 1-hour backoff window.
    let c1 = proxy.wait_accept(TIMEOUT);
    assert_eq!(c1.id, 1);
    let done_id = proxy.wait_refused_done(TIMEOUT);
    assert_eq!(done_id, 1);

    // Open the proxy and send a network probe: only wake_endpoints can wake
    // the 1-hour backoff and trigger attempt 2.
    proxy.set_mode(ProxyMode::Forward);
    let t0 = Instant::now();
    let reply = leaf_conn
        .probe(
            &ProbeRequest {
                reason: PROBE_REASON_NETWORK.to_string(),
                gone_addrs: Vec::new(),
            },
            TIMEOUT,
        )
        .expect("mid-backoff probe");
    assert!(
        reply.redial_woken,
        "expected mid-backoff peer to be woken: {reply:?}"
    );

    let c2 = proxy.wait_accept(TIMEOUT);
    assert_eq!(c2.id, 2, "expected woken redial as attempt 2");
    wait_alive(&mut leaf_sub, "hub", true, TIMEOUT);
    let to_up = t0.elapsed();

    eprintln!("MEASURED mid_backoff wake redial: up:true={to_up:?}");

    drop(leaf_daemon);
    drop(hub_daemon);
}

/// Event-decided: a network-change probe on a healthy link closes nothing,
/// wakes no redial generation, and leaves the existing TCP link intact.
#[test]
fn network_probe_on_healthy_link_does_not_redial() {
    let hub = ScratchHost::new("hub");
    let leaf = ScratchHost::new("laptop");
    hub.trust(leaf.bundle(""));

    let opts = BusdOpts::long_lease();
    let hub_daemon = hub.start("127.0.0.1:0", opts);
    let upstream: SocketAddr = hub_daemon.leaf_addr().parse().expect("hub addr");
    let proxy = TcpProxy::start(upstream, ProxyMode::Forward);

    leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
    let leaf_daemon = leaf.start("", opts);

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

    let reply = leaf_conn
        .probe(
            &ProbeRequest {
                reason: PROBE_REASON_NETWORK.to_string(),
                gone_addrs: Vec::new(),
            },
            TIMEOUT,
        )
        .expect("healthy network probe");
    assert_eq!(reply.closed, 0, "healthy link must stay open: {reply:?}");
    assert!(
        !reply.redial_woken,
        "healthy link must not bump redial generation: {reply:?}"
    );
    assert!(
        reply.transmitted,
        "control transmit still goes out: {reply:?}"
    );

    // Traffic continues across the exact same TCP connection (no second accept).
    hub_conn
        .wait_matching(&subject_status("hub", "healthy-check"), TIMEOUT)
        .expect("hub sees leaf subscriber");
    publish_status(
        &hub_conn,
        &StatusEvent {
            host: "hub".to_string(),
            agent: "healthy-check".to_string(),
            status: "idle".to_string(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .expect("publish status");
    hub_conn.flush().expect("flush hub");
    wait_status(&mut leaf_sub, "hub", "healthy-check", "idle", TIMEOUT);
    assert_eq!(
        proxy.accept_count(),
        1,
        "healthy probe must not trigger a redial"
    );

    drop(leaf_daemon);
    drop(hub_daemon);
}

#[test]
fn remote_host_probe_query_is_refused() {
    let hub = ScratchHost::new("hub");
    let leaf = ScratchHost::new("laptop");
    hub.trust(leaf.bundle(""));

    let opts = BusdOpts::long_lease();
    let hub_daemon = hub.start("127.0.0.1:0", opts);
    leaf.trust(hub.bundle(&format!("tls://{}", hub_daemon.leaf_addr())));
    let leaf_daemon = leaf.start("", opts);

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
        .probe(&ProbeRequest::default(), TIMEOUT)
        .expect("local probe on leaf");
    hub_conn
        .probe(&ProbeRequest::default(), TIMEOUT)
        .expect("local probe on hub");

    // Remote probe queries are refused by ACL (`rmux/<host>/local/**` never
    // crosses TLS; `NoRespondersError` proves refusal rather than timeout).
    let err = leaf_conn
        .request(&subject_local("hub", LOCAL_PROBE), Vec::new(), TIMEOUT)
        .expect_err("leaf must not probe hub remotely");
    assert!(
        is_no_responders(&err),
        "expected NoRespondersError for remote hub probe, got {err:#}"
    );

    let err = hub_conn
        .request(&subject_local("laptop", LOCAL_PROBE), Vec::new(), TIMEOUT)
        .expect_err("hub must not probe leaf remotely");
    assert!(
        is_no_responders(&err),
        "expected NoRespondersError for remote leaf probe, got {err:#}"
    );

    drop(leaf_daemon);
    drop(hub_daemon);
}

/// Explicit production-defaults measurement comparing wake/network/mid-backoff
/// probes against Zenoh's built-in keep_alive (~2.5 s) and full lease (~10 s)
/// baselines (ignored during normal `cargo test`).
///
/// Run with:
///   `cargo test -p agent-busd --test integration probe::measure_probe_and_lease_baselines -- --ignored --nocapture`
#[test]
#[ignore = "manual production-defaults probe/lease timing baseline (~20s)"]
fn measure_probe_and_lease_baselines() {
    let prod = BusdOpts::default();

    // 1. Peer-closed half-open WITH wake probe (production defaults).
    {
        let hub = ScratchHost::new("hub");
        let leaf = ScratchHost::new("laptop");
        hub.trust(leaf.bundle(""));
        let hub_daemon = hub.start("127.0.0.1:0", prod);
        let upstream: SocketAddr = hub_daemon.leaf_addr().parse().expect("hub addr");
        let proxy = TcpProxy::start(upstream, ProxyMode::Forward);
        leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
        let leaf_daemon = leaf.start("", prod);

        let hub_conn = hub.connect();
        let leaf_conn = leaf.connect();
        let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
        let _leaf_alive = leaf_conn.declare_alive(&subject_alive("laptop")).unwrap();
        let mut leaf_sub = subscribe_all_kinds(&leaf_conn, "hub", "*").unwrap();
        let mut hub_sub = subscribe_all_kinds(&hub_conn, "laptop", "*").unwrap();

        let _ = proxy.wait_accept(TIMEOUT);
        wait_alive(&mut leaf_sub, "hub", true, TIMEOUT);
        wait_alive(&mut hub_sub, "laptop", true, TIMEOUT);

        proxy.inject_fault(ConnFault::PeerClosedRstOnNextBytes);
        wait_alive(&mut hub_sub, "laptop", false, TIMEOUT);

        let t0 = Instant::now();
        let reply = leaf_conn
            .probe(
                &ProbeRequest {
                    reason: PROBE_REASON_WAKE.to_string(),
                    gone_addrs: Vec::new(),
                },
                TIMEOUT,
            )
            .unwrap();
        assert!(reply.transmitted);
        wait_alive(&mut leaf_sub, "hub", false, TIMEOUT);
        let to_down = t0.elapsed();
        wait_alive(&mut leaf_sub, "hub", true, TIMEOUT);
        let to_up = t0.elapsed();
        eprintln!("PROD wake_probe (peer_closed): up:false={to_down:?}, up:true={to_up:?}");
        drop(leaf_daemon);
        drop(hub_daemon);
    }

    // 2. Address-gone WITH network probe (production defaults).
    {
        let hub = ScratchHost::new("hub");
        let leaf = ScratchHost::new("laptop");
        hub.trust(leaf.bundle(""));
        let hub_daemon = hub.start("127.0.0.1:0", prod);
        let upstream: SocketAddr = hub_daemon.leaf_addr().parse().expect("hub addr");
        let proxy = TcpProxy::start(upstream, ProxyMode::Forward);
        leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
        let leaf_daemon = leaf.start("", prod);

        let hub_conn = hub.connect();
        let leaf_conn = leaf.connect();
        let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
        let mut leaf_sub = subscribe_all_kinds(&leaf_conn, "hub", "*").unwrap();

        let _ = proxy.wait_accept(TIMEOUT);
        wait_alive(&mut leaf_sub, "hub", true, TIMEOUT);

        let t0 = Instant::now();
        let reply = leaf_conn
            .probe(
                &ProbeRequest {
                    reason: PROBE_REASON_NETWORK.to_string(),
                    gone_addrs: vec!["127.0.0.1".to_string()],
                },
                TIMEOUT,
            )
            .unwrap();
        assert!(reply.closed >= 1);
        wait_alive(&mut leaf_sub, "hub", false, TIMEOUT);
        let to_down = t0.elapsed();
        wait_alive(&mut leaf_sub, "hub", true, TIMEOUT);
        let to_up = t0.elapsed();
        eprintln!("PROD network_probe (address_gone): up:false={to_down:?}, up:true={to_up:?}");
        drop(leaf_daemon);
        drop(hub_daemon);
    }

    // 3. Mid-backoff (parked in 2000 ms step after 4 refused dials) WITH network probe (prod defaults).
    {
        let hub = ScratchHost::new("hub");
        let leaf = ScratchHost::new("laptop");
        hub.trust(leaf.bundle(""));
        let hub_daemon = hub.start("127.0.0.1:0", prod);
        let upstream: SocketAddr = hub_daemon.leaf_addr().parse().expect("hub addr");
        let proxy = TcpProxy::start(upstream, ProxyMode::Refuse);
        leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
        let leaf_daemon = leaf.start("", prod);

        let hub_conn = hub.connect();
        let leaf_conn = leaf.connect();
        let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
        let mut leaf_sub = subscribe_all_kinds(&leaf_conn, "hub", "*").unwrap();

        let mut attempts = Vec::with_capacity(4);
        for expected in 1..=4 {
            attempts.push(proxy.wait_accept(TIMEOUT));
            assert_eq!(proxy.wait_refused_done(TIMEOUT), expected);
        }
        let g1 = attempts[1].at.saturating_duration_since(attempts[0].at);
        let g2 = attempts[2].at.saturating_duration_since(attempts[1].at);
        let g3 = attempts[3].at.saturating_duration_since(attempts[2].at);

        proxy.set_mode(ProxyMode::Forward);
        let t0 = Instant::now();
        let reply = leaf_conn
            .probe(
                &ProbeRequest {
                    reason: PROBE_REASON_NETWORK.to_string(),
                    gone_addrs: Vec::new(),
                },
                TIMEOUT,
            )
            .unwrap();
        assert!(reply.redial_woken);
        wait_alive(&mut leaf_sub, "hub", true, TIMEOUT);
        let to_up = t0.elapsed();
        eprintln!("PROD mid_backoff_probe (gaps={g1:?},{g2:?},{g3:?}): up:true={to_up:?}");
        drop(leaf_daemon);
        drop(hub_daemon);
    }

    // 4. Peer-closed half-open WITHOUT probe (waits on Zenoh keep_alive ~2.5 s).
    {
        let hub = ScratchHost::new("hub");
        let leaf = ScratchHost::new("laptop");
        hub.trust(leaf.bundle(""));
        let hub_daemon = hub.start("127.0.0.1:0", prod);
        let upstream: SocketAddr = hub_daemon.leaf_addr().parse().expect("hub addr");
        let proxy = TcpProxy::start(upstream, ProxyMode::Forward);
        leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
        let leaf_daemon = leaf.start("", prod);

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

    // 5. Silent blackhole WITHOUT probe (waits on Zenoh full 10 s lease).
    {
        let hub = ScratchHost::new("hub");
        let leaf = ScratchHost::new("laptop");
        hub.trust(leaf.bundle(""));
        let hub_daemon = hub.start("127.0.0.1:0", prod);
        let upstream: SocketAddr = hub_daemon.leaf_addr().parse().expect("hub addr");
        let proxy = TcpProxy::start(upstream, ProxyMode::Forward);
        leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
        let leaf_daemon = leaf.start("", prod);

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

#[test]
fn probe_emits_wake_timeline_lines_in_bus_log() {
    let host = ScratchHost::new("probe-log-host");
    let daemon = host.start("127.0.0.1:0", BusdOpts::default());
    let conn = host.connect();

    let reply = conn
        .probe(
            &ProbeRequest {
                reason: PROBE_REASON_WAKE.to_string(),
                gone_addrs: Vec::new(),
            },
            TIMEOUT,
        )
        .expect("local probe request should succeed");
    assert_eq!(reply.closed, 0);

    // Every probe `wake-timeline:` line is written synchronously via
    // `SingleWriteAppendFile` before `agent-busd` sends the query reply, so a
    // single read with zero polling or timing assertions sees all four lines.
    let log_text = std::fs::read_to_string(host.dir().join(agent_bus::BUS_LOG_FILE))
        .expect("bus.log should exist after probe");
    for expected in [
        "wake-timeline: probe_fired",
        "reason=\"wake\"",
        "wake-timeline: probe_links_checked",
        "wake-timeline: backoff_woken",
        "wake-timeline: probe_tx",
    ] {
        assert!(
            log_text.contains(expected),
            "expected {expected:?} in bus.log:\n{log_text}"
        );
    }

    drop(conn);
    drop(daemon);
}
