//! End-to-end guard tests for Zenoh linkstate `NodeIndex` reuse (eclipse-zenoh/zenoh#2874):
//! 1. Same-ZID storm: after a simultaneous leaf-link sever + restore (`probe("wake")`)
//!    on a 1-hub + 3-leaf scratch `agent-busd` cluster, a leaf permanently loses the
//!    hub's own liveliness tokens (`rmux/hub/alive` and `rmux/hub/serves/stream`) —
//!    both on live liveliness subscriptions and on a fresh `alive_now` query — while
//!    still seeing the other leaves' tokens routed through the hub.
//! 2. New-ZID hub restart: when a hub restarts under a new ZID and a leaf reconnects
//!    to it promptly, the new hub never receives the leaf's tokens or queryables.
//!
//! Timing note: this end-to-end suite is a best-effort guard — it reproduces the bug
//! only when the reconnect lands inside Zenoh's 100 ms `TREES_COMPUTATION_DELAY_MS`
//! window. The deterministic guard is `network::tests` in
//! `vendor/zenoh/src/net/protocol/network.rs` (run by `make test-vendor` / `make test`).
//!
//! Zero sleeps: all transitions use event gates (proxy accept/RST, liveliness
//! subscription events, and `LOCAL_PROBE` RPC replies).

use std::collections::HashSet;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agent_bus::{
    Conn, Identity, LOCAL_PROBE, OP_STREAM, PROBE_REASON_WAKE, PeerBundle, ProbeRequest,
    SubscribeKey, connect_local, host_of_key, init_identity, subject_alive, subject_local,
    subject_serves, trust_peer,
};
use serde::Deserialize;
use tempfile::TempDir;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

const BIN: &str = env!("CARGO_BIN_EXE_agent-busd");
const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_SOCKET_PATH: usize = 103;

fn tempdir() -> TempDir {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::Builder::new()
        .prefix("t170-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .expect("creating tempdir");
    assert!(
        dir.path().join("bus.sock").as_os_str().len() <= MAX_SOCKET_PATH,
        "socket path too long"
    );
    dir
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
    fn start(dir: &Path, host: &str, listen: &str) -> Self {
        let mut cmd = Command::new(BIN);
        cmd.arg("--dir").arg(dir).arg("--host").arg(host);
        if !listen.is_empty() {
            cmd.arg("--listen").arg(listen);
        }
        // Forward optional RUST_LOG for Zenoh routing trace inspection if set.
        if let Ok(log) = std::env::var("T170_ZENOH_LOG") {
            cmd.env("RUST_LOG", log);
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawning scratch agent-busd");
        let stdin = child.stdin.take().expect("stdin");
        let stdout = child.stdout.take().expect("stdout");
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader.read_line(&mut line).expect("reading ready line");
        let ready: ReadyReply = serde_json::from_str(&line)
            .unwrap_or_else(|e| panic!("parsing ready line {line:?}: {e}"));
        Self {
            child: Some(child),
            stdin: Some(stdin),
            leaf_addr: ready.leaf_addr,
        }
    }
}

impl Drop for TestBusd {
    fn drop(&mut self) {
        self.stdin.take();
        let Some(mut child) = self.child.take() else {
            return;
        };
        let pid = child.id() as libc::pid_t;
        let (tx, rx) = std::sync::mpsc::sync_channel::<()>(1);
        let waiter = std::thread::spawn(move || {
            let _ = child.wait();
            let _ = tx.send(());
        });
        if rx.recv_timeout(Duration::from_secs(5)).is_err() {
            // SAFETY: un-reaped child owned by this test.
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

    fn start(&self, listen: &str) -> TestBusd {
        TestBusd::start(self.dir(), &self.name, listen)
    }

    fn connect(&self) -> Conn {
        connect_local(self.dir(), &self.name).expect("connect_local")
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProxyMode {
    Forward,
    Refuse,
}

struct ProxyState {
    mode: ProxyMode,
    upstream: SocketAddr,
    active_resets: Vec<watch::Sender<bool>>,
}

/// Userspace TCP proxy that severs active connections with TCP RST (`SO_LINGER 0`)
/// and refuses new connects while down, then restores forwarding on demand (or
/// atomically redirects to a new upstream hub address to model an instant hub restart).
struct RstProxy {
    addr: SocketAddr,
    state: Arc<Mutex<ProxyState>>,
    shutdown: CancellationToken,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl RstProxy {
    fn start(upstream: SocketAddr) -> Self {
        let state = Arc::new(Mutex::new(ProxyState {
            mode: ProxyMode::Forward,
            upstream,
            active_resets: Vec::new(),
        }));
        let shutdown = CancellationToken::new();
        let (addr_tx, addr_rx) = std::sync::mpsc::sync_channel::<SocketAddr>(1);

        let st_bg = Arc::clone(&state);
        let sd_bg = shutdown.clone();
        let thread = std::thread::Builder::new()
            .name("t170-rst-proxy".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("proxy runtime");
                rt.block_on(async move {
                    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
                    let _ = addr_tx.send(listener.local_addr().unwrap());
                    let mut tasks = Vec::new();
                    loop {
                        tokio::select! {
                            biased;
                            _ = sd_bg.cancelled() => break,
                            accepted = listener.accept() => {
                                let Ok((mut near, _)) = accepted else {
                                    break;
                                };
                                let (mode, cur_upstream, rst_rx) = {
                                    let mut g = st_bg.lock().unwrap();
                                    let (tx, rx) = watch::channel(false);
                                    if g.mode == ProxyMode::Forward {
                                        g.active_resets.push(tx);
                                    }
                                    (g.mode, g.upstream, rx)
                                };
                                if mode == ProxyMode::Refuse {
                                    set_linger_zero(&near);
                                    drop(near);
                                    continue;
                                }
                                let csd = sd_bg.clone();
                                tasks.push(tokio::spawn(async move {
                                    forward_or_rst(&mut near, cur_upstream, rst_rx, csd).await;
                                }));
                            }
                        }
                    }
                    for t in tasks {
                        let _ = t.await;
                    }
                });
            })
            .expect("spawn proxy");

        let addr = addr_rx.recv().expect("proxy addr");
        Self {
            addr,
            state,
            shutdown,
            thread: Some(thread),
        }
    }

    fn sever_rst(&self) {
        let resets = {
            let mut g = self.state.lock().unwrap();
            g.mode = ProxyMode::Refuse;
            std::mem::take(&mut g.active_resets)
        };
        for tx in resets {
            let _ = tx.send(true);
        }
    }

    fn restore(&self) {
        let mut g = self.state.lock().unwrap();
        g.mode = ProxyMode::Forward;
    }

    /// Atomically redirects new connections to `new_upstream` (staying in `Forward`
    /// mode) and RSTs all currently open connections to the previous upstream.
    fn sever_rst_and_redirect(&self, new_upstream: SocketAddr) {
        let resets = {
            let mut g = self.state.lock().unwrap();
            g.upstream = new_upstream;
            g.mode = ProxyMode::Forward;
            std::mem::take(&mut g.active_resets)
        };
        for tx in resets {
            let _ = tx.send(true);
        }
    }
}

impl Drop for RstProxy {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn set_linger_zero(stream: &TcpStream) {
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    // SAFETY: valid TCP socket fd and linger struct.
    unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            (&raw const linger).cast(),
            std::mem::size_of::<libc::linger>() as libc::socklen_t,
        );
    }
}

async fn forward_or_rst(
    near: &mut TcpStream,
    upstream: SocketAddr,
    mut rst_rx: watch::Receiver<bool>,
    shutdown: CancellationToken,
) {
    let Ok(mut far) = TcpStream::connect(upstream).await else {
        set_linger_zero(near);
        return;
    };
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => {}
        _ = async {
            while !*rst_rx.borrow() {
                if rst_rx.changed().await.is_err() {
                    break;
                }
            }
        } => {
            set_linger_zero(near);
            set_linger_zero(&far);
        }
        _ = tokio::io::copy_bidirectional(near, &mut far) => {
            let _ = far.shutdown().await;
            let _ = near.shutdown().await;
        }
    }
}

fn probe_wake(conn: &Conn, host: &str) {
    let key = subject_local(host, LOCAL_PROBE);
    let body = serde_json::to_vec(&ProbeRequest {
        reason: PROBE_REASON_WAKE.to_string(),
        gone_addrs: Vec::new(),
    })
    .unwrap();
    let _ = conn.request(&key, body, TIMEOUT);
}

fn wait_for_tokens(
    sub: &mut agent_bus::Subscription,
    alive_set: &mut HashSet<String>,
    serves_set: &mut HashSet<String>,
    want_alive: &[&str],
    want_serves: &[&str],
    timeout: Duration,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    let serves_suffix = format!("serves/{OP_STREAM}");
    loop {
        let alive_ok = want_alive.iter().all(|h| alive_set.contains(*h));
        let serves_ok = want_serves.iter().all(|h| serves_set.contains(*h));
        if alive_ok && serves_ok {
            return Ok(());
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(format!(
                "timed out: alive={alive_set:?} (want {want_alive:?}), serves={serves_set:?} (want {want_serves:?})"
            ));
        }
        if let Ok(msg) = sub.next_msg(rem) {
            let del = msg.is_delete();
            let ah = host_of_key(&msg.subject, "alive");
            if !ah.is_empty() {
                if del {
                    alive_set.remove(ah);
                } else {
                    alive_set.insert(ah.to_string());
                }
                continue;
            }
            let sh = host_of_key(&msg.subject, &serves_suffix);
            if !sh.is_empty() {
                if del {
                    serves_set.remove(sh);
                } else {
                    serves_set.insert(sh.to_string());
                }
            }
        }
    }
}

fn wait_for_absent(
    sub: &mut agent_bus::Subscription,
    alive_set: &mut HashSet<String>,
    serves_set: &mut HashSet<String>,
    gone: &[&str],
    timeout: Duration,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    let serves_suffix = format!("serves/{OP_STREAM}");
    loop {
        if gone
            .iter()
            .all(|h| !alive_set.contains(*h) && !serves_set.contains(*h))
        {
            return Ok(());
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(format!(
                "timed out waiting for absent {gone:?}: alive={alive_set:?} serves={serves_set:?}"
            ));
        }
        if let Ok(msg) = sub.next_msg(rem) {
            let del = msg.is_delete();
            let ah = host_of_key(&msg.subject, "alive");
            if !ah.is_empty() {
                if del {
                    alive_set.remove(ah);
                } else {
                    alive_set.insert(ah.to_string());
                }
                continue;
            }
            let sh = host_of_key(&msg.subject, &serves_suffix);
            if !sh.is_empty() {
                if del {
                    serves_set.remove(sh);
                } else {
                    serves_set.insert(sh.to_string());
                }
            }
        }
    }
}

/// Guard test for `vendor/zenoh-trees-recycled-nodeindex.patch` (eclipse-zenoh/zenoh#2874):
/// 1 hub + 3 leaves, sever all 3 leaf proxies with RST, wait event-driven for every host
/// to observe all peers down, restore all 3 proxies and immediately send `probe("wake")`
/// to all 4 hosts.
///
/// Asserts that:
/// 1. Every leaf's live liveliness subscription re-learns `rmux/hub/alive` and
///    `rmux/hub/serves/stream` (and all other leaves).
/// 2. A fresh `alive_now` query on every leaf sees `rmux/hub/alive` and
///    `rmux/hub/serves/stream`.
/// 3. A queryable declared on the hub (`rmux/hub/rpc/status/*`) is still reachable
///    from every leaf after reconnect.
#[test]
fn hub_liveliness_tokens_survive_simultaneous_leaf_reconnect_storm() {
    let hub = ScratchHost::new("hub");
    let leaves = [
        ScratchHost::new("leaf-1"),
        ScratchHost::new("leaf-2"),
        ScratchHost::new("leaf-3"),
    ];
    for leaf in &leaves {
        hub.trust(leaf.bundle(""));
    }

    let _hub_busd = hub.start("127.0.0.1:0");
    let hub_addr: SocketAddr = _hub_busd.leaf_addr.parse().expect("hub leaf_addr");

    let proxies: Vec<RstProxy> = (0..leaves.len())
        .map(|_| RstProxy::start(hub_addr))
        .collect();
    let mut leaf_busds = Vec::new();
    for (leaf, proxy) in leaves.iter().zip(&proxies) {
        leaf.trust(hub.bundle(&format!("tls://{}", proxy.addr)));
        leaf_busds.push(leaf.start(""));
    }

    // Open local client sessions and declare each host's alive + serves/stream tokens
    // (mirroring `agent bus run`), plus a hub RPC queryable to check `queries_tree_change`.
    let hub_conn = hub.connect();
    let _hub_alive = hub_conn
        .declare_alive(&subject_alive("hub"))
        .expect("hub alive");
    let _hub_serves = hub_conn
        .declare_alive(&subject_serves("hub", OP_STREAM))
        .expect("hub serves/stream");
    let _hub_qabl = hub_conn
        .serve("rmux/hub/rpc/status/*", |req| {
            let _ = req.respond(b"pong");
        })
        .expect("hub status queryable");

    let mut leaf_conns = Vec::new();
    let mut _leaf_tokens = Vec::new();
    for leaf in &leaves {
        let c = leaf.connect();
        let t1 = c
            .declare_alive(&subject_alive(&leaf.name))
            .expect("leaf alive");
        let t2 = c
            .declare_alive(&subject_serves(&leaf.name, OP_STREAM))
            .expect("leaf serves/stream");
        leaf_conns.push(c);
        _leaf_tokens.push((t1, t2));
    }

    let keys = [
        SubscribeKey::Alive(subject_alive("*")),
        SubscribeKey::Alive(subject_serves("*", OP_STREAM)),
    ];
    let mut hub_sub = hub_conn.subscribe_keys(&keys).expect("hub sub");
    let mut hub_alive_set = HashSet::new();
    let mut hub_serves_set = HashSet::new();
    let mut leaf_subs: Vec<_> = leaf_conns
        .iter()
        .map(|c| {
            (
                c.subscribe_keys(&keys).expect("leaf sub"),
                HashSet::new(),
                HashSet::new(),
            )
        })
        .collect();

    let all_hosts = ["hub", "leaf-1", "leaf-2", "leaf-3"];
    wait_for_tokens(
        &mut hub_sub,
        &mut hub_alive_set,
        &mut hub_serves_set,
        &all_hosts,
        &all_hosts,
        TIMEOUT,
    )
    .expect("hub initial full mesh");
    for (i, (sub, al, sv)) in leaf_subs.iter_mut().enumerate() {
        wait_for_tokens(sub, al, sv, &all_hosts, &all_hosts, TIMEOUT)
            .unwrap_or_else(|e| panic!("leaf-{} initial full mesh: {e}", i + 1));
    }

    // Run up to 3 storm rounds (stops on first failure) with zero sleeps.
    for round in 1..=3 {
        // 1. Sever all 3 leaf proxies simultaneously with TCP RST.
        for p in &proxies {
            p.sever_rst();
        }

        // 2. Wait event-driven for hub and every leaf to observe peer tokens deleted.
        wait_for_absent(
            &mut hub_sub,
            &mut hub_alive_set,
            &mut hub_serves_set,
            &["leaf-1", "leaf-2", "leaf-3"],
            TIMEOUT,
        )
        .unwrap_or_else(|e| panic!("round {round} hub wait_for_absent: {e}"));
        for (i, (sub, al, sv)) in leaf_subs.iter_mut().enumerate() {
            let peers: Vec<&str> = all_hosts
                .iter()
                .copied()
                .filter(|h| *h != leaves[i].name)
                .collect();
            wait_for_absent(sub, al, sv, &peers, TIMEOUT)
                .unwrap_or_else(|e| panic!("round {round} leaf-{} wait_for_absent: {e}", i + 1));
        }

        // 3. Restore all 3 proxies simultaneously and trigger `probe("wake")` on every host.
        for p in &proxies {
            p.restore();
        }
        std::thread::scope(|sc| {
            let hc = &hub_conn;
            sc.spawn(move || probe_wake(hc, "hub"));
            for (i, lc) in leaf_conns.iter().enumerate() {
                let name = leaves[i].name.as_str();
                sc.spawn(move || probe_wake(lc, name));
            }
        });

        // 4. Hub must see all 3 leaves recover.
        wait_for_tokens(
            &mut hub_sub,
            &mut hub_alive_set,
            &mut hub_serves_set,
            &all_hosts,
            &all_hosts,
            TIMEOUT,
        )
        .unwrap_or_else(|e| panic!("round {round} hub recovery: {e}"));

        // 5. Every leaf's live liveliness subscription AND fresh `alive_now` query must see
        //    `rmux/hub/alive` and `rmux/hub/serves/stream` (plus peer leaves) AND reach hub RPC!
        for (i, (sub, al, sv)) in leaf_subs.iter_mut().enumerate() {
            let lname = &leaves[i].name;
            let sub_res = wait_for_tokens(sub, al, sv, &all_hosts, &all_hosts, TIMEOUT);
            let alive_now = leaf_conns[i].alive_now(&subject_alive("*"), Duration::from_secs(3));
            let serves_now =
                leaf_conns[i].alive_now(&subject_serves("*", OP_STREAM), Duration::from_secs(3));
            let ping_key = format!("rmux/hub/rpc/status/{lname}");
            let ping_res = leaf_conns[i]
                .wait_queryable(&ping_key, Duration::from_secs(3))
                .and_then(|()| leaf_conns[i].request(&ping_key, b"hi", Duration::from_secs(3)));
            assert!(
                sub_res.is_ok(),
                "round {round} {lname} failed to re-learn tokens after simultaneous reconnect:\n  sub_err={}\n  alive_now={alive_now:?}\n  serves_now={serves_now:?}\n  hub_ping_rpc={ping_res:?}",
                sub_res.unwrap_err()
            );
            let alive_now = alive_now
                .unwrap_or_else(|e| panic!("round {round} {lname} fresh alive_now error: {e:#}"));
            let serves_now = serves_now
                .unwrap_or_else(|e| panic!("round {round} {lname} fresh serves_now error: {e:#}"));
            assert!(
                alive_now.iter().any(|k| k == "rmux/hub/alive"),
                "round {round} {lname} fresh alive_now missing rmux/hub/alive: {alive_now:?}"
            );
            assert!(
                serves_now.iter().any(|k| k == "rmux/hub/serves/stream"),
                "round {round} {lname} fresh serves_now missing rmux/hub/serves/stream: {serves_now:?}"
            );
            assert_eq!(
                ping_res.expect("hub ping RPC after reconnect").data,
                b"pong",
                "round {round} {lname} hub RPC failed after reconnect"
            );
        }
    }
}

fn copy_dir_recursive(src: &Path, dst: &Path) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(dst).expect("create dst dir");
    std::fs::set_permissions(dst, std::fs::Permissions::from_mode(0o700)).expect("chmod dst");
    for entry in std::fs::read_dir(src).expect("read_dir") {
        let entry = entry.expect("dir entry");
        let ty = entry.file_type().expect("file_type");
        let to = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_recursive(&entry.path(), &to);
        } else if ty.is_file() {
            std::fs::copy(entry.path(), &to).expect("copy file");
            if let Ok(meta) = entry.metadata() {
                let _ = std::fs::set_permissions(&to, meta.permissions());
            }
        }
    }
}

/// Guard test for the new-ZID hub-restart case (`eclipse-zenoh/zenoh#2874` original case,
/// friction #82): a hub restarts under a new Zenoh ZID (same TLS cert/host) and the leaf
/// sees the old hub drop and the new hub connect within `TREES_COMPUTATION_DELAY_MS` (100 ms).
///
/// Event-gated (zero sleeps):
/// 1. `hub_1` -> `hub_2`: leaf connects to `hub_2`. The instant `hub_2` receives `rmux/leaf/alive`,
///    leaf's `TreesComputationWorker` has just completed `do_compute_trees()` and entered its
///    100 ms sleep window.
/// 2. Immediately redirect the proxy to `hub_3` (new ZID) with TCP RST + `probe("wake")` on leaf:
///    leaf runs `remove_link(hub_2_zid)` and `add_link(hub_3_zid)` inside that 100 ms window,
///    recycling `NodeIndex(1)`.
/// 3. Assert `hub_3` receives `rmux/leaf/alive`, `rmux/leaf/serves/stream` (live sub + fresh
///    `alive_now`), and that a `hub_3 -> leaf` RPC (`rmux/leaf/rpc/status/hub`) answers `pong`.
///
/// Without `vendor/zenoh-trees-recycled-nodeindex.patch`, `hub_3` stays linked to `leaf` yet
/// never receives `leaf`'s tokens or queryables (`hub_3 -> leaf` RPC fails with no responders).
#[test]
fn hub_restart_new_zid_receives_leaf_tokens_and_queryables() {
    let hub1 = ScratchHost::new("hub");
    let leaf = ScratchHost::new("leaf-1");
    hub1.trust(leaf.bundle(""));

    // Clone the exact hub identity + trusted-peers into two additional scratch bus dirs so
    // `hub_2` and `hub_3` present the same pinned hub cert with fresh Zenoh router ZIDs.
    let hub2_dir = tempdir();
    let hub3_dir = tempdir();
    copy_dir_recursive(hub1.dir(), hub2_dir.path());
    copy_dir_recursive(hub1.dir(), hub3_dir.path());

    let _hub1_busd = hub1.start("127.0.0.1:0");
    let hub1_addr: SocketAddr = _hub1_busd.leaf_addr.parse().expect("hub1 addr");
    let _hub2_busd = TestBusd::start(hub2_dir.path(), "hub", "127.0.0.1:0");
    let hub2_addr: SocketAddr = _hub2_busd.leaf_addr.parse().expect("hub2 addr");
    let _hub3_busd = TestBusd::start(hub3_dir.path(), "hub", "127.0.0.1:0");
    let hub3_addr: SocketAddr = _hub3_busd.leaf_addr.parse().expect("hub3 addr");

    let proxy = RstProxy::start(hub1_addr);
    leaf.trust(hub1.bundle(&format!("tls://{}", proxy.addr)));
    let _leaf_busd = leaf.start("");

    let leaf_conn = leaf.connect();
    let _leaf_alive = leaf_conn
        .declare_alive(&subject_alive("leaf-1"))
        .expect("leaf alive");
    let _leaf_serves = leaf_conn
        .declare_alive(&subject_serves("leaf-1", OP_STREAM))
        .expect("leaf serves/stream");
    let _leaf_qabl = leaf_conn
        .serve("rmux/leaf-1/rpc/status/*", |req| {
            let _ = req.respond(b"pong");
        })
        .expect("leaf status queryable");

    let keys = [
        SubscribeKey::Alive(subject_alive("*")),
        SubscribeKey::Alive(subject_serves("*", OP_STREAM)),
    ];

    let mut leaf_sub = leaf_conn.subscribe_keys(&keys).expect("leaf sub");
    let (mut lf_al, mut lf_sv) = (HashSet::new(), HashSet::new());

    // 1. Establish leaf <-> hub_1 and verify hub_1 -> leaf RPC works.
    let hub1_conn = hub1.connect();
    let _hub1_alive = hub1_conn
        .declare_alive(&subject_alive("hub"))
        .expect("hub1 alive");
    let mut hub1_sub = hub1_conn.subscribe_keys(&keys).expect("hub1 sub");
    let (mut h1_al, mut h1_sv) = (HashSet::new(), HashSet::new());
    wait_for_tokens(
        &mut hub1_sub,
        &mut h1_al,
        &mut h1_sv,
        &["leaf-1"],
        &["leaf-1"],
        TIMEOUT,
    )
    .expect("hub1 initial leaf tokens");
    wait_for_tokens(
        &mut leaf_sub,
        &mut lf_al,
        &mut lf_sv,
        &["hub"],
        &[],
        TIMEOUT,
    )
    .expect("leaf initial hub1 token");
    hub1_conn
        .wait_queryable("rmux/leaf-1/rpc/status/hub", TIMEOUT)
        .expect("hub1 sees leaf status queryable");
    let r1 = hub1_conn
        .request("rmux/leaf-1/rpc/status/hub", b"hi", TIMEOUT)
        .expect("hub1 -> leaf RPC");
    assert_eq!(r1.data, b"pong");

    // 2. Prepare hub_2 & hub_3 liveliness subscribers + hub alive tokens before redirecting.
    let hub2_conn = connect_local(hub2_dir.path(), "hub").expect("hub2 connect");
    let _hub2_alive = hub2_conn
        .declare_alive(&subject_alive("hub"))
        .expect("hub2 alive");
    let mut hub2_sub = hub2_conn.subscribe_keys(&keys).expect("hub2 sub");
    let (mut h2_al, mut h2_sv) = (HashSet::new(), HashSet::new());

    let hub3_conn = connect_local(hub3_dir.path(), "hub").expect("hub3 connect");
    let _hub3_alive = hub3_conn
        .declare_alive(&subject_alive("hub"))
        .expect("hub3 alive");
    // Unique to hub_3 (neither hub_1 nor hub_2 declares `rmux/hub/serves/stream`), so
    // seeing it on `leaf_sub` is an exact event gate proving hub_3's own `do_compute_trees()`
    // has finished and populated hub_3's routing directions toward `leaf-1`.
    let _hub3_serves = hub3_conn
        .declare_alive(&subject_serves("hub", OP_STREAM))
        .expect("hub3 serves/stream");
    let mut hub3_sub = hub3_conn.subscribe_keys(&keys).expect("hub3 sub");
    let (mut h3_al, mut h3_sv) = (HashSet::new(), HashSet::new());

    // 3. Swap hub_1 -> hub_2. Waiting until hub_2 receives `rmux/leaf-1/alive` is our
    //    exact event gate proving leaf's `TreesComputationWorker` just ran `do_compute_trees()`
    //    and immediately entered its 100 ms sleep window.
    proxy.sever_rst_and_redirect(hub2_addr);
    probe_wake(&leaf_conn, "leaf-1");
    wait_for_tokens(
        &mut hub2_sub,
        &mut h2_al,
        &mut h2_sv,
        &["leaf-1"],
        &["leaf-1"],
        TIMEOUT,
    )
    .expect("hub2 leaf tokens");

    // 4. Immediately swap hub_2 -> hub_3 (new ZID) while leaf's `TreesComputationWorker` is
    //    sleeping for 100 ms, so leaf runs `remove_link(hub_2)` + `add_link(hub_3)` before
    //    the next `compute_trees()` and recycles `NodeIndex(1)`.
    proxy.sever_rst_and_redirect(hub3_addr);
    probe_wake(&leaf_conn, "leaf-1");

    // 5. Wait event-driven for hub_3's unique `rmux/hub/serves/stream` reaching leaf
    //    (proving hub_3's own trees are computed and the link is up), then assert hub_3
    //    receives leaf's tokens (live sub + fresh `alive_now`) AND hub_3 -> leaf RPC!
    wait_for_tokens(
        &mut leaf_sub,
        &mut lf_al,
        &mut lf_sv,
        &[],
        &["hub"],
        TIMEOUT,
    )
    .expect("leaf sees hub3 serves/stream (proving hub3 trees computed and link is up)");
    let sub_res = wait_for_tokens(
        &mut hub3_sub,
        &mut h3_al,
        &mut h3_sv,
        &["leaf-1"],
        &["leaf-1"],
        TIMEOUT,
    );
    let alive_now = hub3_conn.alive_now(&subject_alive("*"), Duration::from_secs(3));
    let serves_now = hub3_conn.alive_now(&subject_serves("*", OP_STREAM), Duration::from_secs(3));
    let rpc_res = hub3_conn
        .wait_queryable("rmux/leaf-1/rpc/status/hub", Duration::from_secs(3))
        .and_then(|()| {
            hub3_conn.request("rmux/leaf-1/rpc/status/hub", b"hi", Duration::from_secs(3))
        });

    assert!(
        sub_res.is_ok(),
        "new hub (new ZID) failed to receive leaf tokens after fast restart:\n  sub_err={}\n  alive_now={alive_now:?}\n  serves_now={serves_now:?}\n  hub_to_leaf_rpc={rpc_res:?}",
        sub_res.unwrap_err()
    );
    let alive_now = alive_now.unwrap_or_else(|e| panic!("new hub fresh alive_now error: {e:#}"));
    let serves_now = serves_now.unwrap_or_else(|e| panic!("new hub fresh serves_now error: {e:#}"));
    assert!(
        alive_now.iter().any(|k| k == "rmux/leaf-1/alive"),
        "new hub fresh alive_now missing rmux/leaf-1/alive: {alive_now:?}"
    );
    assert!(
        serves_now.iter().any(|k| k == "rmux/leaf-1/serves/stream"),
        "new hub fresh serves_now missing rmux/leaf-1/serves/stream: {serves_now:?}"
    );
    assert_eq!(
        rpc_res
            .expect("new hub -> leaf RPC after fast restart")
            .data,
        b"pong",
        "new hub -> leaf RPC returned unexpected payload"
    );
}
