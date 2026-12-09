//! Integration tests for the generic credit-windowed bus byte stream
//! (`agent_bus::stream`): B1 `serves/stream` gating, B2 strict open ordering
//! (including 20-run 2-hop leaf-a -> hub -> leaf-b), B3 liveliness-DELETE
//! teardown, B4 fail-closed `seq` gap & window overflow, B5 credit backpressure
//! with stall isolation and `Priority::DataLow` RPC responsiveness, B6 per-host
//! and per-caller caps, self-dial `local` refusal, and `timeout` code.
//!
//! All tests are deterministic (zero sleeps), hermetic (scratch `agent-busd`
//! routers only), and use short temp dirs respecting macOS's 103-byte sun_path.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use agent_bus::{
    Context, DEFAULT_RPC_TIMEOUT, LinkFeedEvent, LinkSubscription, MAX_STREAMS_PER_CALLER,
    OP_STATUS, OP_STREAM, ResolvedService, RpcClient, STREAM_DIR_C2S, STREAM_DIR_S2C,
    STREAM_WINDOW, ServiceResolver, StreamDialError, StreamDialer, StreamErrorCode, StreamFrame,
    StreamOpenReply, StreamOpenRequest, StreamTarget, StreamTargetConfig, serve_rpc, subject_alive,
    subject_serves, subject_stream_data, subject_stream_open, subject_stream_token,
};

use crate::common::{BusHost, FakeRpc, linked_pair, require_busd};

const TIMEOUT: Duration = Duration::from_secs(10);

type ResolveFn = Box<dyn Fn(&str, &str) -> Result<ResolvedService, StreamDialError> + Send + Sync>;

struct FnResolver {
    f: ResolveFn,
}

impl FnResolver {
    fn new(
        f: impl Fn(&str, &str) -> Result<ResolvedService, StreamDialError> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self { f: Box::new(f) })
    }
}

impl ServiceResolver for FnResolver {
    fn connect(&self, caller: &str, service: &str) -> Result<ResolvedService, StreamDialError> {
        (self.f)(caller, service)
    }
}

fn wait_link_event(
    sub: &LinkSubscription,
    pred: impl Fn(&LinkFeedEvent) -> bool,
    desc: &str,
) -> LinkFeedEvent {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "timed out waiting for link event: {desc}");
        let ev = sub
            .recv_timeout(rem)
            .unwrap_or_else(|e| panic!("waiting for {desc}: {e}"));
        if pred(&ev) {
            return ev;
        }
    }
}

/// Spawns an echo service on the peer end of a `UnixStream::pair()` and returns
/// the socket for `StreamTarget` to bridge.
fn spawn_echo_pair() -> UnixStream {
    let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
    thread::spawn(move || {
        let mut buf = [0u8; 8192];
        loop {
            match svc_end.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if svc_end.write_all(&buf[..n]).is_err() {
                        break;
                    }
                }
            }
        }
    });
    bus_end
}

/// Starts a 3-host hub + 2 leaves scratch cluster (`leaf-a <-> hub <-> leaf-b`).
struct ThreeHostNet {
    _hub_d: agent_bus::Daemon,
    _a_d: agent_bus::Daemon,
    _b_d: agent_bus::Daemon,
    hub: BusHost,
    leaf_a: BusHost,
    leaf_b: BusHost,
}

impl ThreeHostNet {
    fn start() -> Option<Self> {
        let _ = require_busd()?;
        let hub = BusHost::new("hub");
        let leaf_a = BusHost::new("leaf-a");
        let leaf_b = BusHost::new("leaf-b");
        hub.trust(leaf_a.id.public_bundle(""));
        hub.trust(leaf_b.id.public_bundle(""));
        let hub_d = hub.start("127.0.0.1:0", None);
        let url = format!("tls://{}", hub_d.leaf_addr());
        leaf_a.trust(hub.id.public_bundle(&url));
        leaf_b.trust(hub.id.public_bundle(&url));
        let a_d = leaf_a.start("", None);
        let b_d = leaf_b.start("", None);
        // Wait for both leaves to link to hub via an event-driven alive check.
        let hub_c = hub.connect();
        let mut sub = hub_c.follow_alive(&subject_alive("*")).unwrap();
        let a_c = leaf_a.connect();
        let b_c = leaf_b.connect();
        let _a_init = a_c.declare_alive(&subject_alive("leaf-a")).unwrap();
        let _b_init = b_c.declare_alive(&subject_alive("leaf-b")).unwrap();
        let mut seen_a = false;
        let mut seen_b = false;
        let deadline = Instant::now() + TIMEOUT;
        while !(seen_a && seen_b) {
            let rem = deadline.saturating_duration_since(Instant::now());
            assert!(!rem.is_zero(), "timed out waiting for 3-host cluster link");
            let m = sub.next_msg(rem).unwrap();
            if !m.is_delete() {
                if m.subject == subject_alive("leaf-a") {
                    seen_a = true;
                } else if m.subject == subject_alive("leaf-b") {
                    seen_b = true;
                }
            }
        }
        drop(_a_init);
        drop(_b_init);
        drop(sub);
        hub_c.close();
        a_c.close();
        b_c.close();
        Some(Self {
            _hub_d: hub_d,
            _a_d: a_d,
            _b_d: b_d,
            hub,
            leaf_a,
            leaf_b,
        })
    }
}

/// B1 `serves/stream` gating, `watch_links` version bumps, `local` refusal,
/// `no_host`, `not_ready`, and `host_offline`.
#[test]
fn test_serves_stream_gating_and_watch_links_versions() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };

    let dialer = StreamDialer::start(
        "leaf",
        Some(pair.leaf.dir().to_path_buf()),
        pair.leaf.connect(),
        pair.leaf.connect(),
    )
    .unwrap();
    let links = dialer.subscribe_links();
    // Initial snapshot says bus is up.
    assert_eq!(
        links.recv_timeout(TIMEOUT).unwrap(),
        LinkFeedEvent::Bus { up: true }
    );

    // Self-dial refused with `local`, unknown host refused with `no_host`.
    let self_err = dialer.open("leaf", "echo").err().unwrap();
    assert_eq!(self_err.code, StreamErrorCode::Local);
    let ghost_err = dialer.open("ghost", "echo").err().unwrap();
    assert_eq!(ghost_err.code, StreamErrorCode::NoHost);

    // L2: declaring this bus's own `alive` + `serves/stream` tokens must NEVER
    // appear in `watch_links`.
    let _own_alive = pair
        .leaf_conn
        .declare_alive(&subject_alive("leaf"))
        .unwrap();
    let _own_serves = pair
        .leaf_conn
        .declare_alive(&subject_serves("leaf", OP_STREAM))
        .unwrap();
    pair.leaf_conn.flush().unwrap();

    // Hub is trusted (`load_peers`), but offline (`alive` absent) -> `host_offline`.
    let off_err = dialer.open("hub", "echo").err().unwrap();
    assert_eq!(off_err.code, StreamErrorCode::HostOffline);

    // Hub starts `StreamTarget` WITHOUT declaring `serves/stream` yet, and declares `alive`.
    let mut cfg = StreamTargetConfig::new("hub");
    cfg.declare_serves = false;
    let target = StreamTarget::start(
        pair.hub.connect(),
        cfg,
        FnResolver::new(|_caller, svc| {
            if svc != "echo" {
                return Err(StreamDialError::new(
                    StreamErrorCode::NotFound,
                    "unknown service",
                ));
            }
            Ok(ResolvedService {
                stream: spawn_echo_pair(),
                on_close: None,
            })
        }),
    )
    .unwrap();
    let mut hub_alive = pair.hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    pair.hub_conn.flush().unwrap();

    // Wait event-driven until leaf's LinkTracker observes hub's `alive` (no yield_now),
    // and verify dial returns `not_ready` while `serves/stream` is absent and `watch_links`
    // stays quiet (also proving own host `leaf` was never emitted).
    assert!(
        dialer.tracker().wait_host_alive("hub", true, TIMEOUT),
        "timed out waiting for LinkTracker to observe hub alive"
    );
    assert_eq!(
        dialer.open("hub", "echo").err().unwrap().code,
        StreamErrorCode::NotReady
    );
    // `watch_links` must NOT have emitted `up: true` for hub (or for own host `leaf`)!
    assert_eq!(links.try_recv(), None);

    // Now hub declares `serves/stream` -> `watch_links` emits `up: true, ver: 1`.
    target.declare_serves_stream().unwrap();
    let ev = wait_link_event(
        &links,
        |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
        "hub link up after serves/stream",
    );
    assert_eq!(
        ev,
        LinkFeedEvent::Link {
            host: "hub".to_string(),
            up: true,
            reason: None,
            ver: 1,
        }
    );

    // Dialing an unknown service returns `not_found`.
    let nf = dialer.open("hub", "bogus").err().unwrap();
    assert_eq!(nf.code, StreamErrorCode::NotFound);

    // Dialing `echo` now succeeds and transfers bytes cleanly!
    let opened = dialer.open("hub", "echo").unwrap();
    let (mut client_end, bus_end) = UnixStream::pair().unwrap();
    let pump = thread::spawn(move || opened.run_pump(bus_end, Vec::new()));
    client_end.write_all(b"ping-b1\n").unwrap();
    client_end.shutdown(Shutdown::Write).unwrap();
    let mut got = Vec::new();
    client_end.read_to_end(&mut got).unwrap();
    assert_eq!(got, b"ping-b1\n");
    drop(client_end);
    pump.join().unwrap();

    // Undeclaring `serves/stream` while `alive` stays up -> `watch_links` emits
    // `up: false, reason: "not_ready", ver: 2` and dial returns `not_ready`.
    target.undeclare_serves_stream().unwrap();
    let ev = wait_link_event(
        &links,
        |e| matches!(e, LinkFeedEvent::Link { host, up: false, .. } if host == "hub"),
        "hub link down after serves/stream undeclare",
    );
    assert_eq!(
        ev,
        LinkFeedEvent::Link {
            host: "hub".to_string(),
            up: false,
            reason: Some("not_ready".to_string()),
            ver: 2,
        }
    );
    assert_eq!(
        dialer.open("hub", "echo").err().unwrap().code,
        StreamErrorCode::NotReady
    );

    // Dropping `alive` after `serves/stream` already dropped -> Nit 1: emits
    // updated `down` event (`host_offline`, `ver: 3`), and dial returns `host_offline`.
    hub_alive.undeclare().unwrap();
    pair.hub_conn.flush().unwrap();
    let ev = wait_link_event(
        &links,
        |e| matches!(e, LinkFeedEvent::Link { host, up: false, .. } if host == "hub"),
        "hub link down reason upgraded to host_offline after alive DELETE",
    );
    assert_eq!(
        ev,
        LinkFeedEvent::Link {
            host: "hub".to_string(),
            up: false,
            reason: Some("host_offline".to_string()),
            ver: 3,
        }
    );
    assert!(
        dialer.tracker().wait_host_alive("hub", false, TIMEOUT),
        "timed out waiting for LinkTracker to observe hub alive DELETE"
    );
    assert_eq!(
        dialer.open("hub", "echo").err().unwrap().code,
        StreamErrorCode::HostOffline
    );
    // Own host `leaf` must never have appeared at any point.
    while let Some(ev) = links.try_recv() {
        assert!(
            !matches!(&ev, LinkFeedEvent::Link { host, .. } if host == "leaf"),
            "own host must never appear in watch_links: {ev:?}"
        );
    }

    dialer.stop();
    target.stop();
}

/// B5 credit backpressure under a 2 MiB `yes`-style flood, stall isolation of
/// a concurrent healthy stream, bounded userspace buffering, and `Priority::DataLow`
/// keeping RPCs responsive on the same link during the flood.
#[test]
fn test_credit_backpressure_yes_flood_stall_isolation_and_rpc_priority() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };

    // Start an RPC server on hub (`OP_STATUS`) to verify control traffic stays
    // responsive during a stream flood (Priority::Data vs Priority::DataLow).
    let stub = FakeRpc::new();
    let rpc_srv = serve_rpc(&pair.hub.connect(), "hub", stub, &[OP_STATUS]).unwrap();

    // Build a deterministic 2 MiB payload (8x the 256 KiB window).
    const FLOOD_BYTES: usize = 2 * 1024 * 1024;
    let payload = Arc::new(
        (0..FLOOD_BYTES)
            .map(|i| match i % 2 {
                0 => b'y',
                _ => b'\n',
            })
            .collect::<Vec<u8>>(),
    );
    let payload_cl = Arc::clone(&payload);
    let (flood_started_tx, flood_started_rx) = mpsc::channel::<()>();
    let flood_started_tx = Arc::new(Mutex::new(Some(flood_started_tx)));

    let target = StreamTarget::start(
        pair.hub.connect(),
        StreamTargetConfig::new("hub"),
        FnResolver::new(move |_caller, svc| match svc {
            "flood" => {
                let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
                let data = Arc::clone(&payload_cl);
                let tx = flood_started_tx.lock().unwrap().take();
                thread::spawn(move || {
                    if let Some(tx) = tx {
                        let _ = tx.send(());
                    }
                    // Blast all 2 MiB and close cleanly.
                    let _ = svc_end.write_all(&data);
                    let _ = svc_end.shutdown(Shutdown::Write);
                });
                Ok(ResolvedService {
                    stream: bus_end,
                    on_close: None,
                })
            }
            "continuous-flood" => {
                let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
                thread::spawn(move || {
                    let chunk = [b'y'; 32 * 1024];
                    while svc_end.write_all(&chunk).is_ok() {}
                });
                Ok(ResolvedService {
                    stream: bus_end,
                    on_close: None,
                })
            }
            "echo" => Ok(ResolvedService {
                stream: spawn_echo_pair(),
                on_close: None,
            }),
            _ => Err(StreamDialError::new(
                StreamErrorCode::NotFound,
                "unknown service",
            )),
        }),
    )
    .unwrap();
    let _hub_alive = pair.hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    pair.hub_conn.flush().unwrap();

    let dialer = StreamDialer::start(
        "leaf",
        Some(pair.leaf.dir().to_path_buf()),
        pair.leaf.connect(),
        pair.leaf.connect(),
    )
    .unwrap();
    let links = dialer.subscribe_links();
    wait_link_event(
        &links,
        |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
        "hub ready",
    );

    // 1. Open flood stream and intentionally DO NOT read from `flood_client` yet (stalled viewer!).
    let opened_flood = dialer.open("hub", "flood").unwrap();
    let (mut flood_client, flood_bus) = UnixStream::pair().unwrap();
    let flood_pump = thread::spawn(move || opened_flood.run_pump(flood_bus, Vec::new()));
    flood_started_rx.recv_timeout(TIMEOUT).unwrap();

    // 2. While `flood_client` is stalled, open a sibling healthy stream and verify
    //    it echoes immediately (B5 stall isolation!).
    let opened_echo = dialer.open("hub", "echo").unwrap();
    let (mut echo_client, echo_bus) = UnixStream::pair().unwrap();
    let echo_pump = thread::spawn(move || opened_echo.run_pump(echo_bus, Vec::new()));
    for i in 0..5 {
        let msg = format!("healthy-{i}\n");
        echo_client.write_all(msg.as_bytes()).unwrap();
        let mut resp = vec![0u8; msg.len()];
        echo_client.read_exact(&mut resp).unwrap();
        assert_eq!(resp, msg.as_bytes());
    }

    // 3. Verify bounded userspace buffering (<= STREAM_WINDOW) while stalled.
    #[cfg(feature = "test-seams")]
    assert!(
        dialer.tracker().max_buffered_bytes() <= STREAM_WINDOW as usize,
        "caller buffered {} > {STREAM_WINDOW}",
        dialer.tracker().max_buffered_bytes()
    );

    // 4. Unstall `flood_client` and drain all 2 MiB; verify exact bytes + EOF!
    let mut received = Vec::with_capacity(FLOOD_BYTES);
    flood_client.read_to_end(&mut received).unwrap();
    assert_eq!(received.len(), payload.len());
    assert_eq!(received, *payload);

    // 5. Now start a continuously drained flood (`DATA` + `WIN` actively flowing
    //    across the link, not stopped by credit) and issue `OP_STATUS` RPCs over
    //    the SAME bus link while bytes are actively transferring!
    let opened_flow = dialer.open("hub", "continuous-flood").unwrap();
    let (mut flow_client, flow_bus) = UnixStream::pair().unwrap();
    let flow_pump = thread::spawn(move || opened_flow.run_pump(flow_bus, Vec::new()));
    let flow_bytes = Arc::new(AtomicUsize::new(0));
    let flow_stop = Arc::new(AtomicBool::new(false));
    let (flowing_tx, flowing_rx) = mpsc::channel::<()>();
    let flow_bytes_r = Arc::clone(&flow_bytes);
    let flow_stop_r = Arc::clone(&flow_stop);
    let flow_reader = thread::spawn(move || {
        let mut buf = [0u8; 32 * 1024];
        let mut signaled = false;
        while !flow_stop_r.load(Ordering::Acquire) {
            match flow_client.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let total = flow_bytes_r.fetch_add(n, Ordering::AcqRel) + n;
                    if !signaled && total >= STREAM_WINDOW as usize * 2 {
                        signaled = true;
                        let _ = flowing_tx.send(());
                    }
                }
            }
        }
        drop(flow_client);
    });
    // Wait until >= 512 KiB (2 full windows) have already flowed across the bus.
    flowing_rx
        .recv_timeout(TIMEOUT)
        .expect("continuous flood should be actively flowing");

    let rpc_client = RpcClient::new(pair.leaf.connect(), DEFAULT_RPC_TIMEOUT);
    let before_flow = flow_bytes.load(Ordering::Acquire);
    let mut rpc_count = 0usize;
    let rpc_deadline = Instant::now() + TIMEOUT;
    while rpc_count < 5 || flow_bytes.load(Ordering::Acquire) == before_flow {
        assert!(
            Instant::now() < rpc_deadline,
            "flood stopped flowing during RPCs (rpcs={rpc_count}, bytes={})",
            flow_bytes.load(Ordering::Acquire)
        );
        let t0 = Instant::now();
        let resp = rpc_client
            .status(
                &Context::background(),
                &agent_bus::AgentRef::new("worker", "hub"),
            )
            .unwrap();
        assert_eq!(resp.status, "waiting");
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "RPC delayed during active stream flood: {:?}",
            t0.elapsed()
        );
        rpc_count += 1;
    }
    assert!(
        flow_bytes.load(Ordering::Acquire) > before_flow,
        "bytes must actively flow while RPCs are executing"
    );
    flow_stop.store(true, Ordering::Release);
    flow_reader.join().unwrap();
    flow_pump.join().unwrap();

    // Cleanly close both streams and join pump threads.
    drop(flood_client);
    drop(echo_client);
    flood_pump.join().unwrap();
    echo_pump.join().unwrap();
    dialer.stop();
    target.stop();
    rpc_srv.stop();
}

/// B3 EOF in both directions on:
/// 1. remote service final bytes + close (`ERROR restart` delivered before EOF),
/// 2. per-stream liveliness token `rmux/<caller>/stream/<id>` DELETE,
/// 3. host `rmux/<host>/alive` DELETE.
#[test]
fn test_eof_on_final_flush_token_delete_and_alive_delete() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };

    let (close_tx, close_rx) = mpsc::channel::<String>();
    let (svc_socks_tx, svc_socks_rx) = mpsc::channel::<UnixStream>();
    let close_tx = Arc::new(Mutex::new(close_tx));
    let svc_socks_tx = Arc::new(Mutex::new(svc_socks_tx));

    let target = StreamTarget::start(
        pair.hub.connect(),
        StreamTargetConfig::new("hub"),
        FnResolver::new(move |_caller, svc| {
            let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
            let ctx = close_tx.lock().unwrap().clone();
            match svc {
                "restart" => {
                    thread::spawn(move || {
                        let _ = svc_end.write_all(b"ERROR restart\n");
                        drop(svc_end);
                    });
                }
                "hold" => {
                    svc_socks_tx.lock().unwrap().send(svc_end).unwrap();
                }
                _ => {
                    return Err(StreamDialError::new(StreamErrorCode::NotFound, "unknown"));
                }
            }
            Ok(ResolvedService {
                stream: bus_end,
                on_close: Some(Box::new(move |why, _dur| {
                    let _ = ctx.send(why.to_string());
                })),
            })
        }),
    )
    .unwrap();
    let mut hub_alive = pair.hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    let mut leaf_alive = pair
        .leaf_conn
        .declare_alive(&subject_alive("leaf"))
        .unwrap();
    pair.hub_conn.flush().unwrap();
    pair.leaf_conn.flush().unwrap();

    let dialer = StreamDialer::start(
        "leaf",
        Some(pair.leaf.dir().to_path_buf()),
        pair.leaf.connect(),
        pair.leaf.connect(),
    )
    .unwrap();
    let links = dialer.subscribe_links();
    wait_link_event(
        &links,
        |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
        "hub ready",
    );

    // 1. Remote sends final bytes (`ERROR restart\n`) and closes -> caller receives
    //    exact final bytes followed by clean EOF, and pump exits cleanly even before
    //    caller drops `client_end`!
    {
        let opened = dialer.open("hub", "restart").unwrap();
        let (mut client_end, bus_end) = UnixStream::pair().unwrap();
        let pump = thread::spawn(move || opened.run_pump(bus_end, Vec::new()));
        let mut out = Vec::new();
        client_end.read_to_end(&mut out).unwrap();
        assert_eq!(out, b"ERROR restart\n");
        let pump_why = pump.join().unwrap();
        assert_eq!(pump_why, "remote_eof");
        drop(client_end);
        let _ = close_rx.recv_timeout(TIMEOUT).unwrap();
    }

    // 2. Per-stream liveliness token `rmux/leaf/stream/<id>` DELETE closes target
    //    socket immediately (tested with a raw caller holding its own token so no
    //    special test seam is required).
    {
        let raw_leaf = pair.leaf.connect();
        let sid = "tokdeltest000001";
        let s2c_key = subject_stream_data("hub", "leaf", sid, STREAM_DIR_S2C);
        let _s2c_sub = raw_leaf.subscribe(&s2c_key).unwrap();
        let mut tok = raw_leaf
            .declare_alive(&subject_stream_token("leaf", sid))
            .unwrap();
        raw_leaf.flush().unwrap();

        let req = serde_json::to_vec(&StreamOpenRequest {
            service: "hold".to_string(),
            stream_id: sid.to_string(),
            init_window: STREAM_WINDOW,
        })
        .unwrap();
        let rep_msg = raw_leaf
            .request(&subject_stream_open("hub", "leaf"), req, TIMEOUT)
            .unwrap();
        let rep: StreamOpenReply = serde_json::from_slice(&rep_msg.data).unwrap();
        assert!(rep.ok, "open failed: {rep:?}");

        let mut svc_sock = svc_socks_rx.recv_timeout(TIMEOUT).unwrap();
        // Undeclare stream token -> target closes `svc_sock` immediately!
        tok.undeclare().unwrap();
        raw_leaf.flush().unwrap();
        let mut buf = [0u8; 16];
        assert_eq!(
            svc_sock.read(&mut buf).unwrap(),
            0,
            "expected EOF on token DELETE"
        );
        let why = close_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(why, "token_delete");
        raw_leaf.close();
    }

    // 3. Host `alive` DELETE closes streams in BOTH directions!
    {
        let opened = dialer.open("hub", "hold").unwrap();
        let (mut client_end, bus_end) = UnixStream::pair().unwrap();
        let pump = thread::spawn(move || opened.run_pump(bus_end, Vec::new()));
        let mut svc_sock = svc_socks_rx.recv_timeout(TIMEOUT).unwrap();

        // Confirm stream is live both ways before dropping `alive`.
        client_end.write_all(b"hi").unwrap();
        let mut two = [0u8; 2];
        svc_sock.read_exact(&mut two).unwrap();
        assert_eq!(&two, b"hi");

        // Undeclare BOTH hosts' `alive` tokens (hub -> closes caller; leaf -> closes target).
        hub_alive.undeclare().unwrap();
        leaf_alive.undeclare().unwrap();
        pair.hub_conn.flush().unwrap();
        pair.leaf_conn.flush().unwrap();

        let mut buf = [0u8; 16];
        assert_eq!(
            client_end.read(&mut buf).unwrap(),
            0,
            "caller expected EOF on hub alive DELETE"
        );
        assert_eq!(
            svc_sock.read(&mut buf).unwrap(),
            0,
            "target expected EOF on leaf alive DELETE"
        );
        assert_eq!(pump.join().unwrap(), "alive_delete");
        assert_eq!(close_rx.recv_timeout(TIMEOUT).unwrap(), "alive_delete");
    }

    dialer.stop();
    target.stop();
}

/// B4 `seq` gap and window overflow trigger immediate fail-closed EOF without
/// delivering post-gap bytes.
#[test]
fn test_seq_gap_and_window_overflow_fail_closed() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };

    let (close_tx, close_rx) = mpsc::channel::<String>();
    let (svc_tx, svc_rx) = mpsc::channel::<UnixStream>();
    let close_tx = Arc::new(Mutex::new(close_tx));
    let svc_tx = Arc::new(Mutex::new(svc_tx));

    let mut cfg = StreamTargetConfig::new("hub");
    cfg.window = 4096; // Small window so overflow test is crisp.
    let target = StreamTarget::start(
        pair.hub.connect(),
        cfg,
        FnResolver::new(move |_caller, _svc| {
            let (bus_end, svc_end) = UnixStream::pair().unwrap();
            let ctx = close_tx.lock().unwrap().clone();
            svc_tx.lock().unwrap().send(svc_end).unwrap();
            Ok(ResolvedService {
                stream: bus_end,
                on_close: Some(Box::new(move |why, _dur| {
                    let _ = ctx.send(why.to_string());
                })),
            })
        }),
    )
    .unwrap();
    let _hub_alive = pair.hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    pair.hub_conn.flush().unwrap();

    // Case 1: seq gap (seq=1 delivered, seq=3 skipped seq=2 -> immediate EOF without seq=3 bytes).
    {
        let raw_leaf = pair.leaf.connect();
        let sid = "seqgaptest000001";
        let s2c_key = subject_stream_data("hub", "leaf", sid, STREAM_DIR_S2C);
        let c2s_key = subject_stream_data("hub", "leaf", sid, STREAM_DIR_C2S);
        let mut s2c_sub = raw_leaf.subscribe(&s2c_key).unwrap();
        let _tok = raw_leaf
            .declare_alive(&subject_stream_token("leaf", sid))
            .unwrap();
        raw_leaf.flush().unwrap();

        let req = serde_json::to_vec(&StreamOpenRequest {
            service: "svc".to_string(),
            stream_id: sid.to_string(),
            init_window: 4096,
        })
        .unwrap();
        let rep_msg = raw_leaf
            .request(&subject_stream_open("hub", "leaf"), req, TIMEOUT)
            .unwrap();
        let rep: StreamOpenReply = serde_json::from_slice(&rep_msg.data).unwrap();
        assert!(rep.ok);
        raw_leaf.wait_matching(&c2s_key, TIMEOUT).unwrap();

        let mut svc_sock = svc_rx.recv_timeout(TIMEOUT).unwrap();

        // Publish seq=1 ("good"), wait for it on svc_sock, then skip seq=2 and publish seq=3 ("bad").
        raw_leaf
            .publish(&c2s_key, StreamFrame::encode_data(1, b"good").unwrap())
            .unwrap();
        let mut four = [0u8; 4];
        svc_sock.read_exact(&mut four).unwrap();
        assert_eq!(&four, b"good");

        raw_leaf
            .publish(&c2s_key, StreamFrame::encode_data(3, b"bad!").unwrap())
            .unwrap();
        raw_leaf.flush().unwrap();

        let mut rest = Vec::new();
        svc_sock.read_to_end(&mut rest).unwrap();
        assert!(
            rest.is_empty(),
            "post-gap bytes must never be delivered, got {rest:?}"
        );
        assert_eq!(close_rx.recv_timeout(TIMEOUT).unwrap(), "seq_gap");
        // Round 2 B + M2: draining `b"good"` emits a drain-to-empty `WIN(4)`,
        // followed by `0x04 RST` on target fail-closed exit.
        let mut saw_rst = false;
        let mut saw_win4 = false;
        for _ in 0..4 {
            let msg = s2c_sub.next_msg(TIMEOUT).unwrap();
            match StreamFrame::decode(&msg.data).unwrap() {
                StreamFrame::Win { acked_total } => {
                    assert_eq!(acked_total, 4);
                    saw_win4 = true;
                }
                StreamFrame::Rst => {
                    saw_rst = true;
                    break;
                }
                other => panic!("unexpected s2c frame on seq_gap: {other:?}"),
            }
        }
        assert!(saw_win4, "expected drain-to-empty WIN(4) after seq=1");
        assert!(saw_rst, "expected 0x04 RST after seq_gap");
        raw_leaf.close();
    }

    // Case 2: malformed frame -> immediate fail-closed EOF (`malformed_frame`) + `RST`.
    {
        let raw_leaf = pair.leaf.connect();
        let sid = "malformed0000001";
        let s2c_key = subject_stream_data("hub", "leaf", sid, STREAM_DIR_S2C);
        let c2s_key = subject_stream_data("hub", "leaf", sid, STREAM_DIR_C2S);
        let mut s2c_sub = raw_leaf.subscribe(&s2c_key).unwrap();
        let _tok = raw_leaf
            .declare_alive(&subject_stream_token("leaf", sid))
            .unwrap();
        raw_leaf.flush().unwrap();

        let req = serde_json::to_vec(&StreamOpenRequest {
            service: "svc".to_string(),
            stream_id: sid.to_string(),
            init_window: 4096,
        })
        .unwrap();
        let rep_msg = raw_leaf
            .request(&subject_stream_open("hub", "leaf"), req, TIMEOUT)
            .unwrap();
        let rep: StreamOpenReply = serde_json::from_slice(&rep_msg.data).unwrap();
        assert!(rep.ok);
        raw_leaf.wait_matching(&c2s_key, TIMEOUT).unwrap();

        let mut svc_sock = svc_rx.recv_timeout(TIMEOUT).unwrap();
        raw_leaf.publish(&c2s_key, vec![0xff, 0x00]).unwrap();
        raw_leaf.flush().unwrap();
        let mut rest = Vec::new();
        svc_sock.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty());
        assert_eq!(close_rx.recv_timeout(TIMEOUT).unwrap(), "malformed_frame");
        let rst_msg = s2c_sub.next_msg(TIMEOUT).unwrap();
        assert_eq!(
            StreamFrame::decode(&rst_msg.data).unwrap(),
            StreamFrame::Rst
        );
        raw_leaf.close();
    }

    // Case 3: window overflow (> 4096 bytes sent without waiting for WIN while target
    // socket buffer is full) -> immediate fail-closed EOF (`window_overflow`) + `RST`.
    {
        let raw_leaf = pair.leaf.connect();
        let sid = "winoverflow00001";
        let s2c_key = subject_stream_data("hub", "leaf", sid, STREAM_DIR_S2C);
        let c2s_key = subject_stream_data("hub", "leaf", sid, STREAM_DIR_C2S);
        let mut s2c_sub = raw_leaf.subscribe(&s2c_key).unwrap();
        let _tok = raw_leaf
            .declare_alive(&subject_stream_token("leaf", sid))
            .unwrap();
        raw_leaf.flush().unwrap();

        let req = serde_json::to_vec(&StreamOpenRequest {
            service: "svc".to_string(),
            stream_id: sid.to_string(),
            init_window: 4096,
        })
        .unwrap();
        let rep_msg = raw_leaf
            .request(&subject_stream_open("hub", "leaf"), req, TIMEOUT)
            .unwrap();
        let rep: StreamOpenReply = serde_json::from_slice(&rep_msg.data).unwrap();
        assert!(rep.ok);
        raw_leaf.wait_matching(&c2s_key, TIMEOUT).unwrap();

        let _stalled_svc = svc_rx.recv_timeout(TIMEOUT).unwrap();
        // Send a single 4097-byte DATA chunk (> target's 4096-byte window):
        // triggers `window_overflow` deterministically on frame 1 regardless of kernel SO_SNDBUF!
        raw_leaf
            .publish(
                &c2s_key,
                StreamFrame::encode_data(1, &vec![b'z'; 4097]).unwrap(),
            )
            .unwrap();
        raw_leaf.flush().unwrap();
        assert_eq!(close_rx.recv_timeout(TIMEOUT).unwrap(), "window_overflow");
        let rst_msg = s2c_sub.next_msg(TIMEOUT).unwrap();
        assert_eq!(
            StreamFrame::decode(&rst_msg.data).unwrap(),
            StreamFrame::Rst
        );
        raw_leaf.close();
    }

    target.stop();
}

/// B6 per-caller (16) and per-host caps enforced atomically, and slots freed on close.
#[test]
fn test_caps_per_caller_and_per_host() {
    let Some(net) = ThreeHostNet::start() else {
        return;
    };

    // Configure host cap = 20 and default per-caller cap = 16 so 2 leaves prove BOTH:
    // - leaf-a hits the exact default 16/caller cap on its 17th open;
    // - leaf-b opens 4 more to reach total = 20 and hits the host cap on its 5th open.
    let mut cfg = StreamTargetConfig::new("hub");
    cfg.max_streams_per_caller = MAX_STREAMS_PER_CALLER; // 16
    cfg.max_streams_per_host = MAX_STREAMS_PER_CALLER + 4; // 20
    let (closed_tx, closed_rx) = mpsc::channel::<()>();
    let closed_tx = Arc::new(Mutex::new(closed_tx));

    let target = StreamTarget::start(
        net.hub.connect(),
        cfg,
        FnResolver::new(move |_caller, _svc| {
            let (bus_end, svc_end) = UnixStream::pair().unwrap();
            // Keep svc_end alive in a tiny reader thread until closed.
            thread::spawn(move || {
                let mut s = svc_end;
                let mut b = [0u8; 64];
                while let Ok(n) = s.read(&mut b) {
                    if n == 0 {
                        break;
                    }
                }
            });
            let tx = closed_tx.lock().unwrap().clone();
            Ok(ResolvedService {
                stream: bus_end,
                on_close: Some(Box::new(move |_, _| {
                    let _ = tx.send(());
                })),
            })
        }),
    )
    .unwrap();
    let hub_conn = net.hub.connect();
    let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    hub_conn.flush().unwrap();

    let dialer_a = StreamDialer::start(
        "leaf-a",
        Some(net.leaf_a.dir().to_path_buf()),
        net.leaf_a.connect(),
        net.leaf_a.connect(),
    )
    .unwrap();
    let dialer_b = StreamDialer::start(
        "leaf-b",
        Some(net.leaf_b.dir().to_path_buf()),
        net.leaf_b.connect(),
        net.leaf_b.connect(),
    )
    .unwrap();
    let links_a = dialer_a.subscribe_links();
    let links_b = dialer_b.subscribe_links();
    wait_link_event(
        &links_a,
        |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
        "leaf-a sees hub ready",
    );
    wait_link_event(
        &links_b,
        |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
        "leaf-b sees hub ready",
    );

    // 1. leaf-a opens 16 streams (exact MAX_STREAMS_PER_CALLER); 17th returns TooMany.
    let mut held_a = Vec::new();
    for _ in 0..MAX_STREAMS_PER_CALLER {
        let opened = dialer_a.open("hub", "hold").unwrap();
        let (client_end, bus_end) = UnixStream::pair().unwrap();
        let t = thread::spawn(move || opened.run_pump(bus_end, Vec::new()));
        held_a.push((client_end, t));
    }
    let err_caller = dialer_a.open("hub", "hold").err().unwrap();
    assert_eq!(err_caller.code, StreamErrorCode::TooMany);

    // 2. leaf-b opens 4 streams (reaching host cap = 20); 5th returns TooMany.
    let mut held_b = Vec::new();
    for _ in 0..4 {
        let opened = dialer_b.open("hub", "hold").unwrap();
        let (client_end, bus_end) = UnixStream::pair().unwrap();
        let t = thread::spawn(move || opened.run_pump(bus_end, Vec::new()));
        held_b.push((client_end, t));
    }
    let (total, by_caller) = target.counts();
    assert_eq!(total, 20);
    assert_eq!(by_caller.get("leaf-a"), Some(&16));
    assert_eq!(by_caller.get("leaf-b"), Some(&4));

    let err_host = dialer_b.open("hub", "hold").err().unwrap();
    assert_eq!(err_host.code, StreamErrorCode::TooMany);

    // 3. Closing one stream from leaf-a frees both a caller slot and a host slot.
    let (sock0, pump0) = held_a.pop().unwrap();
    drop(sock0);
    pump0.join().unwrap();
    closed_rx.recv_timeout(TIMEOUT).unwrap();

    let extra = dialer_b.open("hub", "hold").unwrap();
    drop(extra);
    closed_rx.recv_timeout(TIMEOUT).unwrap();

    for (s, t) in held_a.into_iter().chain(held_b) {
        drop(s);
        t.join().unwrap();
    }
    dialer_a.stop();
    dialer_b.stop();
    target.stop();
}

/// Two-hop open (`leaf-a -> hub -> leaf-b`) repeated 20 times: caller writes
/// `HELLO\n` the instant `open()` returns `Ok`, and target always receives it
/// and replies `WELCOME\n` with zero `seq` gap or lost first frame (B2 proof).
#[test]
fn test_two_hop_open_20_runs_no_lost_first_frame() {
    let Some(net) = ThreeHostNet::start() else {
        return;
    };

    let target_b = StreamTarget::start(
        net.leaf_b.connect(),
        StreamTargetConfig::new("leaf-b"),
        FnResolver::new(|caller, svc| {
            assert_eq!(caller, "leaf-a");
            assert_eq!(svc, "proto-hello");
            let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
            thread::spawn(move || {
                let mut hello = [0u8; 6];
                svc_end
                    .read_exact(&mut hello)
                    .expect("target must receive first HELLO frame without loss");
                assert_eq!(&hello, b"HELLO\n");
                svc_end.write_all(b"WELCOME\n").unwrap();
                let _ = svc_end.shutdown(Shutdown::Write);
            });
            Ok(ResolvedService {
                stream: bus_end,
                on_close: None,
            })
        }),
    )
    .unwrap();
    let b_conn = net.leaf_b.connect();
    let _b_alive = b_conn.declare_alive(&subject_alive("leaf-b")).unwrap();
    b_conn.flush().unwrap();

    let dialer_a = StreamDialer::start(
        "leaf-a",
        Some(net.leaf_a.dir().to_path_buf()),
        net.leaf_a.connect(),
        net.leaf_a.connect(),
    )
    .unwrap();
    let links_a = dialer_a.subscribe_links();
    wait_link_event(
        &links_a,
        |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "leaf-b"),
        "leaf-a sees leaf-b ready over hub",
    );

    for run in 0..20 {
        let opened = dialer_a
            .open("leaf-b", "proto-hello")
            .unwrap_or_else(|e| panic!("2-hop run {run}: open failed: {e}"));
        let (mut client_end, bus_end) = UnixStream::pair().unwrap();
        // Write HELLO immediately as soon as open returns ok!
        client_end.write_all(b"HELLO\n").unwrap();
        let pump = thread::spawn(move || opened.run_pump(bus_end, Vec::new()));
        let mut welcome = Vec::new();
        client_end.read_to_end(&mut welcome).unwrap();
        assert_eq!(
            welcome, b"WELCOME\n",
            "2-hop run {run}: lost or corrupted WELCOME"
        );
        drop(client_end);
        let why = pump.join().unwrap();
        assert!(
            matches!(why, "eof" | "remote_eof" | "local_close"),
            "2-hop run {run}: unexpected close reason {why}"
        );
    }

    dialer_a.stop();
    target_b.stop();
}

/// A one-shot dial that times out while the link stays up returns the distinct
/// `timeout` code (not `host_offline` or `refused`).
#[test]
fn test_dial_timeout_returns_timeout_code() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };

    // Hold open queries without replying, while advertising both `alive` and `serves/stream`.
    let held: Arc<Mutex<Vec<agent_bus::Msg>>> = Arc::new(Mutex::new(Vec::new()));
    let held_cl = Arc::clone(&held);
    let _silent_open = pair
        .hub_conn
        .serve(
            &agent_bus::subject_stream_open_any_caller("hub"),
            move |m| {
                held_cl.lock().unwrap().push(m);
            },
        )
        .unwrap();
    let _hub_alive = pair.hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    let _hub_serves = pair
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_STREAM))
        .unwrap();
    pair.hub_conn.flush().unwrap();

    let dialer = StreamDialer::start_with_options(
        "leaf",
        Some(pair.leaf.dir().to_path_buf()),
        STREAM_WINDOW,
        Duration::from_millis(250),
        pair.leaf.connect(),
        pair.leaf.connect(),
    )
    .unwrap();
    let links = dialer.subscribe_links();
    wait_link_event(
        &links,
        |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
        "hub ready",
    );

    let err = dialer.open("hub", "silent").err().unwrap();
    assert_eq!(err.code, StreamErrorCode::Timeout, "got {err}");

    held.lock().unwrap().clear();
    dialer.stop();
}

/// Verifies `CongestionControl::Block` pump thread exits cleanly on abort
/// (`alive` DELETE / shutdown) even while actively flooding into a stalled peer.
#[test]
fn test_aborted_flood_pump_exits_cleanly() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };

    let (svc_tx, svc_rx) = mpsc::channel::<UnixStream>();
    let svc_tx = Arc::new(Mutex::new(svc_tx));
    let target = StreamTarget::start(
        pair.hub.connect(),
        StreamTargetConfig::new("hub"),
        FnResolver::new(move |_caller, _svc| {
            let (bus_end, svc_end) = UnixStream::pair().unwrap();
            svc_tx.lock().unwrap().send(svc_end).unwrap();
            Ok(ResolvedService {
                stream: bus_end,
                on_close: None,
            })
        }),
    )
    .unwrap();
    let mut hub_alive = pair.hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    pair.hub_conn.flush().unwrap();

    let dialer = StreamDialer::start(
        "leaf",
        Some(pair.leaf.dir().to_path_buf()),
        pair.leaf.connect(),
        pair.leaf.connect(),
    )
    .unwrap();
    let links = dialer.subscribe_links();
    wait_link_event(
        &links,
        |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
        "hub ready",
    );

    let opened = dialer.open("hub", "stall").unwrap();
    let (mut client_end, bus_end) = UnixStream::pair().unwrap();
    let pump = thread::spawn(move || opened.run_pump(bus_end, Vec::new()));
    let _stalled_svc = svc_rx.recv_timeout(TIMEOUT).unwrap();

    // Continuously push bytes from caller into a completely stalled target until write fails.
    let writer = thread::spawn(move || {
        let chunk = [b'x'; 32 * 1024];
        while client_end.write_all(&chunk).is_ok() {}
    });

    // Drop hub's alive token -> caller pump must unblock and exit promptly!
    hub_alive.undeclare().unwrap();
    pair.hub_conn.flush().unwrap();

    let why = pump.join().unwrap();
    assert_eq!(why, "alive_delete");
    writer.join().unwrap();
    dialer.stop();
    target.stop();
}

/// M2: a corrupted c2s frame causing a target fail-closed exit (`malformed_frame`)
/// must send `0x04 RST` so the real caller's local socket immediately sees EOF
/// instead of hanging.
#[test]
fn test_target_fail_closed_sends_rst_and_closes_caller_socket() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };

    let (close_tx, close_rx) = mpsc::channel::<String>();
    let (svc_tx, svc_rx) = mpsc::channel::<UnixStream>();
    let close_tx = Arc::new(Mutex::new(close_tx));
    let svc_tx = Arc::new(Mutex::new(svc_tx));

    let target = StreamTarget::start(
        pair.hub.connect(),
        StreamTargetConfig::new("hub"),
        FnResolver::new(move |_caller, _svc| {
            let (bus_end, svc_end) = UnixStream::pair().unwrap();
            let ctx = close_tx.lock().unwrap().clone();
            svc_tx.lock().unwrap().send(svc_end).unwrap();
            Ok(ResolvedService {
                stream: bus_end,
                on_close: Some(Box::new(move |why, _dur| {
                    let _ = ctx.send(why.to_string());
                })),
            })
        }),
    )
    .unwrap();
    let _hub_alive = pair.hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    pair.hub_conn.flush().unwrap();

    let dialer = StreamDialer::start(
        "leaf",
        Some(pair.leaf.dir().to_path_buf()),
        pair.leaf.connect(),
        pair.leaf.connect(),
    )
    .unwrap();
    let links = dialer.subscribe_links();
    wait_link_event(
        &links,
        |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
        "hub ready",
    );

    let opened = dialer.open("hub", "hold").unwrap();
    let sid = opened.stream_id().to_string();
    let (mut client_end, bus_end) = UnixStream::pair().unwrap();
    let pump = thread::spawn(move || opened.run_pump(bus_end, Vec::new()));
    let mut svc_sock = svc_rx.recv_timeout(TIMEOUT).unwrap();

    // Confirm data flows before injecting a corrupted c2s frame.
    client_end.write_all(b"hi").unwrap();
    let mut two = [0u8; 2];
    svc_sock.read_exact(&mut two).unwrap();
    assert_eq!(&two, b"hi");

    // Set read timeout BEFORE injecting the corrupt frame (on macOS,
    // `set_read_timeout` returns EINVAL once the peer has closed the socket).
    client_end.set_read_timeout(Some(TIMEOUT)).unwrap();

    // Inject a malformed c2s frame on the open stream's c2s subject.
    let injector = pair.leaf.connect();
    let c2s_key = subject_stream_data("hub", "leaf", &sid, STREAM_DIR_C2S);
    injector.publish(&c2s_key, vec![0xfe, 0x00]).unwrap();
    injector.flush().unwrap();
    injector.close();

    // Caller's local socket MUST get immediate EOF (not hang), and both sides
    // report the exact reasons (`remote_rst` on caller, `malformed_frame` on target).
    let mut buf = [0u8; 16];
    assert_eq!(
        client_end.read(&mut buf).unwrap(),
        0,
        "caller local socket must receive EOF on target fail-closed RST"
    );
    assert_eq!(pump.join().unwrap(), "remote_rst");
    assert_eq!(close_rx.recv_timeout(TIMEOUT).unwrap(), "malformed_frame");

    dialer.stop();
    target.stop();
}

/// L6: an early caller stream-token DELETE before the open query arrives must
/// reject the open query cleanly without invoking the resolver, even after
/// heavy unrelated token churn from another caller host.
#[test]
fn test_early_token_delete_rejected_despite_mesh_churn() {
    let Some(net) = ThreeHostNet::start() else {
        return;
    };

    let resolver_calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = Arc::clone(&resolver_calls);
    let (close_tx, close_rx) = mpsc::channel::<String>();
    let close_tx = Arc::new(Mutex::new(close_tx));

    let target = StreamTarget::start(
        net.hub.connect(),
        StreamTargetConfig::new("hub"),
        FnResolver::new(move |_caller, svc| {
            if svc == "early-check" {
                calls_cb.fetch_add(1, Ordering::SeqCst);
            }
            let (bus_end, svc_end) = UnixStream::pair().unwrap();
            thread::spawn(move || {
                let mut s = svc_end;
                let mut b = [0u8; 64];
                while let Ok(n) = s.read(&mut b) {
                    if n == 0 {
                        break;
                    }
                }
            });
            let ctx = close_tx.lock().unwrap().clone();
            Ok(ResolvedService {
                stream: bus_end,
                on_close: Some(Box::new(move |why, _| {
                    let _ = ctx.send(why.to_string());
                })),
            })
        }),
    )
    .unwrap();

    let raw_a = net.leaf_a.connect();
    let raw_b = net.leaf_b.connect();

    // 1. leaf-a declares and immediately undeclares its stream token BEFORE
    //    sending the open query (simulating early DELETE racing open).
    let early_sid = "earlydel00000001";
    let mut early_tok = raw_a
        .declare_alive(&subject_stream_token("leaf-a", early_sid))
        .unwrap();
    raw_a.flush().unwrap();
    early_tok.undeclare().unwrap();
    raw_a.flush().unwrap();

    // 2. leaf-b churns 80 stream tokens (more than one caller's 64-entry ring)
    //    to prove unrelated mesh churn cannot evict leaf-a's deleted token.
    for i in 0..80 {
        let churn_sid = format!("churn{i:06}");
        let mut tok = raw_b
            .declare_alive(&subject_stream_token("leaf-b", &churn_sid))
            .unwrap();
        raw_b.flush().unwrap();
        tok.undeclare().unwrap();
    }
    raw_b.flush().unwrap();

    // 3. Deterministic FIFO barriers on both leaves: open and token-DELETE one
    //    tiny barrier stream on leaf-a and one on leaf-b so hub's watcher thread
    //    has definitely processed both leaf-a's early DELETE and all 80 churn
    //    DELETEs before leaf-a sends its stale open query.
    for (host, conn, sid) in [
        ("leaf-a", &raw_a, "barriera00000001"),
        ("leaf-b", &raw_b, "barrierb00000001"),
    ] {
        let s2c_key = subject_stream_data("hub", host, sid, STREAM_DIR_S2C);
        let _s2c_sub = conn.subscribe(&s2c_key).unwrap();
        let mut tok = conn
            .declare_alive(&subject_stream_token(host, sid))
            .unwrap();
        conn.flush().unwrap();
        let req = serde_json::to_vec(&StreamOpenRequest {
            service: "barrier".to_string(),
            stream_id: sid.to_string(),
            init_window: STREAM_WINDOW,
        })
        .unwrap();
        let rep_msg = conn
            .request(&subject_stream_open("hub", host), req, TIMEOUT)
            .unwrap();
        let rep: StreamOpenReply = serde_json::from_slice(&rep_msg.data).unwrap();
        assert!(rep.ok, "barrier open failed for {host}: {rep:?}");
        tok.undeclare().unwrap();
        conn.flush().unwrap();
        assert_eq!(close_rx.recv_timeout(TIMEOUT).unwrap(), "token_delete");
    }

    // 4. leaf-a now sends the stale open query for `early_sid`: target must
    //    reject it with `host_offline` and NEVER invoke the resolver.
    let stale_req = serde_json::to_vec(&StreamOpenRequest {
        service: "early-check".to_string(),
        stream_id: early_sid.to_string(),
        init_window: STREAM_WINDOW,
    })
    .unwrap();
    let rep_msg = raw_a
        .request(&subject_stream_open("hub", "leaf-a"), stale_req, TIMEOUT)
        .unwrap();
    let rep: StreamOpenReply = serde_json::from_slice(&rep_msg.data).unwrap();
    assert!(!rep.ok, "stale open after early DELETE must be rejected");
    assert_eq!(rep.code, StreamErrorCode::HostOffline.as_str());
    assert_eq!(
        resolver_calls.load(Ordering::SeqCst),
        0,
        "resolver must not be called for an early-deleted stream token"
    );

    raw_a.close();
    raw_b.close();
    target.stop();
}

/// Round 2 A (full 2-bus E2E): service writes its final bytes (`ERROR restart\n`)
/// and closes while the caller streams c2s continuously. Target must treat write
/// EPIPE/ECONNRESET as service close, drain unread bytes to EOF + FIN without
/// sending RST, and caller receives the exact final bytes + EOF (not `remote_rst`).
#[test]
fn test_target_write_epipe_drains_final_bytes_over_bus() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };

    let mut expected = vec![b'R'; 4000];
    expected.extend_from_slice(b"ERROR restart\n");
    let expected_svc = Arc::new(expected.clone());
    let (close_tx, close_rx) = mpsc::channel::<String>();
    let close_tx = Arc::new(Mutex::new(close_tx));

    let target = StreamTarget::start(
        pair.hub.connect(),
        StreamTargetConfig::new("hub"),
        FnResolver::new(move |_caller, _svc| {
            let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
            let payload = Arc::clone(&expected_svc);
            thread::spawn(move || {
                let mut one = [0u8; 1];
                if svc_end.read_exact(&mut one).is_ok() {
                    let _ = svc_end.write_all(&payload);
                }
                drop(svc_end);
            });
            let ctx = close_tx.lock().unwrap().clone();
            Ok(ResolvedService {
                stream: bus_end,
                on_close: Some(Box::new(move |why, _| {
                    let _ = ctx.send(why.to_string());
                })),
            })
        }),
    )
    .unwrap();
    let _hub_alive = pair.hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    pair.hub_conn.flush().unwrap();

    let dialer = StreamDialer::start(
        "leaf",
        Some(pair.leaf.dir().to_path_buf()),
        pair.leaf.connect(),
        pair.leaf.connect(),
    )
    .unwrap();
    let links = dialer.subscribe_links();
    wait_link_event(
        &links,
        |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
        "hub ready",
    );

    let opened = dialer.open("hub", "restart-while-typing").unwrap();
    let (mut client_rd, bus_end) = UnixStream::pair().unwrap();
    client_rd.set_read_timeout(Some(TIMEOUT)).unwrap();
    let mut client_wr = client_rd.try_clone().unwrap();
    let pump = thread::spawn(move || opened.run_pump(bus_end, Vec::new()));

    let stop_wr = Arc::new(AtomicBool::new(false));
    let stop_wr_bg = Arc::clone(&stop_wr);
    let wr_th = thread::spawn(move || {
        let chunk = [b'k'; 4096];
        while !stop_wr_bg.load(Ordering::Acquire) {
            if client_wr.write_all(&chunk).is_err() {
                break;
            }
        }
    });

    let mut got = Vec::new();
    client_rd.read_to_end(&mut got).unwrap();
    stop_wr.store(true, Ordering::Release);
    drop(client_rd);

    wr_th.join().unwrap();
    let c_why = pump.join().unwrap();
    let t_why = close_rx.recv_timeout(TIMEOUT).unwrap();

    assert_eq!(got, expected, "caller lost service final bytes over bus");
    assert_ne!(c_why, "remote_rst");
    assert_eq!(t_why, "local_close");

    dialer.stop();
    target.stop();
}

/// Round 3 (1) (full 2-bus E2E):
/// 1. With `RST` delivered, `StreamTarget::stop()` closes the caller at once
///    (`remote_rst`) even while `alive` remains live.
/// 2. With `RST` suppressed, target subscriber departure (`is_peer_gone`) alone
///    does not close the caller; the caller closes immediately when the
///    liveliness `alive` `DELETE` arrives (`alive_delete`).
#[cfg(feature = "test-seams")]
#[test]
fn test_target_stop_sends_rst_and_suppressed_rst_closes_on_alive_delete() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };

    let (svc_tx, svc_rx) = mpsc::channel::<UnixStream>();
    let svc_tx = Arc::new(Mutex::new(svc_tx));
    let make_target = |tx: Arc<Mutex<mpsc::Sender<UnixStream>>>| {
        StreamTarget::start(
            pair.hub.connect(),
            StreamTargetConfig::new("hub"),
            FnResolver::new(move |_caller, _svc| {
                let (bus_end, svc_end) = UnixStream::pair().unwrap();
                tx.lock().unwrap().send(svc_end).unwrap();
                Ok(ResolvedService {
                    stream: bus_end,
                    on_close: None,
                })
            }),
        )
        .unwrap()
    };

    let mut hub_alive = pair.hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    pair.hub_conn.flush().unwrap();

    let dialer = StreamDialer::start(
        "leaf",
        Some(pair.leaf.dir().to_path_buf()),
        pair.leaf.connect(),
        pair.leaf.connect(),
    )
    .unwrap();
    let links = dialer.subscribe_links();

    // 1. With RST delivered, `StreamTarget::stop()` closes caller immediately.
    {
        let target = make_target(Arc::clone(&svc_tx));
        wait_link_event(
            &links,
            |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
            "hub ready for delivered RST test",
        );

        let opened = dialer.open("hub", "hold").unwrap();
        let (mut client_end, bus_end) = UnixStream::pair().unwrap();
        client_end.set_read_timeout(Some(TIMEOUT)).unwrap();
        let pump = thread::spawn(move || opened.run_pump(bus_end, Vec::new()));
        let mut svc_sock = svc_rx.recv_timeout(TIMEOUT).unwrap();

        client_end.write_all(b"hi").unwrap();
        let mut two = [0u8; 2];
        svc_sock.read_exact(&mut two).unwrap();
        assert_eq!(&two, b"hi");

        target.stop();

        let mut buf = [0u8; 16];
        assert_eq!(
            client_end.read(&mut buf).unwrap(),
            0,
            "caller must get immediate EOF when target stop sends RST"
        );
        assert_eq!(pump.join().unwrap(), "remote_rst");
    }

    // 2. With RST suppressed, target stop drops its subscriber without RST;
    //    caller closes immediately when `alive` DELETE fires.
    {
        let target = make_target(Arc::clone(&svc_tx));
        wait_link_event(
            &links,
            |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
            "hub ready for suppressed RST test",
        );

        let opened = dialer.open("hub", "hold").unwrap();
        let (mut client_end, bus_end) = UnixStream::pair().unwrap();
        client_end.set_read_timeout(Some(TIMEOUT)).unwrap();
        let pump = thread::spawn(move || opened.run_pump(bus_end, Vec::new()));
        let mut svc_sock = svc_rx.recv_timeout(TIMEOUT).unwrap();

        client_end.write_all(b"hi").unwrap();
        let mut two = [0u8; 2];
        svc_sock.read_exact(&mut two).unwrap();
        assert_eq!(&two, b"hi");

        target.set_suppress_rst(true);
        target.stop();
        pair.hub_conn.flush().unwrap();

        // Wait until `serves/stream` undeclare from `target.stop()` propagates
        // across the hub (the target's pump and inbound subscriber are already
        // dropped before `target.stop()` returns); the caller must stay open
        // without RST or DELETE.
        wait_link_event(
            &links,
            |e| matches!(e, LinkFeedEvent::Link { host, up: false, .. } if host == "hub"),
            "hub serves/stream down after target stop",
        );
        assert!(
            !pump.is_finished(),
            "target subscriber departure alone must not close the caller without RST or DELETE"
        );

        // Transport teardown surfaces via `alive` DELETE -> caller gets EOF immediately.
        hub_alive.undeclare().unwrap();
        pair.hub_conn.flush().unwrap();

        let mut buf = [0u8; 16];
        assert_eq!(
            client_end.read(&mut buf).unwrap(),
            0,
            "caller must get EOF on alive DELETE when RST was suppressed"
        );
        assert_eq!(pump.join().unwrap(), "alive_delete");
    }

    dialer.stop();
}

type SharedTcpWriter = Arc<Mutex<Option<TcpStream>>>;
type SharedTcpWriters = Arc<Mutex<Vec<SharedTcpWriter>>>;

fn rst_close_tcp(sock: TcpStream) {
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    // SAFETY: valid SO_LINGER struct on an open socket fd.
    unsafe {
        libc::setsockopt(
            std::os::fd::AsRawFd::as_raw_fd(&sock),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            (&raw const linger).cast(),
            std::mem::size_of::<libc::linger>() as libc::socklen_t,
        );
    }
    drop(sock);
}

struct HalfOpenProxy {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    half_open: Arc<AtomicBool>,
    peer_sockets: Arc<Mutex<Vec<TcpStream>>>,
    client_writers: SharedTcpWriters,
    threads: Vec<thread::JoinHandle<()>>,
}

impl HalfOpenProxy {
    fn start(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let half_open = Arc::new(AtomicBool::new(false));
        let peer_sockets: Arc<Mutex<Vec<TcpStream>>> = Arc::default();
        let client_writers: SharedTcpWriters = Arc::default();

        let stop_cl = Arc::clone(&stop);
        let ho_cl = Arc::clone(&half_open);
        let ps_cl = Arc::clone(&peer_sockets);
        let cw_cl = Arc::clone(&client_writers);
        let accept_t = thread::spawn(move || {
            let mut inner = Vec::new();
            while !stop_cl.load(Ordering::SeqCst) {
                let mut pfd = libc::pollfd {
                    fd: std::os::fd::AsRawFd::as_raw_fd(&listener),
                    events: libc::POLLIN,
                    revents: 0,
                };
                // SAFETY: valid pollfd on open listener socket.
                let rc = unsafe { libc::poll(&mut pfd, 1, 25) };
                if rc <= 0 {
                    continue;
                }
                let Ok((client, _)) = listener.accept() else {
                    continue;
                };
                if ho_cl.load(Ordering::SeqCst) {
                    drop(client);
                    continue;
                }
                let Ok(server) = TcpStream::connect(target) else {
                    continue;
                };
                // On macOS/BSD, accept() inherits O_NONBLOCK from the listener.
                let _ = client.set_nonblocking(false);
                let _ = client.set_nodelay(true);
                let _ = server.set_nodelay(true);
                if let Ok(s_clone) = server.try_clone() {
                    ps_cl.lock().unwrap().push(s_clone);
                }
                let (mut c_rd, c_wr_raw) = (client.try_clone().unwrap(), client);
                let c_wr = Arc::new(Mutex::new(Some(c_wr_raw)));
                cw_cl.lock().unwrap().push(Arc::clone(&c_wr));
                let (mut s_rd, mut s_wr) = (server.try_clone().unwrap(), server);
                let ho1 = Arc::clone(&ho_cl);
                let ho2 = Arc::clone(&ho_cl);
                let c_wr_rd = Arc::clone(&c_wr);
                inner.push(thread::spawn(move || {
                    let mut buf = [0u8; 8192];
                    loop {
                        match c_rd.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if ho1.load(Ordering::SeqCst) {
                                    c_wr_rd.lock().unwrap().take();
                                    rst_close_tcp(c_rd);
                                    break;
                                }
                                if s_wr.write_all(&buf[..n]).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    let _ = s_wr.shutdown(Shutdown::Both);
                }));
                inner.push(thread::spawn(move || {
                    let mut buf = [0u8; 8192];
                    loop {
                        match s_rd.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if ho2.load(Ordering::SeqCst) {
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
            }
            for t in inner {
                let _ = t.join();
            }
        });
        Self {
            addr,
            stop,
            half_open,
            peer_sockets,
            client_writers,
            threads: vec![accept_t],
        }
    }

    fn sever_half_open(&self) {
        self.half_open.store(true, Ordering::SeqCst);
        for cw in self.client_writers.lock().unwrap().iter() {
            cw.lock().unwrap().take();
        }
        let peers = std::mem::take(&mut *self.peer_sockets.lock().unwrap());
        for s in peers {
            let _ = s.shutdown(Shutdown::Both);
        }
    }

    fn restore(&self) {
        self.half_open.store(false, Ordering::SeqCst);
    }
}

impl Drop for HalfOpenProxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.sever_half_open();
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

struct LongLeaseBusd {
    child: Option<Child>,
    _stdin: Option<ChildStdin>,
    leaf_addr: String,
}

impl LongLeaseBusd {
    fn start(busd: &Path, dir: &Path, host: &str, listen: &str) -> Self {
        let mut cmd = Command::new(busd);
        cmd.arg("--dir")
            .arg(dir)
            .arg("--host")
            .arg(host)
            .arg("--lease-ms")
            .arg("3600000")
            .arg("--keep-alive")
            .arg("1");
        if !listen.is_empty() {
            cmd.arg("--listen").arg(listen);
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawning long-lease agent-busd");
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().unwrap();
        let mut line = String::new();
        BufReader::new(stdout).read_line(&mut line).unwrap();
        let ready: serde_json::Value = serde_json::from_str(&line).unwrap();
        Self {
            child: Some(child),
            _stdin: stdin,
            leaf_addr: ready["leaf_addr"].as_str().unwrap_or("").to_string(),
        }
    }
}

impl Drop for LongLeaseBusd {
    fn drop(&mut self) {
        self._stdin.take();
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

/// L8 + Round 2 E + Round 3 (2): `probe("wake")` and `probe("network")` tag
/// armed per-host down reasons with a probe generation cleared via a FIFO
/// session-thread barrier once the local `probe` + `alive` flush complete, so:
/// 1. A DELETE *after* a healthy probe returns always reports `"host_offline"`
///    (probe reasons never outlive their probe).
/// 2. `probe("wake")` (with concurrent `probe("manual")`) and `probe("network")`
///    surface a half-open link despite a 1-hour Zenoh lease, reporting
///    `"waking"` / `"network_changed"` if the RST lands before the local
///    barrier or `"host_offline"` if it arrives asynchronously after.
///    (Deterministic synchronous generation arming/consumption/isolation is
///    covered by `link_state_probe_generations_and_not_ready_upgrade`.)
#[test]
fn test_probe_wake_and_network_down_reasons() {
    let Some(busd) = require_busd() else {
        return;
    };

    let hub = BusHost::new("hub");
    let leaf = BusHost::new("leaf");
    hub.trust(leaf.id.public_bundle(""));
    let _hub_d = LongLeaseBusd::start(&busd, hub.dir(), "hub", "127.0.0.1:0");
    let hub_addr: SocketAddr = _hub_d.leaf_addr.parse().unwrap();
    let proxy = HalfOpenProxy::start(hub_addr);
    leaf.trust(hub.id.public_bundle(&format!("tls://{}", proxy.addr)));
    let _leaf_d = LongLeaseBusd::start(&busd, leaf.dir(), "leaf", "");

    let hub_conn = hub.connect();
    let target = StreamTarget::start(
        hub.connect(),
        StreamTargetConfig::new("hub"),
        FnResolver::new(|_, _| {
            Ok(ResolvedService {
                stream: spawn_echo_pair(),
                on_close: None,
            })
        }),
    )
    .unwrap();
    let mut hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    hub_conn.flush().unwrap();

    let dialer = StreamDialer::start(
        "leaf",
        Some(leaf.dir().to_path_buf()),
        leaf.connect(),
        leaf.connect(),
    )
    .unwrap();
    let links = dialer.subscribe_links();
    wait_link_event(
        &links,
        |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
        "hub initially up through HalfOpenProxy",
    );

    // Invalid probe reason returns `bad_request`.
    let bad = dialer.tracker().probe("bogus").err().unwrap();
    assert_eq!(bad.code, StreamErrorCode::BadRequest);

    // 1. Healthy `probe("wake")` returns and its FIFO barrier clears the
    //    generation: a subsequent unrelated `alive` DELETE must report
    //    `"host_offline"` (never a stale `"waking"`).
    dialer.tracker().probe("wake").unwrap();
    hub_alive.undeclare().unwrap();
    hub_conn.flush().unwrap();
    let ev = wait_link_event(
        &links,
        |e| matches!(e, LinkFeedEvent::Link { host, up: false, .. } if host == "hub"),
        "hub down after healthy probe returned must be host_offline",
    );
    assert!(
        matches!(&ev, LinkFeedEvent::Link { reason: Some(r), .. } if r == "host_offline"),
        "probe reason must not outlive probe; got {ev:?}"
    );

    // Bring hub back up before severing the proxy half-open.
    let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    hub_conn.flush().unwrap();
    wait_link_event(
        &links,
        |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
        "hub back up before wake half-open test",
    );

    // 2. Sever proxy half-open; `probe("wake")` (with concurrent `probe("manual")`)
    //    surfaces the dead link despite the 1-hour Zenoh lease -> emits down
    //    with `"waking"` (if RST arrived before barrier) or `"host_offline"`
    //    (if RST arrived asynchronously after the local barrier).
    proxy.sever_half_open();
    let t_wake = Arc::clone(dialer.tracker());
    let t_manual = Arc::clone(dialer.tracker());
    let h_wake = thread::spawn(move || t_wake.probe("wake").unwrap());
    let h_manual = thread::spawn(move || t_manual.probe("manual").unwrap());
    h_wake.join().unwrap();
    h_manual.join().unwrap();

    let ev = wait_link_event(
        &links,
        |e| {
            matches!(
                e,
                LinkFeedEvent::Link {
                    host,
                    up: false,
                    reason,
                    ..
                } if host == "hub" && reason.as_deref() != Some("not_ready")
            )
        },
        "hub down caused by wake probe on half-open link",
    );
    assert!(
        matches!(
            &ev,
            LinkFeedEvent::Link {
                reason: Some(r),
                ..
            } if r == "waking" || r == "host_offline"
        ),
        "expected waking or host_offline down reason on probe-caused DELETE, got {ev:?}"
    );

    // 3. Restore proxy, wake connect-retry backoff via manual probe so link
    //    recovers, sever half-open again, and run `probe("network")` -> emits
    //    down with `"network_changed"` or `"host_offline"`.
    proxy.restore();
    dialer.tracker().probe("manual").unwrap();
    wait_link_event(
        &links,
        |e| matches!(e, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
        "hub recovered after proxy restore",
    );

    proxy.sever_half_open();
    dialer.tracker().probe("network").unwrap();
    let ev = wait_link_event(
        &links,
        |e| {
            matches!(
                e,
                LinkFeedEvent::Link {
                    host,
                    up: false,
                    reason,
                    ..
                } if host == "hub" && reason.as_deref() != Some("not_ready")
            )
        },
        "hub down caused by network probe on half-open link",
    );
    assert!(
        matches!(
            &ev,
            LinkFeedEvent::Link {
                reason: Some(r),
                ..
            } if r == "network_changed" || r == "host_offline"
        ),
        "expected network_changed or host_offline down reason on probe-caused DELETE, got {ev:?}"
    );

    dialer.stop();
    target.stop();
    hub_conn.close();
}

/// M1 (full live-bus E2E): `StreamDialer::stop()` / `LinkTracker::stop()`
/// notifies `state_cv` so a `probe("wake")` parked in its barrier wait exits
/// promptly with `BusDown` instead of stalling up to `open_timeout` (60 s).
#[cfg(feature = "test-seams")]
#[test]
fn test_stop_wakes_parked_probe_promptly() {
    let Some(busd) = require_busd() else {
        return;
    };
    let leaf = BusHost::new("leaf");
    let _leaf_d = agent_bus::start_daemon(agent_bus::DaemonConfig {
        dir: leaf.dir().to_path_buf(),
        host: "leaf".to_string(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();

    let dialer = StreamDialer::start_with_options(
        "leaf",
        Some(leaf.dir().to_path_buf()),
        STREAM_WINDOW,
        Duration::from_secs(60),
        leaf.connect(),
        leaf.connect(),
    )
    .unwrap();
    let tracker = Arc::clone(dialer.tracker());
    tracker.set_drop_probe_barrier(true);

    let (parked_tx, parked_rx) = mpsc::channel::<()>();
    let fired = Arc::new(AtomicBool::new(false));
    let fired_cl = Arc::clone(&fired);
    tracker.set_on_barrier_wait(Some(Arc::new(move || {
        if !fired_cl.swap(true, Ordering::SeqCst) {
            let _ = parked_tx.send(());
        }
    })));

    let (done_tx, done_rx) = mpsc::channel();
    let t_bg = Arc::clone(&tracker);
    let handle = thread::spawn(move || {
        let res = t_bg.probe("wake");
        let _ = done_tx.send(res);
    });

    parked_rx.recv_timeout(TIMEOUT).unwrap();
    dialer.stop();

    let res = done_rx
        .recv_timeout(TIMEOUT)
        .expect("probe parked in barrier must wake promptly on stop");
    handle.join().unwrap();
    let err = res.expect_err("probe interrupted by stop must return BusDown");
    assert_eq!(err.code, StreamErrorCode::BusDown);
}

/// L1 (full 2-bus E2E): when a remote target replies with a link-wait code
/// (`bus_down`, `host_offline`, `not_ready`) while the caller's `LinkTracker`
/// gate still shows the host alive and advertising `serves/stream`,
/// `LinkTracker::open` clamps the error to `Refused` (preserving the message)
/// so callers fail loud instead of parking on a `watch_links` transition that
/// will not arrive.
#[test]
fn test_open_clamps_remote_link_wait_reply_to_refused_while_gate_up() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };
    let hub_alive = pair.hub.connect();
    let _hub_alive_tok = hub_alive.declare_alive(&subject_alive("hub")).unwrap();
    hub_alive.flush().unwrap();

    let resolver = FnResolver::new(|_caller, service| match service {
        "bus-down" => Err(StreamDialError::new(
            StreamErrorCode::BusDown,
            "remote target stopping",
        )),
        "host-offline" => Err(StreamDialError::new(
            StreamErrorCode::HostOffline,
            "caller stream token already closed",
        )),
        "not-ready" => Err(StreamDialError::new(
            StreamErrorCode::NotReady,
            "remote handler not ready",
        )),
        _ => Err(StreamDialError::new(
            StreamErrorCode::NotFound,
            "unknown service",
        )),
    });
    let target =
        StreamTarget::start(pair.hub.connect(), StreamTargetConfig::new("hub"), resolver).unwrap();

    let dialer = StreamDialer::start(
        "leaf",
        Some(pair.leaf.dir().to_path_buf()),
        pair.leaf.connect(),
        pair.leaf.connect(),
    )
    .unwrap();
    let sub = dialer.subscribe_links();
    wait_link_event(
        &sub,
        |ev| matches!(ev, LinkFeedEvent::Link { host, up: true, .. } if host == "hub"),
        "hub link up",
    );

    for (svc, want_msg) in [
        ("bus-down", "remote target stopping"),
        ("host-offline", "caller stream token already closed"),
        ("not-ready", "remote handler not ready"),
    ] {
        let err = dialer
            .open("hub", svc)
            .err()
            .expect("remote link-wait reply must fail open");
        assert_eq!(
            err.code,
            StreamErrorCode::Refused,
            "service={svc}: link-wait code while gate is up must clamp to Refused (got {err})"
        );
        assert_eq!(err.message, want_msg);
    }

    // Non-link-wait error codes still pass through untouched.
    let err = dialer.open("hub", "other").err().unwrap();
    assert_eq!(err.code, StreamErrorCode::NotFound);
    assert_eq!(err.message, "unknown service");

    drop(sub);
    dialer.stop();
    target.stop();
    hub_alive.close();
}
