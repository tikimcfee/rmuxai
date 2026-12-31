//! The Zenoh client (`Conn`, `RpcClient`, `serve_rpc`, events and `wait`) against in-process
//! routers built from `agent_bus::zconfig`, the way agent-busd runs them: no agent-busd needed.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use agent_bus::zconfig::local_locator;
use agent_bus::{
    AgentRef, Conn, Context, PeerBundle, RpcClient, StatusEvent, connect_local, is_no_bus,
    is_no_responders, is_timeout, publish_status, serve_rpc, subject_local, subject_rpc_from,
    subject_status, wait,
};
use zenoh::query::Queryable;
use zenoh::{Session, Wait};

use crate::common::{FakeRpc, RecordedReq, StatusSource, TEST_HOST, wait_opts};
use crate::zrouter::{ZHost, tls_url, wait_linked};

const LINK: Duration = Duration::from_secs(10);

/// A host's router, as agent-busd runs it: listening on the bus dir's socket, answering
/// flushes, with `bus.url` written.
struct LocalBus {
    host: ZHost,
    /// Held: the router runs as long as this does.
    _router: Session,
    _flush: Queryable<()>,
}

impl LocalBus {
    fn start(name: &str) -> Self {
        let host = ZHost::new(name);
        let router = host.router(&[], None);
        Self::finish(host, router)
    }

    fn finish(host: ZHost, router: Session) -> Self {
        let flush = serve_flush(&router, &host.name);
        std::fs::write(host.dir().join("bus.url"), local_locator(host.dir())).unwrap();
        Self {
            host,
            _router: router,
            _flush: flush,
        }
    }

    fn connect(&self) -> Conn {
        connect_local(self.host.dir(), &self.host.name)
            .unwrap_or_else(|e| panic!("connect {}: {e}", self.host.name))
    }
}

/// What agent-busd's flush queryable does: answer at once, empty.
fn serve_flush(router: &Session, host: &str) -> Queryable<()> {
    router
        .declare_queryable(subject_local(host, "flush"))
        .callback(|q| {
            let _ = q.reply(q.key_expr().clone(), Vec::<u8>::new()).wait();
        })
        .wait()
        .unwrap()
}

#[test]
fn test_connect_local_no_bus_is_fast_and_a_live_router_connects() {
    let h = ZHost::new("solo");
    let start = Instant::now();
    assert!(is_no_bus(&connect_local(h.dir(), "solo").unwrap_err()));
    std::fs::write(h.dir().join("bus.url"), local_locator(h.dir())).unwrap();
    assert!(is_no_bus(&connect_local(h.dir(), "solo").unwrap_err()));
    assert!(
        start.elapsed() < Duration::from_millis(200),
        "no-bus took {:?}",
        start.elapsed()
    );

    let router = h.router(&[], None);
    let bus = LocalBus::finish(h, router);
    let start = Instant::now();
    let nc = bus.connect();
    assert!(start.elapsed() < agent_bus::LOCAL_CONNECT_TIMEOUT);
    assert_eq!(nc.host(), "solo");
    assert_eq!(nc.connected_url(), local_locator(bus.host.dir()));
    nc.flush().expect("flush");
    nc.close();
}

#[test]
fn test_request_answered_unserved_dropped_and_timed_out() {
    let bus = LocalBus::start("hub");
    let server = bus.connect();
    let client = bus.connect();

    let _ok = server
        .serve(&subject_rpc_from("hub", "*", "*"), |m| {
            match m.subject.split('/').nth(3).unwrap_or("") {
                "status" => {
                    let _ = m.respond(format!(
                        "ran {}: {}",
                        m.subject,
                        String::from_utf8_lossy(&m.data)
                    ));
                }
                // Holds the query past the caller's deadline, then answers.
                "slow" => {
                    std::thread::sleep(Duration::from_millis(600));
                    let _ = m.respond("late");
                }
                // Dropped unanswered.
                _ => {}
            }
        })
        .unwrap();
    server.flush().unwrap();

    let got = client
        .request(
            &subject_rpc_from("hub", "status", client.caller()),
            "hi",
            Duration::from_secs(2),
        )
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&got.data),
        "ran rmux/hub/rpc/status/hub: hi"
    );
    assert_eq!(got.subject, "rmux/hub/rpc/status/hub");

    for (key, what) in [
        (
            subject_rpc_from("ghost", "list", client.caller()),
            "unserved",
        ),
        (subject_rpc_from("hub", "keys", client.caller()), "dropped"),
    ] {
        let t = Instant::now();
        let err = client
            .request(&key, "", Duration::from_secs(5))
            .unwrap_err();
        assert!(is_no_responders(&err), "{what}: {err:#}");
        assert!(
            t.elapsed() < Duration::from_secs(1),
            "{what} took {:?}",
            t.elapsed()
        );
    }
    let err = client
        .request(
            &subject_rpc_from("ghost", "list", client.caller()),
            "",
            Duration::from_secs(1),
        )
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        r#"no bus answering for host "ghost" (is its bus running and linked, and does it allow "list"?)"#
    );

    let t = Instant::now();
    let err = client
        .request(
            &subject_rpc_from("hub", "slow", client.caller()),
            "",
            Duration::from_millis(200),
        )
        .unwrap_err();
    assert!(is_timeout(&err), "{err:#}");
    let took = t.elapsed();
    assert!(
        took >= Duration::from_millis(200) && took < Duration::from_millis(550),
        "the timeout took {took:?}"
    );
}

#[test]
fn test_publish_subscribe_and_callbacks_run_on_our_threads() {
    let bus = LocalBus::start("hub");
    let a = bus.connect();
    let b = bus.connect();

    let mut sub = b.subscribe(&subject_status("hub", "*")).unwrap();
    let seen = Arc::new(AtomicUsize::new(0));
    let thread_ok = Arc::new(AtomicUsize::new(0));
    let (seen_cl, ok_cl) = (Arc::clone(&seen), Arc::clone(&thread_ok));
    let mut cb = b
        .subscribe_callback(&subject_status("hub", "*"), move |m| {
            assert!(m.subject.starts_with("rmux/hub/agent/"));
            if std::thread::current().name() == Some("agent-bus-callback") {
                ok_cl.fetch_add(1, Ordering::SeqCst);
            }
            seen_cl.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    b.flush().unwrap();
    assert!(sub.try_next().is_none());

    a.publish(&subject_status("hub", "w1"), "one").unwrap();
    a.publish(&subject_status("hub", "w2"), "two").unwrap();
    a.flush().unwrap();
    let m = sub.next_msg(Duration::from_secs(2)).unwrap();
    assert_eq!(
        (m.subject.as_str(), m.data.as_slice()),
        ("rmux/hub/agent/w1/status", &b"one"[..])
    );
    assert!(!m.wants_reply());
    let m = sub.next_msg(Duration::from_secs(2)).unwrap();
    assert_eq!(m.data, b"two");
    let err = sub.next_msg(Duration::from_millis(50)).unwrap_err();
    assert_eq!(format!("{err:#}"), "bus: timeout");

    let end = Instant::now() + Duration::from_secs(2);
    while seen.load(Ordering::SeqCst) < 2 && Instant::now() < end {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(seen.load(Ordering::SeqCst), 2);
    assert_eq!(
        thread_ok.load(Ordering::SeqCst),
        2,
        "a callback ran off our thread"
    );

    cb.unsubscribe().unwrap();
    sub.unsubscribe().unwrap();
    a.publish(&subject_status("hub", "w3"), "three").unwrap();
    a.flush().unwrap();
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        seen.load(Ordering::SeqCst),
        2,
        "a callback ran after unsubscribe"
    );
    assert!(sub.next_msg(Duration::from_millis(10)).is_err());
}

#[test]
fn test_connect_local_reads_a_bus_url_without_the_socket_as_no_bus() {
    let h = ZHost::new("solo");
    // A live router, but bus.url doesn't name its socket.
    let _router = h.router(&[], None);
    std::fs::write(h.dir().join("bus.url"), "tcp/127.0.0.1:7447").unwrap();
    let start = Instant::now();
    let err = connect_local(h.dir(), "solo").unwrap_err();
    assert!(is_no_bus(&err), "{err:#}");
    assert!(
        start.elapsed() < Duration::from_millis(250),
        "{:?}",
        start.elapsed()
    );
}

#[test]
fn test_flush_says_when_the_router_does_not_answer_flushes() {
    let h = ZHost::new("old");
    let _router = h.router(&[], None);
    std::fs::write(h.dir().join("bus.url"), local_locator(h.dir())).unwrap();
    let nc = connect_local(h.dir(), "old").unwrap();
    let err = nc.flush_timeout(Duration::from_secs(2)).unwrap_err();
    assert!(
        format!("{err:#}").contains("doesn't answer flushes on rmux/old/local/flush"),
        "{err:#}"
    );
}

#[test]
fn test_serve_rpc_and_rpc_client_round_trip() {
    let bus = LocalBus::start("hub");
    let server_conn = bus.connect();
    let fake = FakeRpc::new();
    let srv = serve_rpc(&server_conn, "hub", fake.clone(), agent_bus::ALL_OPS).unwrap();

    let client = RpcClient::new(bus.connect(), Duration::from_secs(2));
    let ctx = Context::background();
    let st = client
        .status(&ctx, &AgentRef::new("worker", "hub"))
        .unwrap();
    assert_eq!(st.status, "waiting");
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Status(agent_bus::StatusRequest {
            agent: "worker".into()
        }))
    );

    // The handler's error comes back as the remote's, and a panic as an error reply.
    let err = client
        .status(&ctx, &AgentRef::new("ghost", "hub"))
        .unwrap_err();
    assert_eq!(err.to_string(), r#"agent "ghost" not found"#);
    let err = client
        .status(&ctx, &AgentRef::new("boom", "hub"))
        .unwrap_err();
    assert!(
        err.to_string().contains("internal error in status"),
        "{err:#}"
    );

    // A canceled context ends the call, and the handler sees it.
    let (cctx, cancel) = Context::with_cancel(&Context::background());
    let fake_cl = fake.clone();
    let canceler = std::thread::spawn(move || {
        fake_cl.wait_slow_started();
        cancel.cancel();
    });
    let err = client
        .status(&cctx, &AgentRef::new("slow", "hub"))
        .unwrap_err();
    canceler.join().unwrap();
    assert!(err.to_string().contains("context canceled"), "{err:#}");

    // Stopped, nothing serves the ops: callers hear at once.
    srv.stop();
    let t = Instant::now();
    let err = client
        .status(&ctx, &AgentRef::new("worker", "hub"))
        .unwrap_err();
    assert!(is_no_responders(&err), "{err:#}");
    assert!(t.elapsed() < Duration::from_secs(1));
}

#[test]
fn test_wait_ends_on_a_status_event() {
    let bus = LocalBus::start(TEST_HOST);
    let nc = bus.connect();
    let pub_conn = bus.connect();
    let src = StatusSource::new("processing");
    let src_bg = Arc::clone(&src);
    src.set_on_first(move || {
        std::thread::spawn(move || {
            src_bg.set("idle");
            publish_status(
                &pub_conn,
                &StatusEvent {
                    host: TEST_HOST.into(),
                    agent: "worker".into(),
                    status: "idle".into(),
                    ..Default::default()
                },
            )
            .unwrap();
            pub_conn.flush().unwrap();
        });
    });
    let start = Instant::now();
    let got = wait(
        &Context::background(),
        Some(&nc),
        wait_opts(&src, Duration::from_secs(3600), &["idle"]),
    )
    .expect("wait");
    assert_eq!(got, "idle");
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "{:?}",
        start.elapsed()
    );
}

#[test]
fn test_rpc_across_a_link_and_a_refused_op_is_unanswered_at_once() {
    let hub = ZHost::new("hub");
    let leaf = ZHost::new("laptop");
    let hub_bundles: Vec<PeerBundle> = vec![leaf.bundle("")];
    let hub_router = hub.router(&hub_bundles, Some("127.0.0.1:0"));
    let leaf_router = leaf.router(&[hub.bundle(&tls_url(&hub_router))], None);
    assert!(wait_linked(&leaf_router, 1, LINK));
    let hub_bus = LocalBus::finish(hub, hub_router);
    let leaf_bus = LocalBus::finish(leaf, leaf_router);

    let fake = FakeRpc::new();
    let _srv = serve_rpc(&hub_bus.connect(), "hub", fake.clone(), agent_bus::ALL_OPS).unwrap();
    let client = RpcClient::new(leaf_bus.connect(), Duration::from_secs(3));
    let ctx = Context::background();

    // The queryable takes a moment to cross the new link.
    let end = Instant::now() + LINK;
    let st = loop {
        match client.status(&ctx, &AgentRef::new("worker", "hub")) {
            Ok(st) => break st,
            Err(e) if Instant::now() < end && is_no_responders(&e) => {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(e) => panic!("status across the link: {e:#}"),
        }
    };
    assert_eq!(st.status, "waiting");

    // keys isn't in the hub's remote ops: its list drops the query.
    let t = Instant::now();
    let err = client
        .keys(&ctx, &AgentRef::new("worker", "hub"), "x", "")
        .unwrap_err();
    assert!(is_no_responders(&err), "{err:#}");
    assert!(
        t.elapsed() < Duration::from_secs(1),
        "refused took {:?}",
        t.elapsed()
    );
    assert!(
        !matches!(fake.last(), Some(RecordedReq::Keys(_))),
        "the refused op ran"
    );
}

#[test]
fn test_reload_trust_unanswered_error_and_ok_replies() {
    let bus = LocalBus::start("hub");
    let client = bus.connect();

    // 1. Unanswered => the older-build error (the CLI adds `agent bus restart`).
    let err = client.reload_trust(Duration::from_secs(2)).unwrap_err();
    assert!(
        matches!(err, agent_bus::ReloadTrustError::Unanswered),
        "{err:?}"
    );
    assert_eq!(
        err.to_string(),
        "this host's agent-busd doesn't answer reload_trust (older build)"
    );

    // 1b. No reply in time => a timeout that says busd may still have applied it.
    let held = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let hold = std::sync::Arc::clone(&held);
    let slow_q = bus
        ._router
        .declare_queryable(subject_local("hub", agent_bus::LOCAL_RELOAD_TRUST))
        .callback(move |q| hold.lock().unwrap().push(q))
        .wait()
        .unwrap();
    client.flush().unwrap();
    let err = client.reload_trust(Duration::from_millis(300)).unwrap_err();
    assert!(
        matches!(err, agent_bus::ReloadTrustError::Timeout),
        "{err:?}"
    );
    assert_eq!(
        err.to_string(),
        "bus: reload_trust timed out (agent-busd may still have applied it: agent bus status shows the trusted peers)"
    );
    drop(slow_q);
    held.lock().unwrap().clear();

    // 2. Error reply => `bus: reload_trust: <msg>`.
    let err_q = bus
        ._router
        .declare_queryable(subject_local("hub", agent_bus::LOCAL_RELOAD_TRUST))
        .callback(|q| {
            let _ = q.reply_err("invalid peer bundle").wait();
        })
        .wait()
        .unwrap();
    client.flush().unwrap();
    let err = client.reload_trust(Duration::from_secs(2)).unwrap_err();
    assert!(
        matches!(err, agent_bus::ReloadTrustError::Refused(_)),
        "{err:?}"
    );
    assert_eq!(err.to_string(), "bus: reload_trust: invalid peer bundle");
    drop(err_q);

    // 3. Valid JSON reply => decoded ReloadTrustResponse.
    let want = agent_bus::ReloadTrustResponse {
        trusted: vec!["laptop".into(), "phone".into()],
        one_way: vec!["phone".into()],
        tls_closed: 1,
        dp_closed: 2,
        connect: vec!["tls/hub.lan:7422".into()],
    };
    let payload = serde_json::to_vec(&want).unwrap();
    let _ok_q = bus
        ._router
        .declare_queryable(subject_local("hub", agent_bus::LOCAL_RELOAD_TRUST))
        .callback(move |q| {
            let _ = q.reply(q.key_expr().clone(), payload.clone()).wait();
        })
        .wait()
        .unwrap();
    client.flush().unwrap();
    let got = client.reload_trust(Duration::from_secs(2)).unwrap();
    assert_eq!(got, want);

    // 4. Read-only `local/trusted` queryable: Unanswered, Timeout, and valid JSON reply.
    let err = client.trusted_peers(Duration::from_secs(2)).unwrap_err();
    assert!(
        matches!(err, agent_bus::TrustedPeersError::Unanswered),
        "{err:?}"
    );

    let held_t = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let hold_t = std::sync::Arc::clone(&held_t);
    let slow_t = bus
        ._router
        .declare_queryable(subject_local("hub", agent_bus::LOCAL_TRUSTED))
        .callback(move |q| hold_t.lock().unwrap().push(q))
        .wait()
        .unwrap();
    client.flush().unwrap();
    let err = client
        .trusted_peers(Duration::from_millis(300))
        .unwrap_err();
    assert!(
        matches!(err, agent_bus::TrustedPeersError::Timeout),
        "{err:?}"
    );
    drop(slow_t);
    held_t.lock().unwrap().clear();

    let live = agent_bus::TrustedPeersResponse {
        trusted: vec!["laptop".into(), "phone".into()],
        one_way: vec!["phone".into()],
    };
    let t_payload = serde_json::to_vec(&live).unwrap();
    let _ok_t = bus
        ._router
        .declare_queryable(subject_local("hub", agent_bus::LOCAL_TRUSTED))
        .callback(move |q| {
            let _ = q.reply(q.key_expr().clone(), t_payload.clone()).wait();
        })
        .wait()
        .unwrap();
    client.flush().unwrap();
    assert_eq!(client.trusted_peers(Duration::from_secs(2)).unwrap(), live);
    client.close();
}
