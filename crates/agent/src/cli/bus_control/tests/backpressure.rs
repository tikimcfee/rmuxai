//! Tests for control.sock slow-subscriber closing notices, overflow latching, and connection cap recovery.

use super::*;

#[test]
fn control_sock_slow_subscriber_closing_notice_and_never_reading_client() {
    let busd = require_busd();
    let node = ControlTestNode::start_single("hub", busd);
    let sock_path = control_socket_path(&node.bus_dir);
    let lock_path = control_lock_path(&node.bus_dir);
    let small_limit = 4096usize;
    let mut cfg = node.control_cfg(small_limit);
    // Shrink server-side AF_UNIX SO_SNDBUF to mimic macOS's small (~8 KiB)
    // unix socket buffers on Linux as well, proving slow detection keys on
    // our bounded userspace queue rather than assuming large Linux buffers.
    cfg.sock_sndbuf = Some(4096);
    let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();
    let status = srv.status_handle();

    // Subtest A (M1 + L2): client stops reading while many small events
    // (~200 bytes each, far smaller than `small_limit`) saturate the kernel
    // socket buffer and overflow the 4096-byte outbound event queue. A
    // pipelined re-subscribe must NOT reset `slow_overflow`. When the
    // client resumes reading, every single line is complete, valid NDJSON
    // (no mid-line truncation) and the final line before EOF is
    // `ControlClosingEvent { reason: "slow_subscriber", limit_bytes: 4096 }`.
    let (mut w, mut r) = connect_client(&sock_path);
    shrink_rcvbuf(&w, 4096);
    send_req(
        &mut w,
        &ControlRequest {
            id: 1,
            op: ControlOp::EventsSubscribe { hosts: Vec::new() },
        },
    );
    assert!(read_response(&mut r, "slow subscribe").ok);
    let _ = wait_bus_event(
        &mut r,
        |e| matches!(e.event, KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_START),
        "connected(start)",
    );

    let at = time_now();
    let mut ver = node.host_ver.host_ver();
    // Publish a first small batch (4 events, ~800 B << 4096) and wait via
    // poll(POLLIN) without reading so real event lines sit in the kernel
    // socket buffer ahead of overflow on both Linux and macOS.
    for i in 0..4u64 {
        publish_status(
            &node.nc,
            &StatusEvent {
                host: "hub".into(),
                agent: format!("w-init-{i}"),
                status: "processing".into(),
                detail: "small-payload-for-m1-overflow-test".into(),
                at,
                ..Default::default()
            },
        )
        .unwrap();
    }
    node.nc.flush().unwrap();
    ver += 4;
    assert_eq!(node.host_ver.wait_ver(ver, TEST_TIMEOUT), ver);
    if r.buffer().is_empty() {
        let mut pfd = libc::pollfd {
            fd: r.get_ref().as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: valid 1-element pollfd on owned open socket fd.
        let rc = unsafe { libc::poll(&mut pfd, 1, TEST_TIMEOUT.as_millis() as libc::c_int) };
        assert!(
            rc > 0,
            "expected initial small events to reach client socket"
        );
    }

    let mut batch_idx = 0usize;
    while status.slow_closing_count() < 1 {
        assert!(
            batch_idx < 512,
            "expected many small events to trigger slow_closing within 512 batches"
        );
        let batch = 8u64;
        for i in 0..batch {
            publish_status(
                &node.nc,
                &StatusEvent {
                    host: "hub".into(),
                    agent: format!("w-{}", (batch_idx as u64) * batch + i),
                    status: "processing".into(),
                    detail: "small-payload-for-m1-overflow-test".into(),
                    at,
                    ..Default::default()
                },
            )
            .unwrap();
        }
        node.nc.flush().unwrap();
        ver += batch;
        assert_eq!(node.host_ver.wait_ver(ver, TEST_TIMEOUT), ver);
        batch_idx += 1;
    }
    // L2: best-effort re-subscribe while overflowed (the server may already
    // have finished flushing ControlClosingEvent into the kernel buffer and
    // closed the socket, returning BrokenPipe here); in either case it must
    // NOT clear slow_overflow or produce a fresh subscribe OK reply.
    let mut resub = serde_json::to_vec(&ControlRequest {
        id: 99,
        op: ControlOp::EventsSubscribe { hosts: Vec::new() },
    })
    .unwrap();
    resub.push(b'\n');
    let _ = w.write_all(&resub);

    let mut bus_events = 0usize;
    let mut closing_ev: Option<ControlClosingEvent> = None;
    loop {
        let mut line = String::new();
        let n = r.read_line(&mut line).unwrap();
        if n == 0 {
            break;
        }
        assert!(
            line.ends_with('\n'),
            "slow subscriber received truncated line before EOF: {line:?}"
        );
        assert!(
            closing_ev.is_none(),
            "received extra frame after terminal ControlClosingEvent: {line:?}"
        );
        let v: serde_json::Value = serde_json::from_str(line.trim())
            .unwrap_or_else(|e| panic!("corrupted JSON line from slow subscriber {line:?}: {e}"));
        if v.get("id").and_then(|x| x.as_u64()) == Some(99) {
            panic!("re-subscribe after slow_overflow must not succeed: {v}");
        }
        match v.get("ev").and_then(|x| x.as_str()) {
            Some(CONTROL_EV_BUS) => bus_events += 1,
            Some(CONTROL_EV_CLOSING) => {
                closing_ev = Some(serde_json::from_value(v).unwrap());
            }
            other => panic!("unexpected frame kind {other:?}: {v}"),
        }
    }
    assert!(
        bus_events >= 2,
        "expected multiple small whole events ahead of closing notice, got {bus_events}"
    );
    let closing = closing_ev.expect("slow subscriber must receive ControlClosingEvent before EOF");
    assert_eq!(closing.ev, CONTROL_EV_CLOSING);
    assert_eq!(closing.reason, CONTROL_CLOSE_SLOW_SUBSCRIBER);
    assert_eq!(closing.limit_bytes, small_limit as u64);
    assert!(closing.message.contains("4096"), "{closing:?}");
    assert_eq!(status.wait_active_conns(0, TEST_TIMEOUT), 0);
    drop(w);
    drop(r);

    // Subtest B: a client that NEVER reads at all cannot stall a healthy
    // subscriber or hold `srv.stop()`, even when both clients run with
    // small (~4–8 KiB) macOS-sized kernel buffers. Each published batch
    // (8 small events, ~1.6 KiB) stays well below `small_limit` (4 KiB)
    // while the healthy subscriber drains every batch.
    let (mut stuck_w, stuck_r) = connect_client(&sock_path);
    shrink_rcvbuf(&stuck_w, 4096);
    send_req(
        &mut stuck_w,
        &ControlRequest {
            id: 1,
            op: ControlOp::EventsSubscribe { hosts: Vec::new() },
        },
    );
    let (mut ok_w, mut ok_r) = connect_client(&sock_path);
    shrink_rcvbuf(&ok_w, 4096);
    send_req(
        &mut ok_w,
        &ControlRequest {
            id: 2,
            op: ControlOp::EventsSubscribe { hosts: Vec::new() },
        },
    );
    assert!(read_response(&mut ok_r, "healthy subscribe").ok);
    let _ = wait_bus_event(
        &mut ok_r,
        |e| matches!(e.event, KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_START),
        "healthy connected(start)",
    );

    let target_slow = status.slow_closing_count() + 1;
    let mut batch_b = 0usize;
    while status.slow_closing_count() < target_slow {
        assert!(batch_b < 512, "stuck client failed to trigger slow_closing");
        let batch = 8u64;
        for i in 0..batch {
            publish_status(
                &node.nc,
                &StatusEvent {
                    host: "hub".into(),
                    agent: format!("s-{}", (batch_b as u64) * batch + i),
                    status: "processing".into(),
                    detail: "small-payload-for-never-reader".into(),
                    at,
                    ..Default::default()
                },
            )
            .unwrap();
        }
        node.nc.flush().unwrap();
        // Keep healthy reader draining each <2 KiB batch so its queue never overflows.
        ver += batch;
        assert_eq!(node.host_ver.wait_ver(ver, TEST_TIMEOUT), ver);
        let want_agent = format!("s-{}", (batch_b as u64) * batch + (batch - 1));
        let _ = wait_bus_event(
            &mut ok_r,
            |e| matches!(e.event, KindedEvent::Status(ref s) if s.agent == want_agent),
            "healthy drain",
        );
        batch_b += 1;
    }

    // Healthy client continues receiving new events with zero stall while
    // never-reading client stays open and unread.
    publish_changed(
        &node.nc,
        &ChangedEvent {
            host: "hub".into(),
            what: CHANGED_FRICTION.into(),
            id: "healthy-after-stuck".into(),
            at,
        },
    )
    .unwrap();
    node.nc.flush().unwrap();
    let _ = wait_bus_event(
        &mut ok_r,
        |e| matches!(e.event, KindedEvent::Changed(ref c) if c.id == "healthy-after-stuck"),
        "healthy sentinel after stuck",
    );

    drop(ok_w);
    drop(ok_r);
    // Keep `stuck_w`/`stuck_r` open across `srv.stop()`: server shutdown
    // wakes the poll loop immediately and joins without hanging.
    srv.stop();
    drop(stuck_w);
    drop(stuck_r);
}

#[test]
fn control_sock_connection_cap_refuses_and_recovers() {
    let busd = require_busd();
    let node = ControlTestNode::start_single("hub", busd);
    let sock_path = control_socket_path(&node.bus_dir);
    let lock_path = control_lock_path(&node.bus_dir);
    let mut srv = ControlServer::start_with_lock(
        &sock_path,
        Some(&lock_path),
        node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
    )
    .unwrap();
    let status = srv.status_handle();

    // Fill all 64 active slots.
    let mut held: Vec<UnixStream> = Vec::with_capacity(MAX_CONTROL_CONNS);
    for _ in 0..MAX_CONTROL_CONNS {
        let s = UnixStream::connect(&sock_path).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        held.push(s);
    }
    assert_eq!(
        status.wait_active_conns(MAX_CONTROL_CONNS, TEST_TIMEOUT),
        MAX_CONTROL_CONNS
    );

    // 65th connection receives a clear `too_many_connections` closing notice + EOF.
    let extra = UnixStream::connect(&sock_path).unwrap();
    // On macOS, setsockopt(SO_RCVTIMEO) returns EINVAL if the server
    // already accepted, wrote the refusal, and closed `extra`; in that
    // case the refusal + EOF are already buffered and read won't block.
    if let Err(e) = extra.set_read_timeout(Some(TEST_TIMEOUT)) {
        assert_eq!(
            e.kind(),
            io::ErrorKind::InvalidInput,
            "unexpected set_read_timeout error on cap-refused conn: {e}"
        );
    }
    let mut extra_r = BufReader::new(extra);
    let v = read_json(&mut extra_r, "cap refusal");
    let closing: ControlClosingEvent = serde_json::from_value(v).unwrap();
    assert_eq!(closing.ev, CONTROL_EV_CLOSING);
    assert_eq!(closing.reason, CONTROL_CLOSE_TOO_MANY_CONNECTIONS);
    assert!(closing.message.contains("64"), "{closing:?}");
    let mut eof = String::new();
    assert_eq!(
        extra_r.read_line(&mut eof).unwrap(),
        0,
        "EOF must follow connection-cap refusal"
    );
    drop(extra_r);

    // Closing one held connection frees a slot immediately.
    held.pop();
    assert_eq!(
        status.wait_active_conns(MAX_CONTROL_CONNS - 1, TEST_TIMEOUT),
        MAX_CONTROL_CONNS - 1
    );
    let (mut w, mut r) = connect_client(&sock_path);
    send_req(
        &mut w,
        &ControlRequest {
            id: 1,
            op: ControlOp::Hello {
                client: "recovered".into(),
            },
        },
    );
    assert!(read_response(&mut r, "hello after freeing slot").ok);

    drop(w);
    drop(r);
    drop(held);
    srv.stop();
}

#[test]
fn control_sock_resubscribe_does_not_reset_slow_overflow() {
    let busd = require_busd();
    let node = ControlTestNode::start_single("hub", busd);
    let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());
    let status = ControlStatusHandle::new(
        Arc::new(AtomicBool::new(true)),
        Arc::new((Mutex::new(0usize), Condvar::new())),
    );
    let remote_hub = Arc::new(
        RemoteEventsHub::start(&node.nc, "hub", stop_ctx.clone(), status.clone()).unwrap(),
    );
    let shared = Arc::new(ControlShared {
        own_host: "hub".into(),
        bus_dir: node.bus_dir.clone(),
        stream_socket: node
            .bus_dir
            .join("stream.sock")
            .to_string_lossy()
            .into_owned(),
        data_socket: None,
        nc: node.nc.clone(),
        rpc: Arc::clone(&node.rpc),
        host_ver: Arc::clone(&node.host_ver),
        local_hub: LocalEventsHub::new(&node.funnel.fanout()),
        remote_hub: Arc::clone(&remote_hub),
        focus: FocusRegistry::new(
            node.host_ver.bus_instance().to_string(),
            "hub".into(),
            node.bus_dir.clone(),
            "agents".into(),
            Arc::clone(&node.store),
            None,
            node.nc.clone(),
        ),
        ctx_share: None,
        serves_tasks: false,
        max_event_out_bytes: 512,
        next_conn_id: AtomicU64::new(1),
        spawn_tracker: Arc::new(SpawnTracker::new()),
        outbox_kick: Arc::new(std::sync::OnceLock::new()),
        stop_ctx: stop_ctx.clone(),
        test_runtime: ControlTestRuntime {
            status,
            sock_sndbuf: None,
            max_recv_bytes_per_iter: MAX_CONTROL_RECV_BYTES_PER_ITER,
            peer_caller_override: None,
            spawn_hook: None,
        },
    });

    let (_wake_rd, wake_wr) = nonblocking_pipe().unwrap();
    let inbox = Arc::new(ConnInbox {
        mu: Mutex::new(ConnInboxState {
            rpc_replies: VecDeque::new(),
            events: VecDeque::new(),
            event_bytes: 0,
            slow_overflow: true,
            hosts_filter: None,
            own_host_subscribed: false,
            subscribed: false,
            closed: false,
            pending_spawns: 0,
        }),
        wake_wr: Arc::new(wake_wr),
        max_event_bytes: 512,
    });
    let mut session = ConnSession {
        conn_id: 1,
        shared,
        peer_caller: Arc::new(ConnPeerCaller::fixed(PeerCaller::Person)),
        conn_ctx: stop_ctx.clone(),
        inbox: Arc::clone(&inbox),
        rpc_workers: Arc::new((Mutex::new(0usize), Condvar::new())),
        owned_focus_clients: HashSet::new(),
        local_guard: None,
        remote_guard: None,
    };
    let line = serde_json::to_vec(&ControlRequest {
        id: 42,
        op: ControlOp::EventsSubscribe { hosts: Vec::new() },
    })
    .unwrap();

    let sub_out = session.dispatch_line(&line);

    let unsub_line = serde_json::to_vec(&ControlRequest {
        id: 43,
        op: ControlOp::EventsUnsubscribe,
    })
    .unwrap();
    let unsub_out = session.dispatch_line(&unsub_line);
    assert!(
        !unsub_out.drop_unsent_events,
        "events_unsubscribe must not touch out_buf once slow_overflow is latched"
    );

    let st = inbox.mu.lock().unwrap();
    assert!(
        st.slow_overflow,
        "L2: re-subscribe must never clear slow_overflow"
    );
    assert!(
        !st.subscribed,
        "L2: re-subscribe while overflowed must not re-arm subscription"
    );
    drop(st);
    assert!(session.local_guard.is_none());
    assert!(session.remote_guard.is_none());
    assert!(sub_out.frames.is_empty());
    assert!(unsub_out.frames.is_empty());

    stop_cancel.cancel();
    remote_hub.join();
}
