//! Tests for control.sock half-close, unread requests, stop-wake ordering, and mid-loop EPIPE handling.

use super::*;

#[test]
fn control_sock_half_close_and_close_with_unread_requests() {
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

    // 1. M2: Write pipelined sync (`hello`) + async (`rpc list`) requests,
    //    immediately half-close (`shutdown(SHUT_WR)`), then read both
    //    replies and EOF.
    {
        let mut sock = UnixStream::connect(&sock_path).unwrap();
        sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        let mut payload = serde_json::to_vec(&ControlRequest {
            id: 1,
            op: ControlOp::Hello {
                client: "half-close".into(),
            },
        })
        .unwrap();
        payload.push(b'\n');
        payload.extend(
            serde_json::to_vec(&ControlRequest {
                id: 2,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_FLEET.into(),
                    payload: None,
                },
            })
            .unwrap(),
        );
        payload.push(b'\n');
        sock.write_all(&payload).unwrap();
        sock.shutdown(std::net::Shutdown::Write).unwrap();

        let mut reader = BufReader::new(sock);
        let r1 = read_response(&mut reader, "hello after SHUT_WR");
        assert!(r1.ok && r1.id == 1, "{r1:?}");
        let r2 = read_response(&mut reader, "rpc list after SHUT_WR");
        assert!(r2.ok && r2.id == 2, "{r2:?}");
        let mut eof = String::new();
        assert_eq!(
            reader.read_line(&mut eof).unwrap(),
            0,
            "server must close after flushing replies on SHUT_WR"
        );
    }

    // 2. M2: `events_subscribe` followed by `shutdown(SHUT_WR)` keeps
    //    streaming live events until client closes its read side.
    {
        let mut sock = UnixStream::connect(&sock_path).unwrap();
        sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        send_req(
            &mut sock,
            &ControlRequest {
                id: 10,
                op: ControlOp::EventsSubscribe { hosts: Vec::new() },
            },
        );
        sock.shutdown(std::net::Shutdown::Write).unwrap();

        let mut reader = BufReader::new(sock);
        let sub_resp = read_response(&mut reader, "subscribe after SHUT_WR");
        assert!(sub_resp.ok && sub_resp.id == 10, "{sub_resp:?}");
        let _ = wait_bus_event(
            &mut reader,
            |e| matches!(e.event, KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_START),
            "connected(start) after SHUT_WR",
        );
        publish_changed(
            &node.nc,
            &ChangedEvent {
                host: "hub".into(),
                what: CHANGED_FRICTION.into(),
                id: "after-half-close".into(),
                at: time_now(),
            },
        )
        .unwrap();
        node.nc.flush().unwrap();
        let ev = wait_bus_event(
            &mut reader,
            |e| matches!(e.event, KindedEvent::Changed(ref c) if c.id == "after-half-close"),
            "event after SHUT_WR",
        );
        assert_eq!(ev.bus_instance, node.host_ver.bus_instance());
    }

    // 3. M2: full `close()` on an accepted connection with unread buffered
    //    requests still processes every complete request line for its side
    //    effects even when replies cannot be written. Complete one `hello`
    //    first so `accept()` + macOS `getpeereid()` finish before peer
    //    `close()` (XNU returns `ENOTCONN` from `getpeereid` if a peer
    //    closes before `accept()`).
    {
        agent_fleet::client_focus::set(
            &node.store,
            &ClientFocus {
                host: "hub".into(),
                target_host: "hub".into(),
                client: "wall-fire-forget".into(),
                ns: "agents".into(),
                terminal: "term-ff".into(),
                session: "term-ff".into(),
                agent: None,
                for_bot: None,
                at: time_now(),
                cleared: false,
            },
        )
        .unwrap();
        let mut focus_sub =
            agent_bus::subscribe_client_focus(&node.nc, "hub", "wall-fire-forget").unwrap();
        node.nc.flush().unwrap();

        let (mut sock, mut reader) = connect_client(&sock_path);
        send_req(
            &mut sock,
            &ControlRequest {
                id: 19,
                op: ControlOp::Hello {
                    client: "fire-forget".into(),
                },
            },
        );
        assert!(read_response(&mut reader, "handshake before full close").ok);
        drop(reader);

        let mut pipelined = serde_json::to_vec(&ControlRequest {
            id: 20,
            op: ControlOp::Hello {
                client: "unreadable-reply".into(),
            },
        })
        .unwrap();
        pipelined.push(b'\n');
        pipelined.extend(
            serde_json::to_vec(&ControlRequest {
                id: 21,
                op: ControlOp::FocusClear {
                    client: "wall-fire-forget".into(),
                },
            })
            .unwrap(),
        );
        pipelined.push(b'\n');
        sock.write_all(&pipelined).unwrap();
        // Full close immediately without reading any reply.
        drop(sock);

        let (wait_ctx, _c) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
        let cleared = focus_sub
            .next(&wait_ctx)
            .expect("focus_clear before immediate close must still be processed");
        assert!(
            cleared.client == "wall-fire-forget" && cleared.cleared,
            "{cleared:?}"
        );
        drop(focus_sub);
        assert!(
            agent_fleet::client_focus::get(&node.store, "hub", "wall-fire-forget")
                .unwrap()
                .cleared
        );
    }

    srv.stop();
}

#[test]
fn control_sock_half_close_does_not_drop_completed_async_rpc_reply() {
    // Part A (deterministic B1 state): worker finished pushing its reply
    // into `inbox.mu.rpc_replies` and decremented `rpc_workers` to 0 after
    // Step 1's drain on a half-closed socket. The exit check must keep the
    // connection open until `rpc_replies` is drained and flushed.
    let (server_sock, peer_sock) = UnixStream::pair().unwrap();
    configure_nosigpipe(&server_sock).unwrap();
    peer_sock.shutdown(std::net::Shutdown::Write).unwrap();

    let (_wake_rd, wake_wr) = nonblocking_pipe().unwrap();
    let inbox = ConnInbox {
        mu: Mutex::new(ConnInboxState {
            rpc_replies: VecDeque::new(),
            events: VecDeque::new(),
            event_bytes: 0,
            slow_overflow: false,
            hosts_filter: None,
            own_host_subscribed: false,
            subscribed: false,
            closed: false,
            pending_spawns: 0,
        }),
        wake_wr: Arc::new(wake_wr),
        max_event_bytes: 1024,
    };
    let rpc_workers = (Mutex::new(0usize), Condvar::new());

    inbox.push_rpc_reply(br#"{"id":2,"ok":true}"#.to_vec());
    assert!(
        !should_exit_on_read_eof(&rpc_workers, &inbox, &server_sock, false),
        "B1: must not exit on half-close while an async RPC reply sits undrained in inbox"
    );
    inbox.mu.lock().unwrap().rpc_replies.clear();
    assert!(
        should_exit_on_read_eof(&rpc_workers, &inbox, &server_sock, false),
        "may exit on half-close once in_flight == 0 and inbox rpc_replies is empty"
    );
    drop(peer_sock);
    drop(server_sock);

    // Part B (end-to-end pipelined half-close): interleave sync `hello`
    // replies with async `rpc list` calls ahead of `shutdown(SHUT_WR)`
    // across 16 connections and assert zero replies are dropped.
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

    for _ in 0..16 {
        let mut sock = UnixStream::connect(&sock_path).unwrap();
        sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        let mut batch = Vec::new();
        for id in 1..=8u64 {
            let req = if id % 2 == 1 {
                ControlRequest {
                    id,
                    op: ControlOp::Hello {
                        client: "b1".into(),
                    },
                }
            } else {
                ControlRequest {
                    id,
                    op: ControlOp::Rpc {
                        target: String::new(),
                        rpc: OP_FLEET.into(),
                        payload: None,
                    },
                }
            };
            batch.extend(serde_json::to_vec(&req).unwrap());
            batch.push(b'\n');
        }
        sock.write_all(&batch).unwrap();
        sock.shutdown(std::net::Shutdown::Write).unwrap();

        let mut reader = BufReader::new(sock);
        let mut seen_ids = BTreeSet::new();
        loop {
            let mut line = String::new();
            let n = reader.read_line(&mut line).unwrap();
            if n == 0 {
                break;
            }
            let resp: ControlResponse = serde_json::from_str(line.trim()).unwrap();
            assert!(resp.ok, "{resp:?}");
            assert!(seen_ids.insert(resp.id), "duplicate reply id {}", resp.id);
        }
        let want: BTreeSet<u64> = (1..=8).collect();
        assert_eq!(seen_ids, want, "dropped async reply on half-close");
    }

    srv.stop();
}

#[test]
fn control_sock_stop_wake_before_drain_does_not_park() {
    // Deterministic M2 test: trigger `stop = true` + `stop_cancel.cancel()`
    // right before `drain_fd(conn_wake_rd)` runs so `drain_fd` eats the
    // one-shot stop wake byte on a completely silent open socket. Checking
    // `stop` after `drain_fd` ensures the loop exits immediately instead
    // of parking forever in `poll(..., -1)`.
    let busd = require_busd();
    let node = ControlTestNode::start_single("hub", busd);
    let stop = Arc::new(AtomicBool::new(false));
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
        max_event_out_bytes: DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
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

    let (server_sock, _silent_client) = UnixStream::pair().unwrap();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let stop_hook = Arc::clone(&stop);
    let cancel_hook = stop_cancel.clone();
    let stop_conn = Arc::clone(&stop);
    let ctx_conn = stop_ctx.clone();
    let th = std::thread::spawn(move || {
        let mut fired = false;
        handle_control_conn_with_hook(1, server_sock, shared, stop_conn, ctx_conn, move || {
            if !fired {
                fired = true;
                stop_hook.store(true, Ordering::SeqCst);
                cancel_hook.cancel();
            }
        });
        let _ = done_tx.send(());
    });

    done_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("M2: connection thread hung after drain_fd consumed stop wake byte");
    th.join().unwrap();
    stop_cancel.cancel();
    remote_hub.join();
}

#[test]
fn control_sock_close_with_unread_requests_survives_epipe_across_chunks() {
    // Deterministically tests both close-with-unread-data states on Linux
    // and macOS with `max_recv_bytes_per_iter = 64`:
    // - Case A: peer closes BEFORE `handle_control_conn_with_hook` starts
    //   (exercises `configure_control_sock` returning `Ok(false)` on macOS
    //   `SO_NOSIGPIPE` `EINVAL`, and `EPIPE` on Linux, draining chunk 1 +
    //   chunk 2 cleanly).
    // - Case B: peer stays OPEN through setup and chunk 1 partial read,
    //   then closes right before Iteration 2 flushes `req1`'s reply
    //   (deterministically forcing a real mid-loop `EPIPE` between chunk 1
    //   and chunk 2 on both Linux and macOS).
    struct StopHubOnDrop {
        cancel: Option<CancelFn>,
        hub: Arc<RemoteEventsHub>,
    }
    impl Drop for StopHubOnDrop {
        fn drop(&mut self) {
            if let Some(c) = self.cancel.take() {
                c.cancel();
            }
            self.hub.join();
        }
    }

    let busd = require_busd();
    let node = ControlTestNode::start_single("hub", busd);
    let stop = Arc::new(AtomicBool::new(false));
    let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());
    let status = ControlStatusHandle::new(
        Arc::new(AtomicBool::new(true)),
        Arc::new((Mutex::new(0usize), Condvar::new())),
    );
    let remote_hub = Arc::new(
        RemoteEventsHub::start(&node.nc, "hub", stop_ctx.clone(), status.clone()).unwrap(),
    );
    let _hub_guard = StopHubOnDrop {
        cancel: Some(stop_cancel),
        hub: Arc::clone(&remote_hub),
    };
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
        max_event_out_bytes: DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
        next_conn_id: AtomicU64::new(1),
        spawn_tracker: Arc::new(SpawnTracker::new()),
        outbox_kick: Arc::new(std::sync::OnceLock::new()),
        stop_ctx: stop_ctx.clone(),
        test_runtime: ControlTestRuntime {
            status,
            sock_sndbuf: None,
            max_recv_bytes_per_iter: 64,
            peer_caller_override: None,
            spawn_hook: None,
        },
    });

    let seed_focus = |client: &str| {
        agent_fleet::client_focus::set(
            &node.store,
            &ClientFocus {
                host: "hub".into(),
                target_host: "hub".into(),
                client: client.into(),
                ns: "agents".into(),
                terminal: "term-epipe".into(),
                session: "term-epipe".into(),
                agent: None,
                for_bot: None,
                at: time_now(),
                cleared: false,
            },
        )
        .unwrap();
    };
    let build_two_chunks = |client: &str| -> (Vec<u8>, Vec<u8>) {
        let mut req1 = serde_json::to_vec(&ControlRequest {
            id: 1,
            op: ControlOp::Hello {
                client: "epipe-test".into(),
            },
        })
        .unwrap();
        req1.push(b'\n');
        assert!(req1.len() < 64, "req1 must fit in first 64-byte chunk");
        let mut req2 = serde_json::to_vec(&ControlRequest {
            id: 2,
            op: ControlOp::FocusClear {
                client: client.into(),
            },
        })
        .unwrap();
        req2.push(b'\n');
        assert!(
            req1.len() + req2.len() > 64,
            "req2 must spill into second recv chunk after EPIPE on req1 reply"
        );
        (req1, req2)
    };

    // Case A: peer closes before `handle_control_conn_with_hook` starts.
    {
        seed_focus("wall-epipe-pre");
        let (req1, req2) = build_two_chunks("wall-epipe-pre");
        let (server_sock, mut client_sock) = UnixStream::pair().unwrap();
        client_sock.write_all(&req1).unwrap();
        client_sock.write_all(&req2).unwrap();
        drop(client_sock);

        let mut focus_sub =
            agent_bus::subscribe_client_focus(&node.nc, "hub", "wall-epipe-pre").unwrap();
        node.nc.flush().unwrap();

        handle_control_conn_with_hook(
            1,
            server_sock,
            Arc::clone(&shared),
            Arc::clone(&stop),
            stop_ctx.clone(),
            || {},
        );

        let (wait_ctx, _c) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
        let cleared = focus_sub
            .next(&wait_ctx)
            .expect("Case A: focus_clear after pre-start peer close must execute");
        assert!(
            cleared.client == "wall-epipe-pre" && cleared.cleared,
            "{cleared:?}"
        );
        drop(focus_sub);
        assert!(
            agent_fleet::client_focus::get(&node.store, "hub", "wall-epipe-pre")
                .unwrap()
                .cleared
        );
    }

    // Case B: peer stays open through setup + chunk 1 partial read, then
    // closes right before Iteration 2 flushes `req1`'s reply -> real EPIPE
    // between chunk 1 and chunk 2 on both Linux and macOS.
    {
        seed_focus("wall-epipe-mid");
        let (req1, req2) = build_two_chunks("wall-epipe-mid");
        let (server_sock, mut client_sock) = UnixStream::pair().unwrap();
        client_sock.write_all(&req1).unwrap();
        client_sock.write_all(&req2).unwrap();

        let mut focus_sub =
            agent_bus::subscribe_client_focus(&node.nc, "hub", "wall-epipe-mid").unwrap();
        node.nc.flush().unwrap();

        let mut held_client = Some(client_sock);
        let mut iter = 0usize;
        handle_control_conn_with_hook(
            2,
            server_sock,
            Arc::clone(&shared),
            Arc::clone(&stop),
            stop_ctx.clone(),
            move || {
                iter += 1;
                // Iter 1: client stays open while setup + poll + 64-byte chunk 1 run.
                // Iter 2: drop client right before pre-flush tries to send req1's reply.
                if iter == 2 {
                    held_client.take();
                }
            },
        );

        let (wait_ctx, _c) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
        let cleared = focus_sub
            .next(&wait_ctx)
            .expect("Case B: focus_clear in second chunk after mid-loop EPIPE must execute");
        assert!(
            cleared.client == "wall-epipe-mid" && cleared.cleared,
            "{cleared:?}"
        );
        drop(focus_sub);
        assert!(
            agent_fleet::client_focus::get(&node.store, "hub", "wall-epipe-mid")
                .unwrap()
                .cleared
        );
    }
}
