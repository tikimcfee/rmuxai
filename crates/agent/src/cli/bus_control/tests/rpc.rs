//! Tests for control.sock hello, lock handoff, RPC routing, all-host fan-out, and wire goldens.

use super::*;

#[test]
fn control_sock_hello_perms_and_lock_handoff() {
    let busd = require_busd();
    let node = ControlTestNode::start_single("hub", busd);
    let sock_path = control_socket_path(&node.bus_dir);
    let lock_path = control_lock_path(&node.bus_dir);

    // Mode 0755 dir must be refused.
    let bad_dir = tempfile::Builder::new()
        .prefix("rmux-bad-")
        .tempdir()
        .unwrap();
    std::fs::set_permissions(bad_dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    let bad_err = ControlServer::start_with_lock(
        &control_socket_path(bad_dir.path()),
        None,
        node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
    )
    .err()
    .expect("non-0700 dir must be refused");
    assert!(format!("{bad_err:#}").contains("0700"), "{bad_err:#}");

    let mut srv1 = ControlServer::start_with_lock(
        &sock_path,
        Some(&lock_path),
        node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
    )
    .unwrap();
    assert!(srv1.status_handle().is_serving());
    let mode = std::fs::symlink_metadata(&sock_path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600, "control.sock must be mode 0600");

    // Hello returns identity, bus_instance, host_ver, stream_socket, and capabilities.
    let (mut w, mut r) = connect_client(&sock_path);
    send_req(
        &mut w,
        &ControlRequest {
            id: 1,
            op: ControlOp::Hello {
                client: "wall".into(),
            },
        },
    );
    let resp = read_response(&mut r, "hello");
    assert!(resp.ok, "{resp:?}");
    assert_eq!(resp.id, 1);
    assert_eq!(resp.bus_instance, node.host_ver.bus_instance());
    assert_eq!(resp.host_ver, node.host_ver.host_ver());
    let hello: ControlHelloData = serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert_eq!(hello.local_host, "hub");
    assert_eq!(hello.bus_instance, node.host_ver.bus_instance());
    assert_eq!(hello.host_ver, node.host_ver.host_ver());
    assert_eq!(
        hello.stream_socket,
        node.bus_dir.join("stream.sock").to_string_lossy()
    );
    assert_eq!(
        hello.capabilities,
        vec![
            "rpc",
            "events",
            "focus",
            "transcript",
            "view",
            "manage_ops",
            "events_unsubscribe",
            "transcript_tail",
            "transcript_session",
            "roster",
            "read_file",
        ]
    );
    drop(w);
    drop(r);

    // Start a second ControlServer on the same sock + lock with a fresh
    // HostVersionState: it waits on control.lock until srv1 stops.
    let host_ver2 = Arc::new(HostVersionState::new());
    let inst2 = host_ver2.bus_instance().to_string();
    let mut cfg2 = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
    cfg2.host_ver = Arc::clone(&host_ver2);
    let mut srv2 = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg2).unwrap();
    let st2 = srv2.status_handle();
    assert!(
        !st2.is_serving(),
        "contended successor must wait for control.lock before serving"
    );

    srv1.stop();
    assert!(
        st2.wait_serving(true, TEST_TIMEOUT),
        "successor never bound control.sock after predecessor released control.lock"
    );

    let (mut w2, mut r2) = connect_client(&sock_path);
    send_req(
        &mut w2,
        &ControlRequest {
            id: 2,
            op: ControlOp::Hello {
                client: "wall".into(),
            },
        },
    );
    let resp2 = read_response(&mut r2, "hello after handoff");
    assert!(resp2.ok);
    assert_eq!(resp2.bus_instance, inst2);
    drop(w2);
    drop(r2);

    srv2.stop();
    assert!(!sock_path.exists(), "control.sock must be unlinked on stop");
}

#[test]
fn control_sock_rpc_local_remote_tasks_all_and_errors() {
    let busd = require_busd();
    let (hub, leaf) = start_two_node_pair(busd);
    let sock_path = control_socket_path(&hub.bus_dir);
    let lock_path = control_lock_path(&hub.bus_dir);
    let mut srv = ControlServer::start_with_test_hooks(
        &sock_path,
        Some(&lock_path),
        hub.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
        ControlTestHooks {
            peer_caller: Some(PeerCaller::Person),
            spawn_hook: None,
        },
    )
    .unwrap();

    let (mut w, mut r) = connect_client(&sock_path);

    // 1. Local OP_MANAGE (empty target & case-insensitive own host): in-process
    //    dispatch as Caller::verified("hub"), envelope stamped.
    send_req(
        &mut w,
        &ControlRequest {
            id: 1,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_MANAGE.into(),
                payload: Some(serde_json::json!({"only": ["agents"]})),
            },
        },
    );
    let resp = read_response(&mut r, "local manage");
    assert!(resp.ok, "{resp:?}");
    assert_eq!(resp.bus_instance, hub.host_ver.bus_instance());
    assert_eq!(resp.host_ver, hub.host_ver.host_ver());
    assert_eq!(
        *hub.handler.last_caller.lock().unwrap(),
        Some(Caller::verified("hub"))
    );
    let hv: agent_wire::HostView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert_eq!(hv.host, "hub");
    assert_eq!(hub.handler.manage_calls.load(Ordering::SeqCst), 1);

    // Local OP_FLEET with uppercase own-host spelling.
    send_req(
        &mut w,
        &ControlRequest {
            id: 2,
            op: ControlOp::Rpc {
                target: "HUB".into(),
                rpc: OP_FLEET.into(),
                payload: None,
            },
        },
    );
    let resp = read_response(&mut r, "local fleet");
    assert!(resp.ok, "{resp:?}");
    assert_eq!(resp.bus_instance, hub.host_ver.bus_instance());
    let fh: FleetHost = serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert_eq!(fh.host, "hub");

    // 2. Remote peer RPC (`target: "laptop"`): clean_json strips control chars
    //    including nested tool_input, and envelope omits bus_instance/host_ver.
    send_req(
        &mut w,
        &ControlRequest {
            id: 3,
            op: ControlOp::Rpc {
                target: "laptop".into(),
                rpc: OP_STATUS.into(),
                payload: Some(serde_json::json!({"agent": "w"})),
            },
        },
    );
    let resp = read_response(&mut r, "remote status");
    assert!(resp.ok, "{resp:?}");
    assert!(
        resp.bus_instance.is_empty() && resp.host_ver == 0,
        "remote RPC envelope must omit local bus_instance/host_ver: {resp:?}"
    );
    let st_val: serde_json::Value = serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert!(!st_val["status"].as_str().unwrap().contains('\x1b'));
    let ti: serde_json::Value =
        serde_json::from_str(st_val["tool_input"].as_str().unwrap()).unwrap();
    assert!(!ti["cmd"].as_str().unwrap().contains('\x1b'));
    assert!(!ti["cmd"].as_str().unwrap().contains('\x07'));

    // 2b. `OP_READ_FILE` over `control.sock`: local dispatch, remote peer
    //     RPC (clean_json sanitizes `path` while base64 preserves binary/ESC
    //     bytes losslessly), and `target: "all"` refusal.
    send_req(
        &mut w,
        &ControlRequest {
            id: 30,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: agent_bus::OP_READ_FILE.into(),
                payload: Some(serde_json::json!({"path": "/tmp/local.bin"})),
            },
        },
    );
    let resp = read_response(&mut r, "local read_file");
    assert!(resp.ok, "{resp:?}");
    let rf_local: agent_bus::ReadFileResponse =
        serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert_eq!(
        rf_local.decode_content().unwrap(),
        b"from:hub:bin:\x1b]52;c;osc\x07\x00\xff"
    );

    send_req(
        &mut w,
        &ControlRequest {
            id: 31,
            op: ControlOp::Rpc {
                target: "laptop".into(),
                rpc: agent_bus::OP_READ_FILE.into(),
                payload: Some(serde_json::json!({"path": "/tmp/remote.bin"})),
            },
        },
    );
    let resp = read_response(&mut r, "remote read_file");
    assert!(resp.ok, "{resp:?}");
    let rf_remote: agent_bus::ReadFileResponse =
        serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert!(
        !rf_remote.path.contains('\x1b'),
        "remote path must be sanitized by clean_json: {:?}",
        rf_remote.path
    );
    assert_eq!(
        rf_remote.decode_content().unwrap(),
        b"from:laptop:bin:\x1b]52;c;osc\x07\x00\xff"
    );

    send_req(
        &mut w,
        &ControlRequest {
            id: 32,
            op: ControlOp::Rpc {
                target: "all".into(),
                rpc: agent_bus::OP_READ_FILE.into(),
                payload: Some(serde_json::json!({"path": "/tmp/all.bin"})),
            },
        },
    );
    let resp = read_response(&mut r, "all read_file refused");
    assert!(!resp.ok, "target=all must refuse OP_READ_FILE: {resp:?}");

    // 3. `target: "tasks"` — sole remote store (`laptop`), then multi-store by ID,
    //    then sole local store (`hub`).
    let mut leaf_tasks_tok = leaf
        .nc
        .declare_alive(&subject_serves("laptop", OP_TASKS))
        .unwrap();
    leaf.nc.flush().unwrap();
    let mut serves_sub = hub
        .nc
        .follow_alive(&subject_serves("laptop", OP_TASKS))
        .unwrap();
    let (wait_ctx, _c) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
    loop {
        let m = serves_sub.next_msg_ctx(&wait_ctx).unwrap();
        if !m.is_delete() {
            break;
        }
    }
    let _ = serves_sub.unsubscribe();

    send_req(
        &mut w,
        &ControlRequest {
            id: 4,
            op: ControlOp::Rpc {
                target: "tasks".into(),
                rpc: OP_TASKS.into(),
                payload: Some(serde_json::json!({"action": "info"})),
            },
        },
    );
    let resp = read_response(&mut r, "tasks sole remote");
    assert!(resp.ok, "{resp:?}");
    assert!(resp.bus_instance.is_empty() && resp.host_ver == 0);
    let reply: TaskReply = serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert!(
        matches!(reply, TaskReply::Info(ref info) if info.store_host == "laptop"),
        "{reply:?}"
    );

    // Add hub as second task store -> ID-based routing resolves laptop-t1 vs hub-t1.
    let hub_tasks_tok = hub
        .nc
        .declare_alive(&subject_serves("hub", OP_TASKS))
        .unwrap();
    hub.nc.flush().unwrap();
    send_req(
        &mut w,
        &ControlRequest {
            id: 5,
            op: ControlOp::Rpc {
                target: "tasks".into(),
                rpc: OP_TASKS.into(),
                payload: Some(serde_json::json!({"action": "show", "id": "laptop-t1"})),
            },
        },
    );
    let resp = read_response(&mut r, "tasks multi-store remote id");
    assert!(resp.ok, "{resp:?}");
    assert!(resp.bus_instance.is_empty() && resp.host_ver == 0);
    let reply: TaskReply = serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert!(
        matches!(reply, TaskReply::Where(ref w) if w.store_host == "laptop" && w.found),
        "{reply:?}"
    );

    send_req(
        &mut w,
        &ControlRequest {
            id: 6,
            op: ControlOp::Rpc {
                target: "tasks".into(),
                rpc: OP_TASKS.into(),
                payload: Some(serde_json::json!({"action": "show", "id": "hub-t1"})),
            },
        },
    );
    let resp = read_response(&mut r, "tasks multi-store local id");
    assert!(resp.ok, "{resp:?}");
    assert_eq!(resp.bus_instance, hub.host_ver.bus_instance());
    let reply: TaskReply = serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert!(
        matches!(reply, TaskReply::Where(ref w) if w.store_host == "hub" && w.found),
        "{reply:?}"
    );

    let _ = leaf_tasks_tok.undeclare();
    drop(hub_tasks_tok);

    // 4. `target: "all"` fans out in parallel across hub + laptop + offline peer,
    //    preserving per-host errors, leaving envelope unstamped, and giving the
    //    local leg an op-matched deadline.
    *hub.handler.last_deadline.lock().unwrap() = None;
    let before_all_status = std::time::Instant::now();
    send_req(
        &mut w,
        &ControlRequest {
            id: 7,
            op: ControlOp::Rpc {
                target: "all".into(),
                rpc: OP_STATUS.into(),
                payload: Some(serde_json::json!({"agent": "w"})),
            },
        },
    );
    let resp = read_response(&mut r, "target all status");
    assert!(resp.ok, "{resp:?}");
    assert!(
        resp.bus_instance.is_empty() && resp.host_ver == 0,
        "target:all envelope must be unstamped: {resp:?}"
    );
    let status_deadline = hub
        .handler
        .last_deadline
        .lock()
        .unwrap()
        .expect("local leg of target:all must receive a deadline");
    assert!(
        status_deadline >= before_all_status
            && status_deadline
                <= std::time::Instant::now() + DEFAULT_RPC_TIMEOUT + Duration::from_secs(1),
        "unexpected local status deadline: {status_deadline:?}"
    );
    let map: BTreeMap<String, ControlHostResult> =
        serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert!(map["hub"].ok, "{:?}", map["hub"]);
    assert!(map["laptop"].ok, "{:?}", map["laptop"]);
    assert!(
        !map["laptop"]
            .data
            .as_deref()
            .unwrap()
            .get()
            .contains('\x1b'),
        "remote status in target:all must be sanitized"
    );
    assert!(
        !map["offline"].ok && !map["offline"].error.is_empty(),
        "offline peer must preserve per-host error: {:?}",
        map["offline"]
    );

    // `target: "all"` with `fleet` applies FLEET_TIMEOUT to the local leg.
    *hub.handler.last_deadline.lock().unwrap() = None;
    let before_all_fleet = std::time::Instant::now();
    send_req(
        &mut w,
        &ControlRequest {
            id: 71,
            op: ControlOp::Rpc {
                target: "all".into(),
                rpc: OP_FLEET.into(),
                payload: None,
            },
        },
    );
    let fleet_all = read_response(&mut r, "target all fleet");
    assert!(fleet_all.ok, "{fleet_all:?}");
    let fleet_deadline = hub
        .handler
        .last_deadline
        .lock()
        .unwrap()
        .expect("local fleet leg of target:all must receive a deadline");
    assert!(
        fleet_deadline >= before_all_fleet
            && fleet_deadline <= std::time::Instant::now() + FLEET_TIMEOUT + Duration::from_secs(1),
        "unexpected local fleet deadline: {fleet_deadline:?}"
    );

    // L6: `target: "tasks"` rejects non-tasks ops, and `target: "all"` rejects
    // mutating ops outside the read-only allowlist.
    send_req(
        &mut w,
        &ControlRequest {
            id: 72,
            op: ControlOp::Rpc {
                target: "tasks".into(),
                rpc: OP_FLEET.into(),
                payload: None,
            },
        },
    );
    let resp = read_response(&mut r, "tasks rejects list");
    assert!(
        !resp.ok && resp.error.contains("only allows RPC op \"tasks\""),
        "{resp:?}"
    );
    for refused_op in [agent_bus::OP_SEND, OP_TASKS, agent_bus::OP_SPAWN] {
        send_req(
            &mut w,
            &ControlRequest {
                id: 73,
                op: ControlOp::Rpc {
                    target: "all".into(),
                    rpc: refused_op.into(),
                    payload: None,
                },
            },
        );
        let resp = read_response(&mut r, "all rejects mutating op");
        assert!(
            !resp.ok && resp.error.contains("only allows read ops"),
            "expected target:all to refuse {refused_op}, got {resp:?}"
        );
    }

    // 5. Reject OP_STREAM, unknown ops, and malformed JSON (keeping connection alive).
    send_req(
        &mut w,
        &ControlRequest {
            id: 8,
            op: ControlOp::Rpc {
                target: "hub".into(),
                rpc: OP_STREAM.into(),
                payload: None,
            },
        },
    );
    let resp = read_response(&mut r, "reject stream");
    assert!(!resp.ok && resp.error.contains("stream.sock"), "{resp:?}");

    w.write_all(b"not valid json\n").unwrap();
    let resp = read_response(&mut r, "malformed json");
    assert!(
        !resp.ok && resp.error.contains("invalid control.sock request"),
        "{resp:?}"
    );

    // Connection stays usable after malformed JSON, then closes cleanly on oversized line.
    send_req(
        &mut w,
        &ControlRequest {
            id: 9,
            op: ControlOp::Hello {
                client: String::new(),
            },
        },
    );
    assert!(read_response(&mut r, "hello after malformed").ok);

    let huge = format!(
        "{{\"id\":10,\"op\":\"hello\",\"client\":\"{}\"}}\n",
        "a".repeat(MAX_CONTROL_REQ_LINE + 64)
    );
    w.write_all(huge.as_bytes()).unwrap();
    let resp = read_response(&mut r, "oversized line");
    assert!(!resp.ok && resp.error.contains("exceeds"), "{resp:?}");
    let mut eof_line = String::new();
    assert_eq!(
        r.read_line(&mut eof_line).unwrap(),
        0,
        "expected EOF after oversized line"
    );

    drop(w);
    drop(r);
    srv.stop();
}

#[test]
fn control_sock_all_fanout_handles_more_than_worker_cap_peers() {
    let busd = require_busd();
    let node = ControlTestNode::start_single("hub", busd);
    let peer_count = MAX_ALL_FANOUT_PARALLELISM + 4;
    let peer_tmp = short_tempdir();
    let mut expected_peers = Vec::with_capacity(peer_count);
    for i in 1..=peer_count {
        let name = format!("peer-{i:02}");
        let pdir = peer_tmp.path().join(&name);
        std::fs::create_dir_all(&pdir).unwrap();
        let id = init_identity(&pdir, &name).unwrap();
        trust_peer(&node.bus_dir, id.public_bundle("")).unwrap();
        expected_peers.push(name);
    }

    let sock_path = control_socket_path(&node.bus_dir);
    let lock_path = control_lock_path(&node.bus_dir);
    let mut srv = ControlServer::start_with_lock(
        &sock_path,
        Some(&lock_path),
        node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
    )
    .unwrap();

    let (mut w, mut r) = connect_client(&sock_path);
    send_req(
        &mut w,
        &ControlRequest {
            id: 1,
            op: ControlOp::Rpc {
                target: "all".into(),
                rpc: OP_FLEET.into(),
                payload: None,
            },
        },
    );
    let resp = read_response(&mut r, "target all >8 peers");
    assert!(resp.ok, "{resp:?}");
    let map: BTreeMap<String, ControlHostResult> =
        serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert_eq!(map.len(), peer_count + 1, "all peers + own host expected");
    assert!(map["hub"].ok, "{:?}", map["hub"]);
    for peer in &expected_peers {
        let entry = map
            .get(peer)
            .unwrap_or_else(|| panic!("missing peer {peer} in target:all map"));
        assert!(
            !entry.ok && !entry.error.is_empty(),
            "offline peer {peer} should report per-host error: {entry:?}"
        );
    }

    drop(w);
    drop(r);
    srv.stop();
}

#[test]
fn control_sock_encoders_match_agent_wire_goldens() {
    for g in agent_wire::golden::control_events() {
        let ev = match agent_wire::parse_control_line(g.json) {
            agent_wire::ControlLine::Event(ev) => ev,
            other => panic!("{}: expected Event, got {other:?}", g.name),
        };
        let encoded = encode_event_line(&ev).expect("encode_event_line");
        let mut want = g.json.as_bytes().to_vec();
        want.push(b'\n');
        assert_eq!(
            encoded, want,
            "encode_event_line diverged from agent_wire::golden {}",
            g.name
        );
    }
    for g in agent_wire::golden::control_closings() {
        let closing = match agent_wire::parse_control_line(g.json) {
            agent_wire::ControlLine::Closing(c) => c,
            other => panic!("{}: expected Closing, got {other:?}", g.name),
        };
        let encoded = encode_closing_line(&closing).expect("encode_closing_line");
        let mut want = g.json.as_bytes().to_vec();
        want.push(b'\n');
        assert_eq!(
            encoded, want,
            "encode_closing_line diverged from agent_wire::golden {}",
            g.name
        );
    }
    // Raw EMFILE reserve-FD reply must parse as a valid Closing frame and
    // match `encode_closing_line` byte for byte.
    match agent_wire::parse_control_line_bytes(CONTROL_EMFILE_REPLY) {
        agent_wire::ControlLine::Closing(c) => {
            assert_eq!(c.ev, CONTROL_EV_CLOSING);
            assert_eq!(c.reason, "too_many_open_files");
            let encoded = encode_closing_line(&c).expect("encode CONTROL_EMFILE_REPLY");
            let mut want = CONTROL_EMFILE_REPLY.to_vec();
            want.push(b'\n');
            assert_eq!(
                encoded, want,
                "CONTROL_EMFILE_REPLY drifted from serializer"
            );
        }
        other => panic!("CONTROL_EMFILE_REPLY: expected Closing, got {other:?}"),
    }
    for g in agent_wire::golden::control_replies() {
        let resp = match agent_wire::parse_control_line(g.json) {
            agent_wire::ControlLine::Reply(r) => r,
            other => panic!("{}: expected Reply, got {other:?}", g.name),
        };
        if g.name == "reply_hello" {
            let raw = resp.data.as_ref().expect("reply_hello data");
            let hello: ControlHelloData = serde_json::from_str(raw.get()).unwrap();
            let caps: Vec<&str> = hello.capabilities.iter().map(String::as_str).collect();
            assert_eq!(
                caps, CONTROL_CAPABILITIES,
                "reply_hello golden capabilities must stay in step with CONTROL_CAPABILITIES"
            );
        }
        let encoded = encode_response_line(&resp);
        let mut want = g.json.as_bytes().to_vec();
        want.push(b'\n');
        assert_eq!(
            encoded, want,
            "encode_response_line diverged from agent_wire::golden {}",
            g.name
        );
    }
}
