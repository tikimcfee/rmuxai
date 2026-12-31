//! Tests for strictly local control.sock `view` assembly, leaf task-store merging, ACL isolation, and reply bounds.

use super::*;

#[test]
fn control_sock_view_returns_full_manage_view_with_peer_tasks_decisions_and_version_stamp() {
    let busd = require_busd();
    let (hub, _leaf) = start_two_node_pair(busd);

    // Seed one local agent and one local task on hub.
    hub.store
        .create_agent(&agent_store::Agent {
            name: "hub-lead".into(),
            session_name: "rpc-cli-hub-lead".into(),
            namespace: "agents".into(),
            backend: "claude".into(),
            ..Default::default()
        })
        .unwrap();
    let share = node_ctx_share(&hub);
    let qctx = share.quiet_ctx();
    let svc = qctx.service().unwrap();
    let caller = agent_service::TaskCaller::local("hub", "", None);
    let created = svc
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::Create(agent_bus::TaskCreateRequest {
                title: "ship view op".into(),
                ..Default::default()
            })),
        )
        .unwrap();
    let task_id = match created {
        TaskReply::Item(it) => it.id,
        other => panic!("unexpected create reply: {other:?}"),
    };

    // Bump hub's host_ver so the stamped version is non-default.
    hub.host_ver.bump();
    let expected_inst = hub.host_ver.bus_instance().to_string();
    let expected_ver = hub.host_ver.host_ver();

    // Replace hub's stub RpcServer with the real bus_handler so local
    // HostView runs through RpcServer::dispatch_local_with_slot(OP_MANAGE)
    // + ReplyCache + local_host_with_version, matching production serve_bus.
    hub.rpc.stop();
    let real_handler = Arc::new(
        crate::cli::remote_ops::bus_handler_with_restart_and_version(
            &qctx,
            None,
            Some(Arc::clone(&hub.host_ver)),
        )
        .unwrap(),
    );
    let real_rpc = Arc::new(serve_rpc(&hub.nc, "hub", real_handler, ALL_OPS).unwrap());

    let sock_path = control_socket_path(&hub.bus_dir);
    let lock_path = control_lock_path(&hub.bus_dir);
    let mut cfg = hub.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
    cfg.rpc = Arc::clone(&real_rpc);
    cfg.ctx_share = Some(share);
    cfg.serves_tasks = true;
    let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

    let (mut w, mut r) = connect_client(&sock_path);

    // 1. Full view with sliced host + fleet slices (`agents, tasks`).
    let view_req = ManageViewRequest {
        manage: agent_wire::ManageRequest {
            only: vec![agent_wire::Slice::Agents, agent_wire::Slice::Tasks],
            ..Default::default()
        },
        hosts: Vec::new(),
        local: false,
    };
    send_req(
        &mut w,
        &ControlRequest {
            id: 1,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::to_value(&view_req).unwrap()),
            },
        },
    );
    let resp = read_response(&mut r, "full view");
    assert!(resp.ok, "{resp:?}");
    assert_eq!(resp.bus_instance, expected_inst);
    assert_eq!(resp.host_ver, expected_ver);
    let view: agent_wire::ManageView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert_eq!(view.host, "hub");
    assert_eq!(
        view.hosts.len(),
        3,
        "expected hub + laptop + offline: {:?}",
        view.hosts
    );
    let hub_hv = view.hosts.iter().find(|h| h.host == "hub").unwrap();
    assert!(hub_hv.reachable);
    assert_eq!(hub_hv.bus_instance, expected_inst);
    assert_eq!(hub_hv.host_ver, expected_ver);
    assert!(hub_hv.agents.iter().any(|a| a.name == "hub-lead"));
    let leaf_hv = view.hosts.iter().find(|h| h.host == "laptop").unwrap();
    assert!(leaf_hv.reachable, "{leaf_hv:?}");
    assert!(leaf_hv.agents.iter().any(|a| a.name == "worker-laptop"));
    assert!(
        leaf_hv.history.is_empty(),
        "retain_slices must trim unrequested peer slices: {:?}",
        leaf_hv.history
    );
    assert_eq!(leaf_hv.slices, vec![agent_wire::Slice::Agents]);
    let offline_hv = view.hosts.iter().find(|h| h.host == "offline").unwrap();
    assert!(!offline_hv.reachable && !offline_hv.error.is_empty());
    assert_eq!(view.tasks_host, "hub");
    assert!(view.tasks_error.is_empty(), "{}", view.tasks_error);
    assert!(view.tasks.iter().any(|t| t.id == task_id));

    // 2. Per-host re-read (`hosts: ["laptop"]`, `only: [Agents]`) covers Effect::ReadHosts.
    let peer_only_req = ManageViewRequest {
        manage: agent_wire::ManageRequest {
            only: vec![agent_wire::Slice::Agents],
            ..Default::default()
        },
        hosts: vec!["laptop".into()],
        local: false,
    };
    send_req(
        &mut w,
        &ControlRequest {
            id: 2,
            op: ControlOp::Rpc {
                target: "HUB".into(), // explicit local host spelling allowed
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::to_value(&peer_only_req).unwrap()),
            },
        },
    );
    let resp = read_response(&mut r, "peer-only view");
    assert!(resp.ok, "{resp:?}");
    let view: agent_wire::ManageView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert_eq!(view.hosts.len(), 1);
    assert_eq!(view.hosts[0].host, "laptop");
    assert!(view.tasks.is_empty() && view.tasks_host.is_empty());

    // 3. `local: true` skips peers and fleet queries when `only` is empty.
    let local_req = ManageViewRequest {
        manage: agent_wire::ManageRequest::default(),
        hosts: Vec::new(),
        local: true,
    };
    send_req(
        &mut w,
        &ControlRequest {
            id: 3,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::to_value(&local_req).unwrap()),
            },
        },
    );
    let resp = read_response(&mut r, "local-only view");
    assert!(resp.ok, "{resp:?}");
    let view: agent_wire::ManageView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert_eq!(view.hosts.len(), 1);
    assert_eq!(view.hosts[0].host, "hub");
    assert!(view.tasks_host.is_empty());

    // 4. `local: true` with non-empty `hosts` fails cleanly.
    send_req(
        &mut w,
        &ControlRequest {
            id: 4,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::json!({"local": true, "hosts": ["laptop"]})),
            },
        },
    );
    let resp = read_response(&mut r, "local+hosts conflict");
    assert!(!resp.ok);
    assert!(
        resp.error.contains("local") && resp.error.contains("hosts"),
        "{}",
        resp.error
    );

    // 5. Non-local targets ("all", "tasks", "laptop") are rejected as local-only.
    for (req_id, bad_target) in [(5, "all"), (6, "tasks"), (7, "laptop")] {
        send_req(
            &mut w,
            &ControlRequest {
                id: req_id,
                op: ControlOp::Rpc {
                    target: bad_target.into(),
                    rpc: OP_VIEW.into(),
                    payload: None,
                },
            },
        );
        let resp = read_response(&mut r, "reject non-local target");
        assert!(!resp.ok, "target {bad_target:?} must be rejected");
        assert!(
            resp.error.contains("local-only"),
            "expected local-only error for {bad_target:?}: {}",
            resp.error
        );
    }

    // 6. L4 equivalence: CLI `assemble_view(..., live_bus: None)` on the
    //    same fixture produces an identical ManageView (ignoring `at` and
    //    the control.sock-only local version stamp).
    let eq_req = ManageViewRequest {
        manage: agent_wire::ManageRequest {
            sessions: DEFAULT_VIEW_SESSIONS,
            usage_budget_ms: DEFAULT_VIEW_USAGE_BUDGET_MS,
            only: vec![agent_wire::Slice::Agents, agent_wire::Slice::Tasks],
            ..Default::default()
        },
        hosts: Vec::new(),
        local: false,
    };
    send_req(
        &mut w,
        &ControlRequest {
            id: 8,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::to_value(&eq_req).unwrap()),
            },
        },
    );
    let op_resp = read_response(&mut r, "equivalence op view");
    assert!(op_resp.ok, "{op_resp:?}");
    let mut op_view: agent_wire::ManageView =
        serde_json::from_str(op_resp.data.unwrap().get()).unwrap();

    let mut cli_cfg = crate::cli::testenv::test_config(hub._dir.path());
    cli_cfg.host = "hub".into();
    let mut cli_ctx =
        crate::cli::root::Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    cli_ctx.base_cfg = Some(cli_cfg.clone());
    cli_ctx.set_cfg(cli_cfg);
    cli_ctx.set_store(Arc::clone(&hub.store));
    cli_ctx.set_termd(Arc::new(crate::cli::testenv::NoTerm));
    let hub_bus_dir = hub.bus_dir.clone();
    cli_ctx.set_bus_connect(move || connect_local(&hub_bus_dir, "hub"));
    // Seed bus settings so CLI `local_holds_task_store` sees hub as task store.
    std::fs::write(
        hub.bus_dir.join("settings.json"),
        serde_json::json!({
            "task_store": true,
            "remote_ops": ALL_OPS,
        })
        .to_string(),
    )
    .unwrap();
    let mut cli_view = crate::cli::manage::assemble_view(&cli_ctx, &eq_req, None, None)
        .expect("CLI assemble_view");
    assert_eq!(op_view.hosts[0].bus_instance, expected_inst);
    assert_eq!(op_view.hosts[0].host_ver, expected_ver);
    op_view.at.clear();
    cli_view.at.clear();
    op_view.hosts[0].bus_instance.clear();
    op_view.hosts[0].host_ver = 0;
    assert_eq!(
        cli_view, op_view,
        "CLI assemble_view and control.sock view must match structurally"
    );

    // 7. L1: whitespace-only `--host` is NOT trimmed and still fails validate_host.
    let ws_err = crate::cli::manage::assemble_view(
        &cli_ctx,
        &ManageViewRequest::default(),
        Some("   "),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{ws_err:#}").contains("invalid host") || format!("{ws_err:#}").contains("host"),
        "unexpected whitespace --host error: {ws_err:#}"
    );

    drop(w);
    drop(r);
    srv.stop();
    real_rpc.stop();
}

#[test]
fn control_sock_view_leaf_merges_remote_task_stores_and_preserves_live_conn() {
    let busd = require_busd();
    let (hub, leaf) = start_two_node_pair(busd);

    // First: no host advertises serves/tasks -> leaf view succeeds with
    // tasks_error populated.
    let leaf_share = node_ctx_share(&leaf);
    let sock_path = control_socket_path(&leaf.bus_dir);
    let lock_path = control_lock_path(&leaf.bus_dir);
    let mut cfg = leaf.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
    cfg.ctx_share = Some(leaf_share);
    cfg.serves_tasks = false;
    let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

    let (mut w, mut r) = connect_client(&sock_path);
    send_req(
        &mut w,
        &ControlRequest {
            id: 1,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::json!({
                    "only": ["tasks"],
                })),
            },
        },
    );
    let resp = read_response(&mut r, "view without task store");
    assert!(resp.ok, "{resp:?}");
    let view: agent_wire::ManageView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert!(view.tasks_host.is_empty());
    assert!(!view.tasks_error.is_empty(), "expected tasks_error");

    // Now advertise serves/tasks on hub, and wait deterministically on leaf's
    // liveliness subscription before calling view.
    let mut serves_sub = leaf
        .nc
        .follow_alive(&subject_serves("hub", OP_TASKS))
        .unwrap();
    leaf.nc.flush().unwrap();
    let _hub_serves_tasks = hub
        .nc
        .declare_alive(&subject_serves("hub", OP_TASKS))
        .unwrap();
    hub.nc.flush().unwrap();
    let (wait_ctx, _wc) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
    loop {
        let m = serves_sub
            .next_msg_ctx(&wait_ctx)
            .expect("leaf must see hub serves/tasks liveliness");
        if !m.is_delete() {
            break;
        }
    }
    drop(serves_sub);

    // Leaf calls `view` (borrowing shared `nc`, zero `bus.sock` reconnects).
    send_req(
        &mut w,
        &ControlRequest {
            id: 2,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::json!({
                    "only": ["agents", "tasks"],
                })),
            },
        },
    );
    let resp = read_response(&mut r, "leaf view with remote task store");
    assert!(resp.ok, "{resp:?}");
    let view: agent_wire::ManageView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert_eq!(view.host, "laptop");
    assert_eq!(view.tasks_host, "hub");
    assert!(view.tasks_error.is_empty(), "{}", view.tasks_error);
    assert!(view.tasks.iter().any(|t| t.id == "hub-t1"));

    // Subsequent remote RPC over the same control server MUST still succeed,
    // proving `assemble_view` never called `Conn::close()` on borrowed `nc`.
    send_req(
        &mut w,
        &ControlRequest {
            id: 3,
            op: ControlOp::Rpc {
                target: "hub".into(),
                rpc: OP_FLEET.into(),
                payload: None,
            },
        },
    );
    let resp = read_response(&mut r, "post-view remote RPC on shared nc");
    assert!(resp.ok, "shared nc must remain alive after view: {resp:?}");

    drop(w);
    drop(r);
    srv.stop();
}

#[test]
fn control_sock_view_is_strictly_local_not_in_all_ops_acls_or_remote_rpc() {
    // Zenoh hub & leaf ACLs never allow any local-only op.
    let peer = agent_bus::zconfig::LinkPeer {
        one_way: false,
        host: "laptop-2".into(),
        cn: "laptop-2".into(),
        cert_pem: String::new(),
    };
    let all_ops_vec: Vec<String> = ALL_OPS.iter().map(|s| (*s).to_string()).collect();
    let hub_acl_json = serde_json::to_string(&agent_bus::zconfig::hub_acl(
        "workstation",
        std::slice::from_ref(&peer),
        &all_ops_vec,
    ))
    .unwrap();
    let leaf_acl_json = serde_json::to_string(&agent_bus::zconfig::leaf_acl(
        "laptop-2",
        &peer,
        &all_ops_vec,
    ))
    .unwrap();
    for &op in LOCAL_ONLY_OPS {
        assert!(!ALL_OPS.contains(&op), "{op} must not be in ALL_OPS");
        assert!(
            !agent_bus::DEFAULT_REMOTE_OPS.contains(&op),
            "{op} must not be in DEFAULT_REMOTE_OPS"
        );
        assert!(
            !CONTROL_ALL_TARGET_OPS.contains(&op),
            "{op} must not be in CONTROL_ALL_TARGET_OPS"
        );
        assert!(
            !agent_bus::is_registered_rpc_op(op),
            "{op} must not be in RPC_OPS"
        );
        let needle = format!("/rpc/{op}");
        assert!(
            !hub_acl_json.contains(&needle),
            "hub_acl must not contain {needle}: {hub_acl_json}"
        );
        assert!(
            !leaf_acl_json.contains(&needle),
            "leaf_acl must not contain {needle}: {leaf_acl_json}"
        );
    }

    // Live two-node proof (L3): a remote peer sending a Zenoh RPC query for
    // every local-only op fails IMMEDIATELY (unanswered / ACL-denied, NOT a
    // 10s deadline timeout).
    let busd = require_busd();
    let (hub, leaf) = start_two_node_pair(busd);
    let sock_path = control_socket_path(&hub.bus_dir);
    let lock_path = control_lock_path(&hub.bus_dir);
    let mut cfg = hub.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
    cfg.ctx_share = Some(node_ctx_share(&hub));
    cfg.serves_tasks = true;
    let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

    let (mut w, mut r) = connect_client(&sock_path);
    let mut next_id = 1u64;
    for &op in LOCAL_ONLY_OPS {
        for bad_target in ["all", "tasks", "laptop"] {
            send_req(
                &mut w,
                &ControlRequest {
                    id: next_id,
                    op: ControlOp::Rpc {
                        target: bad_target.into(),
                        rpc: op.into(),
                        payload: None,
                    },
                },
            );
            let resp = read_response(&mut r, "reject non-local target");
            assert!(!resp.ok, "{op} with target {bad_target:?} must fail");
            assert!(
                resp.error.contains("local-only"),
                "{op} with target {bad_target:?}: {}",
                resp.error
            );
            next_id += 1;
        }
    }
    drop(w);
    drop(r);

    let client = RpcClient::new(leaf.nc.clone(), Duration::from_secs(10));
    for &op in LOCAL_ONLY_OPS {
        let (bctx, _cancel) =
            Context::with_timeout(&Context::background(), Duration::from_secs(10));
        let t0 = std::time::Instant::now();
        let remote_res = client.call_raw(&bctx, "hub", op, b"{}");
        let elapsed = t0.elapsed();
        let err = remote_res.expect_err(&format!(
            "remote peer Zenoh query for local-only op {op} must fail"
        ));
        assert!(
            agent_bus::is_unanswered(&err),
            "expected immediate unanswered refusal for {op}, got: {err:#}"
        );
        assert!(
            !agent_bus::is_deadline_exceeded(&err) && elapsed < Duration::from_secs(5),
            "local-only op {op} timed out ({elapsed:?}) instead of immediate refusal: {err:#}"
        );
    }

    srv.stop();
}

#[test]
fn control_sock_view_bounds_hosts_pool_shared_local_budget_defaults_and_reply_cap() {
    let busd = require_busd();
    let node = ControlTestNode::start_single("hub", busd);

    // M3: `RpcServer::acquire_local_slot()` and `dispatch_local` share the
    // exact same `MAX_LOCAL_IN_FLIGHT` (32) budget.
    {
        let mut guards = Vec::with_capacity(agent_bus::MAX_LOCAL_IN_FLIGHT);
        for _ in 0..agent_bus::MAX_LOCAL_IN_FLIGHT {
            guards.push(node.rpc.acquire_local_slot().unwrap());
        }
        let slot_err = node
            .rpc
            .acquire_local_slot()
            .err()
            .expect("33rd slot must fail");
        assert!(slot_err.contains("busy"), "{slot_err}");
        let dispatch_err = node
            .rpc
            .dispatch_local(&Context::background(), OP_FLEET, b"{}")
            .unwrap_err();
        assert!(dispatch_err.contains("busy"), "{dispatch_err}");
        drop(guards);
        // After releasing guards, local dispatch succeeds again.
        assert!(
            node.rpc
                .dispatch_local(&Context::background(), OP_FLEET, b"{}")
                .is_ok()
        );
    }

    // M4 reply cap helper advises narrowing `only`, `sessions`, or `history`.
    assert!(check_view_reply_limit(1024, MAX_CONTROL_RESP_LINE).is_ok());
    let cap_err = check_view_reply_limit(MAX_CONTROL_RESP_LINE, MAX_CONTROL_RESP_LINE).unwrap_err();
    assert!(
        cap_err.contains("only") && cap_err.contains("sessions") && cap_err.contains("history"),
        "{cap_err}"
    );

    let sock_path = control_socket_path(&node.bus_dir);
    let lock_path = control_lock_path(&node.bus_dir);
    let mut cfg = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
    cfg.ctx_share = Some(node_ctx_share(&node));
    let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

    let (mut w, mut r) = connect_client(&sock_path);

    // M4 + L5 + M3 cache: calling `view` with `{}` defaults `sessions` to 200
    // and `usage_budget_ms` to 2000, routes local HostView through
    // `RpcServer::dispatch_local_with_slot(OP_MANAGE)`, and hits the cache
    // on the second identical call.
    send_req(
        &mut w,
        &ControlRequest {
            id: 1,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::json!({"local": true})),
            },
        },
    );
    let r1 = read_response(&mut r, "view defaults + cache miss");
    assert!(r1.ok, "{r1:?}");
    assert_eq!(node.handler.manage_calls.load(Ordering::SeqCst), 1);
    let seen_req = node
        .handler
        .last_manage_req
        .lock()
        .unwrap()
        .clone()
        .unwrap();
    assert_eq!(seen_req.sessions, DEFAULT_VIEW_SESSIONS);
    assert_eq!(seen_req.usage_budget_ms, DEFAULT_VIEW_USAGE_BUDGET_MS);
    assert_eq!(seen_req.history, agent_wire::DEFAULT_HISTORY);
    assert_eq!(seen_req.stale_days, agent_wire::DEFAULT_STALE_DAYS);

    // Repeat identical call -> served from OP_MANAGE ReplyCache (no 2nd call).
    send_req(
        &mut w,
        &ControlRequest {
            id: 2,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::json!({"local": true})),
            },
        },
    );
    let r2 = read_response(&mut r, "view cache hit");
    assert!(r2.ok, "{r2:?}");
    assert_eq!(
        node.handler.manage_calls.load(Ordering::SeqCst),
        1,
        "second identical view must hit OP_MANAGE ReplyCache"
    );

    // `fresh: true` bypasses cache.
    send_req(
        &mut w,
        &ControlRequest {
            id: 3,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::json!({"local": true, "fresh": true})),
            },
        },
    );
    let r3 = read_response(&mut r, "view fresh bypass");
    assert!(r3.ok, "{r3:?}");
    assert_eq!(node.handler.manage_calls.load(Ordering::SeqCst), 2);

    // M2: `hosts.len() > MAX_VIEW_HOSTS` (65) is refused clearly.
    let too_many: Vec<String> = (1..=crate::cli::manage::MAX_VIEW_HOSTS + 1)
        .map(|i| format!("peer-{i:02}"))
        .collect();
    send_req(
        &mut w,
        &ControlRequest {
            id: 4,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::json!({"hosts": too_many, "only": ["agents"]})),
            },
        },
    );
    let r4 = read_response(&mut r, "view too many hosts");
    assert!(!r4.ok);
    assert!(
        r4.error.contains("too many hosts") && r4.error.contains("64"),
        "{}",
        r4.error
    );

    // M2: `hosts` with >8 peers runs through the bounded worker pool and
    // preserves exact requested order.
    let twelve: Vec<String> = (1..=12).map(|i| format!("peer-{i:02}")).collect();
    send_req(
        &mut w,
        &ControlRequest {
            id: 5,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::json!({"hosts": twelve, "only": ["agents"]})),
            },
        },
    );
    let r5 = read_response(&mut r, "view 12 peers pooled");
    assert!(r5.ok, "{r5:?}");
    let view: agent_wire::ManageView = serde_json::from_str(r5.data.unwrap().get()).unwrap();
    let got_hosts: Vec<String> = view.hosts.into_iter().map(|h| h.host).collect();
    assert_eq!(
        got_hosts, twelve,
        "bounded worker pool must preserve host order"
    );

    drop(w);
    drop(r);
    srv.stop();
}

#[test]
fn control_sock_spoke_view_rpc_fleet_roster_and_stream_discover_transitive_mixed_case_peer() {
    let busd = require_busd();

    // Hub + two spokes (`tablet` and `Spoke-M2`). Neither spoke trusts the
    // other directly — both trust ONLY `hub` in their static `peers/` dir.
    let hub_dir = short_tempdir();
    let hub_bus = hub_dir.path().join("bus");
    std::fs::create_dir_all(&hub_bus).unwrap();
    std::fs::set_permissions(&hub_bus, std::fs::Permissions::from_mode(0o700)).unwrap();

    let tablet_dir = short_tempdir();
    let tablet_bus = tablet_dir.path().join("bus");
    std::fs::create_dir_all(&tablet_bus).unwrap();
    std::fs::set_permissions(&tablet_bus, std::fs::Permissions::from_mode(0o700)).unwrap();

    let m2_dir = short_tempdir();
    let m2_bus = m2_dir.path().join("bus");
    std::fs::create_dir_all(&m2_bus).unwrap();
    std::fs::set_permissions(&m2_bus, std::fs::Permissions::from_mode(0o700)).unwrap();

    let hub_id = init_identity(&hub_bus, "hub").unwrap();
    let tablet_id = init_identity(&tablet_bus, "tablet").unwrap();
    let m2_id = init_identity(&m2_bus, "Spoke-M2").unwrap();
    trust_peer(&hub_bus, tablet_id.public_bundle("")).unwrap();
    trust_peer(&hub_bus, m2_id.public_bundle("")).unwrap();

    let hub_d = start_daemon(DaemonConfig {
        dir: hub_bus.clone(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:0".into(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    let hub_bundle = hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr()));
    trust_peer(&tablet_bus, hub_bundle.clone()).unwrap();
    trust_peer(&m2_bus, hub_bundle).unwrap();

    let tablet_d = start_daemon(DaemonConfig {
        dir: tablet_bus.clone(),
        host: "tablet".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    let m2_d = start_daemon(DaemonConfig {
        dir: m2_bus.clone(),
        host: "Spoke-M2".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();

    let _hub = ControlTestNode::finish(hub_dir, hub_bus, hub_d, "hub", ALL_OPS, false);
    let tablet = ControlTestNode::finish(tablet_dir, tablet_bus, tablet_d, "tablet", ALL_OPS, true);
    let m2 = ControlTestNode::finish(m2_dir, m2_bus, m2_d, "Spoke-M2", ALL_OPS, true);

    // Advertise `serves/stream` on `Spoke-M2` for the LinkTracker check below.
    let _m2_stream_tok = m2
        .nc
        .declare_alive(&subject_serves("Spoke-M2", OP_STREAM))
        .unwrap();
    m2.nc.flush_timeout(TEST_TIMEOUT).unwrap();

    // Event-driven waits on `tablet`: hub + Spoke-M2 queryables & alive tokens visible.
    tablet
        .nc
        .wait_queryable(
            &agent_bus::subject_rpc_from("Spoke-M2", OP_MANAGE, "tablet"),
            TEST_TIMEOUT,
        )
        .expect("Spoke-M2 OP_MANAGE queryable on tablet");
    tablet
        .nc
        .wait_queryable(
            &agent_bus::subject_rpc_from("Spoke-M2", agent_bus::OP_ROSTER, "tablet"),
            TEST_TIMEOUT,
        )
        .expect("Spoke-M2 OP_ROSTER queryable on tablet");
    tablet
        .nc
        .wait_queryable(
            &agent_bus::subject_rpc_from("hub", OP_MANAGE, "tablet"),
            TEST_TIMEOUT,
        )
        .expect("hub OP_MANAGE queryable on tablet");

    let mut alive_sub = tablet.nc.follow_alive(&subject_alive("*")).unwrap();
    let (wctx, _wcancel) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
    let mut seen_alive = BTreeSet::new();
    while !(seen_alive.contains("hub") && seen_alive.contains("Spoke-M2")) {
        let msg = alive_sub
            .next_msg_ctx(&wctx)
            .expect("hub + Spoke-M2 alive tokens on tablet");
        if !msg.is_delete() {
            let h = agent_bus::host_of_key(&msg.subject, "alive");
            if !h.is_empty() {
                seen_alive.insert(h.to_string());
            }
        }
    }
    let _ = alive_sub.unsubscribe();

    // Verify `tablet`'s static `peers/` has ONLY `hub` (not `Spoke-M2`).
    let tablet_peers: Vec<String> = agent_bus::load_peers(&tablet.bus_dir)
        .unwrap()
        .into_iter()
        .map(|p| p.host)
        .collect();
    assert_eq!(tablet_peers, vec!["hub"]);

    let share = node_ctx_share(&tablet);
    let sock_path = control_socket_path(&tablet.bus_dir);
    let mut cfg = tablet.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
    cfg.ctx_share = Some(share);
    let mut srv = ControlServer::start_with_lock(&sock_path, None, cfg).unwrap();

    let (mut w, mut r) = connect_client(&sock_path);

    // 1. Unfiltered `OP_VIEW {}` on spoke `tablet` discovers `hub` AND transitive `Spoke-M2`.
    send_req(
        &mut w,
        &ControlRequest {
            id: 1,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::json!({"only": ["agents"]})),
            },
        },
    );
    let r1 = read_response(&mut r, "spoke unfiltered view");
    assert!(r1.ok, "{r1:?}");
    let view: agent_wire::ManageView = serde_json::from_str(r1.data.unwrap().get()).unwrap();
    let host_names: Vec<&str> = view.hosts.iter().map(|h| h.host.as_str()).collect();
    assert_eq!(
        host_names,
        vec!["tablet", "hub", "Spoke-M2"],
        "spoke unfiltered OP_VIEW must include transitive live peer Spoke-M2: {:?}",
        view.hosts
    );
    let m2_hv = view.hosts.iter().find(|h| h.host == "Spoke-M2").unwrap();
    assert!(m2_hv.reachable, "{m2_hv:?}");
    assert!(m2_hv.agents.iter().any(|a| a.name == "worker-Spoke-M2"));

    // 2. Filtered `OP_VIEW {"hosts": ["spoke-m2"]}` (lowercased!) folds to canonical `"Spoke-M2"`.
    send_req(
        &mut w,
        &ControlRequest {
            id: 2,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::json!({"hosts": ["spoke-m2"], "only": ["agents"]})),
            },
        },
    );
    let r2 = read_response(&mut r, "spoke mixed-case filtered view");
    assert!(r2.ok, "{r2:?}");
    let view2: agent_wire::ManageView = serde_json::from_str(r2.data.unwrap().get()).unwrap();
    assert_eq!(view2.hosts.len(), 1);
    assert_eq!(view2.hosts[0].host, "Spoke-M2");
    assert!(view2.hosts[0].reachable, "{:?}", view2.hosts[0]);

    // 3. Direct control.sock RPC with lowercased target `"spoke-m2"` folds to `"Spoke-M2"`.
    send_req(
        &mut w,
        &ControlRequest {
            id: 3,
            op: ControlOp::Rpc {
                target: "spoke-m2".into(),
                rpc: OP_FLEET.into(),
                payload: None,
            },
        },
    );
    let r3 = read_response(&mut r, "spoke lowercased RPC target");
    assert!(r3.ok, "{r3:?}");
    let fh: FleetHost = serde_json::from_str(r3.data.unwrap().get()).unwrap();
    assert_eq!(fh.host, "Spoke-M2");

    drop(w);
    drop(r);
    srv.stop();

    // 4. CLI `fleet::gather_view` and `roster::gather_rosters` on spoke `tablet`
    //    discover transitive `Spoke-M2` via `rmux/*/alive`.
    let mut cli_cfg = crate::cli::testenv::test_config(tablet._dir.path());
    cli_cfg.host = "tablet".into();
    let mut cli_ctx =
        crate::cli::root::Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    cli_ctx.base_cfg = Some(cli_cfg.clone());
    cli_ctx.set_cfg(cli_cfg);
    cli_ctx.set_store(Arc::clone(&tablet.store));
    cli_ctx.set_termd(Arc::new(crate::cli::testenv::NoTerm));
    let tablet_bus_for_cli = tablet.bus_dir.clone();
    cli_ctx.set_bus_connect(move || connect_local(&tablet_bus_for_cli, "tablet"));

    let fleet_view = crate::cli::fleet::gather_view(&cli_ctx, false).expect("spoke gather_view");
    let fleet_hosts: Vec<&str> = fleet_view.hosts.iter().map(|h| h.host.as_str()).collect();
    assert_eq!(
        fleet_hosts,
        vec!["tablet", "hub", "Spoke-M2"],
        "agent fleet on spoke must discover Spoke-M2: {:?}",
        fleet_view.hosts
    );
    assert!(
        fleet_view
            .hosts
            .iter()
            .find(|h| h.host == "Spoke-M2")
            .unwrap()
            .reachable
    );

    let rosters = crate::cli::roster::gather_rosters(&cli_ctx, "").expect("spoke gather_rosters");
    let roster_hosts: Vec<&str> = rosters.iter().map(|h| h.host.as_str()).collect();
    assert_eq!(
        roster_hosts,
        vec!["tablet", "hub", "Spoke-M2"],
        "agent roster on spoke must discover Spoke-M2: {rosters:?}"
    );
    assert!(
        rosters
            .iter()
            .find(|h| h.host == "Spoke-M2")
            .unwrap()
            .read()
    );

    // 5. Real `StreamDialer` / `LinkTracker` on spoke `tablet` (only `hub.json` in `peers/`)
    //    case-folds lowercased `"spoke-m2"` -> `"Spoke-M2"` cleanly with zero `NoHost`.
    let dialer = agent_bus::StreamDialer::start(
        "tablet",
        Some(tablet.bus_dir.clone()),
        connect_local(&tablet.bus_dir, "tablet").unwrap(),
        connect_local(&tablet.bus_dir, "tablet").unwrap(),
    )
    .unwrap();
    let link_sub = dialer.subscribe_links();
    let deadline = std::time::Instant::now() + TEST_TIMEOUT;
    loop {
        let (canon, gate) = dialer.tracker().check_dial_gate("spoke-m2", "termd/agents");
        if canon == "Spoke-M2" && gate.is_ok() {
            break;
        }
        let rem = deadline.saturating_duration_since(std::time::Instant::now());
        assert!(
            !rem.is_zero(),
            "LinkTracker on spoke never resolved spoke-m2 -> Spoke-M2 ready: canon={canon:?} gate={gate:?}"
        );
        let _ = link_sub.recv_timeout(rem);
    }
    drop(link_sub);
    dialer.stop();
}
