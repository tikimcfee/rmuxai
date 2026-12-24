//! Tests for control.sock event subscriptions, unsubscribe/resubscribe, remote hub degradation, and alive-host parsing.

use super::*;

#[test]
fn control_sock_events_subscribe_post_bump_ordering_and_remote_events() {
    let busd = require_busd();
    let (hub, leaf) = start_two_node_pair(busd);
    let sock_path = control_socket_path(&hub.bus_dir);
    let lock_path = control_lock_path(&hub.bus_dir);
    let mut srv = ControlServer::start_with_lock(
        &sock_path,
        Some(&lock_path),
        hub.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
    )
    .unwrap();

    // Wait until remote hub sees laptop's put subscriptions across the link.
    leaf.nc
        .wait_matching(&subject_changed("laptop"), TEST_TIMEOUT)
        .expect("hub subscribed to laptop events");

    let (mut w, mut r) = connect_client(&sock_path);
    send_req(
        &mut w,
        &ControlRequest {
            id: 1,
            op: ControlOp::EventsSubscribe { hosts: Vec::new() },
        },
    );
    let sub_resp = read_response(&mut r, "events_subscribe");
    assert!(sub_resp.ok, "{sub_resp:?}");
    let start_ver = sub_resp.host_ver;
    let hub_inst = hub.host_ver.bus_instance().to_string();
    assert_eq!(sub_resp.bus_instance, hub_inst);

    // Expect connected(start) right after OK reply.
    let conn_ev = wait_bus_event(
        &mut r,
        |e| matches!(e.event, KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_START),
        "connected(start)",
    );
    assert!(conn_ev.bus_instance.is_empty() && conn_ev.host_ver == 0);

    // Publish rapid burst of all 7 own-host event kinds on hub.
    let at = time_now();
    publish_status(
        &hub.nc,
        &StatusEvent {
            host: "hub".into(),
            agent: "w1".into(),
            status: "processing".into(),
            at,
            ..Default::default()
        },
    )
    .unwrap();
    publish_agent_change(
        &hub.nc,
        &AgentChangeEvent {
            host: "hub".into(),
            agent: "w1".into(),
            change: AGENT_CHANGE_SPAWNED.into(),
            at,
            ..Default::default()
        },
    )
    .unwrap();
    publish_focus(
        &hub.nc,
        &FocusEvent {
            host: "hub".into(),
            agent: "w1".into(),
            session: "agent-w1".into(),
            at,
            by: "person".into(),
        },
    )
    .unwrap();
    publish_client_focus(
        &hub.nc,
        &ClientFocus {
            host: "hub".into(),
            target_host: "hub".into(),
            client: "wall".into(),
            ns: "agents".into(),
            terminal: "agent-w1".into(),
            session: "agent-w1".into(),
            agent: Some("w1".into()),
            for_bot: None,
            at,
            cleared: false,
        },
    )
    .unwrap();
    publish_message_line(
        &hub.nc,
        &MessageLine {
            r#type: LINE_MESSAGE.into(),
            id: 1,
            msg: "hub:1".into(),
            origin: "hub".into(),
            from: "person@hub".into(),
            to: "w1@hub".into(),
            at,
            state: MESSAGE_TYPED.into(),
            via: VIA_LOCAL.into(),
            preview: "hello".into(),
        },
    )
    .unwrap();
    publish_session(
        &hub.nc,
        &SessionEvent {
            host: "hub".into(),
            harness: "claude".into(),
            session_id: "s1".into(),
            event: "Stop".into(),
            status: "idle".into(),
            agent: "w1".into(),
            at,
        },
    )
    .unwrap();
    publish_changed(
        &hub.nc,
        &ChangedEvent {
            host: "hub".into(),
            what: CHANGED_FRICTION.into(),
            id: "9".into(),
            at,
        },
    )
    .unwrap();
    hub.nc.flush().unwrap();
    assert_eq!(
        hub.host_ver.wait_ver(start_ver + 7, TEST_TIMEOUT),
        start_ver + 7
    );

    let mut own_events = Vec::new();
    while own_events.len() < 7 {
        let ev = wait_bus_event(
            &mut r,
            |e| {
                !matches!(
                    e.event,
                    KindedEvent::Alive { .. } | KindedEvent::Connected { .. }
                )
            },
            "own-host burst event",
        );
        own_events.push(ev);
    }
    let got_vers: Vec<u64> = own_events.iter().map(|e| e.host_ver).collect();
    let want_vers: Vec<u64> = ((start_ver + 1)..=(start_ver + 7)).collect();
    assert_eq!(
        got_vers, want_vers,
        "strict monotonic post-bump host_ver required"
    );
    assert!(
        own_events.iter().all(|e| e.bus_instance == hub_inst),
        "every own-host event must stamp bus_instance"
    );
    assert!(matches!(own_events[0].event, KindedEvent::Status(_)));
    assert!(matches!(own_events[1].event, KindedEvent::Agent(_)));
    assert!(matches!(own_events[2].event, KindedEvent::Focus(_)));
    assert!(matches!(own_events[3].event, KindedEvent::ClientFocus(_)));
    assert!(matches!(own_events[4].event, KindedEvent::Message(_)));
    assert!(matches!(own_events[5].event, KindedEvent::Session(_)));
    assert!(matches!(own_events[6].event, KindedEvent::Changed(_)));

    // Publish remote focus + status + client_focus on laptop -> arrive with
    // unstamped bus_instance/host_ver, and NO duplicate own-host events intervened.
    publish_focus(
        &leaf.nc,
        &FocusEvent {
            host: "laptop".into(),
            agent: "dev".into(),
            session: "agent-dev".into(),
            at,
            by: "person".into(),
        },
    )
    .unwrap();
    publish_client_focus(
        &leaf.nc,
        &ClientFocus {
            host: "laptop".into(),
            target_host: "hub".into(),
            client: "wall-mac".into(),
            ns: "agents".into(),
            terminal: "agent-w1".into(),
            session: "agent-w1".into(),
            agent: Some("w1".into()),
            for_bot: None,
            at,
            cleared: false,
        },
    )
    .unwrap();
    leaf.nc.flush().unwrap();

    let rem_focus = wait_bus_event(
        &mut r,
        |e| matches!(e.event, KindedEvent::Focus(ref f) if f.host == "laptop"),
        "remote focus",
    );
    assert!(rem_focus.bus_instance.is_empty() && rem_focus.host_ver == 0);
    let rem_cf = wait_bus_event(
        &mut r,
        |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.host == "laptop"),
        "remote client_focus",
    );
    assert!(rem_cf.bus_instance.is_empty() && rem_cf.host_ver == 0);

    // Host filter test: subscribe only to `laptop`; own-host hub events are filtered out.
    let (mut w2, mut r2) = connect_client(&sock_path);
    send_req(
        &mut w2,
        &ControlRequest {
            id: 1,
            op: ControlOp::EventsSubscribe {
                hosts: vec!["laptop".into()],
            },
        },
    );
    assert!(read_response(&mut r2, "filtered subscribe").ok);
    publish_changed(
        &hub.nc,
        &ChangedEvent {
            host: "hub".into(),
            what: CHANGED_FRICTION.into(),
            id: "ignored".into(),
            at,
        },
    )
    .unwrap();
    hub.nc.flush().unwrap();
    publish_changed(
        &leaf.nc,
        &ChangedEvent {
            host: "laptop".into(),
            what: CHANGED_FRICTION.into(),
            id: "wanted".into(),
            at,
        },
    )
    .unwrap();
    leaf.nc.flush().unwrap();
    let got_filtered = wait_bus_event(
        &mut r2,
        |e| matches!(e.event, KindedEvent::Changed(_)),
        "filtered remote changed",
    );
    assert!(
        matches!(got_filtered.event, KindedEvent::Changed(ref c) if c.host == "laptop" && c.id == "wanted"),
        "own-host event leaked through laptop-only filter: {got_filtered:?}"
    );

    drop(w);
    drop(r);
    drop(w2);
    drop(r2);
    srv.stop();
}

#[test]
fn control_sock_remote_hub_failure_degrades_status_and_flood_stops_cleanly() {
    let busd = require_busd();
    let node = ControlTestNode::start_single("hub", busd);
    let sock_path = control_socket_path(&node.bus_dir);
    let lock_path = control_lock_path(&node.bus_dir);

    // Part 1 (L7): use a dedicated connection for ControlServer so closing
    // it unexpectedly fails `RemoteEventsHub`'s subscription.
    let nc_ctl = connect_local(&node.bus_dir, "hub").unwrap();
    let mut cfg = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
    cfg.nc = nc_ctl.clone();
    let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();
    let status = srv.status_handle();
    assert!(status.is_serving());
    assert_eq!(status.status_label(), "serving");

    let (mut w, mut r) = connect_client(&sock_path);
    send_req(
        &mut w,
        &ControlRequest {
            id: 1,
            op: ControlOp::EventsSubscribe { hosts: Vec::new() },
        },
    );
    assert!(read_response(&mut r, "l7 subscribe").ok);
    let _ = wait_bus_event(
        &mut r,
        |e| matches!(e.event, KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_START),
        "l7 connected(start)",
    );

    nc_ctl.close();
    let dropped = wait_bus_event(
        &mut r,
        |e| matches!(e.event, KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_DROPPED),
        "l7 connected(dropped)",
    );
    assert!(dropped.bus_instance.is_empty() && dropped.host_ver == 0);
    let reason = status
        .wait_degraded(TEST_TIMEOUT)
        .expect("status handle must record remote event hub failure");
    assert!(!reason.is_empty());
    assert!(!status.is_serving());
    let label = status.status_label();
    assert!(
        label.starts_with("degraded: remote events stopped: "),
        "unexpected status label: {label:?}"
    );
    let info = crate::cli::bus::BusInfo {
        control_serving: status.is_serving(),
        control_status: label.clone(),
        ..Default::default()
    };
    assert_eq!(crate::cli::bus::control_status_label(&info), label);

    drop(w);
    drop(r);
    srv.stop();

    // Part 2 (L8): a tight newline flood cannot hold off `ControlServer::stop`.
    let mut srv2 = ControlServer::start_with_lock(
        &sock_path,
        Some(&lock_path),
        node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES),
    )
    .unwrap();
    let st2 = srv2.status_handle();
    let mut flood_sock = UnixStream::connect(&sock_path).unwrap();
    assert_eq!(st2.wait_active_conns(1, TEST_TIMEOUT), 1);
    let flooder = std::thread::spawn(move || {
        let chunk = vec![b'\n'; 4096];
        while flood_sock.write_all(&chunk).is_ok() {}
    });
    // Stopping the server while the client blasts bare newlines must return promptly.
    srv2.stop();
    flooder.join().unwrap();
}

#[test]
fn control_sock_events_unsubscribe_stops_events_preserves_focus_and_allows_resubscribe() {
    let busd = require_busd();
    let node = ControlTestNode::start_single("hub", busd);

    let sock_path = control_socket_path(&node.bus_dir);
    let lock_path = control_lock_path(&node.bus_dir);
    let cfg = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
    let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

    let (mut w, mut r) = connect_client(&sock_path);

    // 1. Set client focus owned by this connection.
    send_req(
        &mut w,
        &ControlRequest {
            id: 1,
            op: ControlOp::FocusSet {
                client: "wall".into(),
                target_host: "hub".into(),
                ns: "agents".into(),
                terminal: "agent-lead".into(),
                session: "agent-lead".into(),
                agent: Some("lead".into()),
                for_bot: None,
            },
        },
    );
    let focus_resp = read_response(&mut r, "focus_set");
    assert!(focus_resp.ok, "{focus_resp:?}");
    assert!(
        node.store.get_host_state("focus/wall").unwrap().is_some(),
        "focus/wall should be persisted before unsubscribe"
    );

    // 2. Subscribe to own-host events and verify live events arrive.
    send_req(
        &mut w,
        &ControlRequest {
            id: 2,
            op: ControlOp::EventsSubscribe {
                hosts: vec!["hub".into()],
            },
        },
    );
    let sub_resp = read_response(&mut r, "events_subscribe");
    assert!(sub_resp.ok, "{sub_resp:?}");
    let start_ev = read_event(&mut r, "connected start");
    assert!(matches!(
        start_ev.event,
        KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_START
    ));

    let ver_before = node.host_ver.host_ver();
    publish_changed(
        &node.nc,
        &ChangedEvent {
            host: "hub".into(),
            what: CHANGED_FRICTION.into(),
            id: "1".into(),
            at: agent_bus::time_now(),
        },
    )
    .unwrap();
    let ev1 = wait_bus_event(
        &mut r,
        |ev| matches!(&ev.event, KindedEvent::Changed(c) if c.what == CHANGED_FRICTION && c.id == "1"),
        "live changed while subscribed",
    );
    assert!(ev1.host_ver > ver_before);

    // 3. Unsubscribe -> OK reply stamped with local (bus_instance, host_ver),
    //    connection stays open, owned focus stays intact.
    send_req(
        &mut w,
        &ControlRequest {
            id: 3,
            op: ControlOp::EventsUnsubscribe,
        },
    );
    let unsub_resp = read_response(&mut r, "events_unsubscribe");
    assert!(unsub_resp.ok, "{unsub_resp:?}");
    assert_eq!(unsub_resp.id, 3);
    assert_eq!(unsub_resp.bus_instance, node.host_ver.bus_instance());
    assert!(unsub_resp.host_ver >= ev1.host_ver);

    // Owned focus record is NOT cleared by events_unsubscribe.
    assert!(
        node.store.get_host_state("focus/wall").unwrap().is_some(),
        "events_unsubscribe must preserve owned focus records"
    );

    // Idempotent when already unsubscribed.
    send_req(
        &mut w,
        &ControlRequest {
            id: 4,
            op: ControlOp::EventsUnsubscribe,
        },
    );
    let unsub2 = read_response(&mut r, "events_unsubscribe idempotent");
    assert!(unsub2.ok, "{unsub2:?}");

    // Publish a changed event and wait deterministically on HostVersionState
    // until the funnel has processed it, then run a synchronous OP_FLEET RPC
    // barrier on the same connection: the very next frame on the socket MUST
    // be the OP_FLEET reply, with zero bus event frames delivered.
    let target_ver = node.host_ver.host_ver() + 1;
    publish_changed(
        &node.nc,
        &ChangedEvent {
            host: "hub".into(),
            what: CHANGED_FRICTION.into(),
            id: "2".into(),
            at: agent_bus::time_now(),
        },
    )
    .unwrap();
    assert!(
        node.host_ver.wait_ver(target_ver, TEST_TIMEOUT) >= target_ver,
        "funnel should process published changed event"
    );
    send_req(
        &mut w,
        &ControlRequest {
            id: 5,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_FLEET.into(),
                payload: Some(serde_json::json!({})),
            },
        },
    );
    let next_frame = read_json(&mut r, "rpc reply after unsubscribe");
    assert_eq!(
        next_frame.get("id").and_then(|v| v.as_u64()),
        Some(5),
        "expected OP_FLEET reply with zero events delivered after unsubscribe, got: {next_frame}"
    );
    let fleet_resp: ControlResponse = serde_json::from_value(next_frame).unwrap();
    assert!(fleet_resp.ok, "{fleet_resp:?}");

    // 4. Re-subscribe on the SAME connection -> receives connected(start)
    //    and subsequent live events again.
    send_req(
        &mut w,
        &ControlRequest {
            id: 6,
            op: ControlOp::EventsSubscribe {
                hosts: vec!["hub".into()],
            },
        },
    );
    let resub_resp = read_response(&mut r, "events_subscribe again");
    assert!(resub_resp.ok, "{resub_resp:?}");
    let restart_ev = read_event(&mut r, "connected start after resubscribe");
    assert!(matches!(
        restart_ev.event,
        KindedEvent::Connected { ref reason, .. } if reason == CONNECTED_START
    ));

    publish_changed(
        &node.nc,
        &ChangedEvent {
            host: "hub".into(),
            what: CHANGED_FRICTION.into(),
            id: "3".into(),
            at: agent_bus::time_now(),
        },
    )
    .unwrap();
    let ev3 = wait_bus_event(
        &mut r,
        |ev| matches!(&ev.event, KindedEvent::Changed(c) if c.what == CHANGED_FRICTION && c.id == "3"),
        "live changed after resubscribe",
    );
    assert!(ev3.host_ver >= target_ver);

    drop(w);
    drop(r);
    srv.stop();
}

#[test]
fn initial_alive_hosts_from_check_keeps_partial_keys_on_timeout() {
    let timeout_err = Err(agent_bus::AliveTimeoutError {
        key: subject_alive("*"),
        detail: "Timeout".into(),
        partial_keys: vec![subject_alive("hub"), subject_alive("leaf")],
    }
    .into());
    assert_eq!(
        initial_alive_hosts_from_check(timeout_err),
        BTreeSet::from(["hub".to_string(), "leaf".to_string()])
    );

    assert!(initial_alive_hosts_from_check(Err(anyhow::anyhow!("session closed"))).is_empty());
}
