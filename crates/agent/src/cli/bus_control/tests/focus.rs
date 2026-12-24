//! Tests for control.sock focus_set, focus_clear, EOF auto-clear, reclaim safety, and startup stale cleanup.

use super::*;

#[test]
fn control_sock_focus_set_clear_eof_autoclear_and_reclaim_safety() {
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

    // Observer subscribes to events so we deterministically see ClientFocus events.
    let (mut obs_w, mut obs_r) = connect_client(&sock_path);
    send_req(
        &mut obs_w,
        &ControlRequest {
            id: 1,
            op: ControlOp::EventsSubscribe { hosts: Vec::new() },
        },
    );
    assert!(read_response(&mut obs_r, "obs subscribe").ok);

    // 1. Client A sets focus -> stored + ClientFocus event emitted.
    let (mut a_w, mut a_r) = connect_client(&sock_path);
    send_req(
        &mut a_w,
        &ControlRequest {
            id: 10,
            op: ControlOp::FocusSet {
                client: "wall-1".into(),
                target_host: String::new(),
                ns: "agents".into(),
                terminal: "agent-worker".into(),
                session: String::new(),
                agent: Some("worker".into()),
                for_bot: None,
            },
        },
    );
    let resp = read_response(&mut a_r, "focus_set A");
    assert!(resp.ok, "{resp:?}");
    assert_eq!(resp.bus_instance, node.host_ver.bus_instance());
    let stored = agent_fleet::client_focus::get(&node.store, "hub", "wall-1").unwrap();
    assert!(!stored.cleared && stored.agent.as_deref() == Some("worker"));
    let ev = wait_bus_event(
        &mut obs_r,
        |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.client == "wall-1" && !c.cleared),
        "focus_set event",
    );
    assert_eq!(ev.bus_instance, node.host_ver.bus_instance());
    assert!(ev.host_ver > 1);

    // 2. Client A drops socket -> immediately auto-cleared in store + cleared event emitted.
    drop(a_w);
    drop(a_r);
    let clear_ev = wait_bus_event(
        &mut obs_r,
        |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.client == "wall-1" && c.cleared),
        "eof auto-clear event",
    );
    assert_eq!(clear_ev.bus_instance, node.host_ver.bus_instance());
    let stored_after = agent_fleet::client_focus::get(&node.store, "hub", "wall-1").unwrap();
    assert!(stored_after.cleared, "focus must be cleared on EOF");

    // 3. Reclaim safety: A2 sets wall-1, B reclaims wall-1, A2 drops -> B's focus stays intact.
    let (mut a2_w, mut a2_r) = connect_client(&sock_path);
    send_req(
        &mut a2_w,
        &ControlRequest {
            id: 20,
            op: ControlOp::FocusSet {
                client: "wall-1".into(),
                target_host: "hub".into(),
                ns: "agents".into(),
                terminal: "term-a".into(),
                session: "term-a".into(),
                agent: None,
                for_bot: None,
            },
        },
    );
    assert!(read_response(&mut a2_r, "focus_set A2").ok);
    let _ = wait_bus_event(
        &mut obs_r,
        |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.terminal == "term-a"),
        "A2 focus event",
    );

    let (mut b_w, mut b_r) = connect_client(&sock_path);
    send_req(
        &mut b_w,
        &ControlRequest {
            id: 21,
            op: ControlOp::FocusSet {
                client: "wall-1".into(),
                target_host: "hub".into(),
                ns: "agents".into(),
                terminal: "term-b".into(),
                session: "term-b".into(),
                agent: None,
                for_bot: None,
            },
        },
    );
    assert!(read_response(&mut b_r, "focus_set B").ok);
    let _ = wait_bus_event(
        &mut obs_r,
        |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.terminal == "term-b"),
        "B reclaim focus event",
    );

    // Drop A2 and wait until active_conns drops from 3 (obs+A2+B) to 2 (obs+B).
    let status = srv.status_handle();
    drop(a2_w);
    drop(a2_r);
    assert_eq!(status.wait_active_conns(2, TEST_TIMEOUT), 2);

    // Publish a sentinel changed event to flush the FIFO funnel past A2's teardown;
    // assert no cleared ClientFocus for wall-1 arrived before the sentinel!
    publish_changed(
        &node.nc,
        &ChangedEvent {
            host: "hub".into(),
            what: CHANGED_FRICTION.into(),
            id: "reclaim-barrier".into(),
            at: time_now(),
        },
    )
    .unwrap();
    node.nc.flush().unwrap();
    loop {
        let v = read_json(&mut obs_r, "reclaim barrier check");
        if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
            let ev: ControlEvent = serde_json::from_value(v).unwrap();
            if let KindedEvent::ClientFocus(ref cf) = ev.event {
                assert!(
                    !(cf.client == "wall-1" && cf.cleared),
                    "closing A2 clobbered B's reclaimed focus: {cf:?}"
                );
            }
            if matches!(ev.event, KindedEvent::Changed(ref c) if c.id == "reclaim-barrier") {
                break;
            }
        }
    }
    let still_b = agent_fleet::client_focus::get(&node.store, "hub", "wall-1").unwrap();
    assert!(
        !still_b.cleared && still_b.terminal == "term-b",
        "{still_b:?}"
    );

    // Now B closes -> wall-1 clears immediately.
    drop(b_w);
    drop(b_r);
    let _ = wait_bus_event(
        &mut obs_r,
        |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.client == "wall-1" && c.cleared),
        "B close clears wall-1",
    );
    assert!(
        agent_fleet::client_focus::get(&node.store, "hub", "wall-1")
            .unwrap()
            .cleared
    );

    // 4. Explicit FocusClear removes ownership so subsequent EOF does not emit a second clear.
    let (mut c_w, mut c_r) = connect_client(&sock_path);
    send_req(
        &mut c_w,
        &ControlRequest {
            id: 30,
            op: ControlOp::FocusSet {
                client: "wall-2".into(),
                target_host: "hub".into(),
                ns: "agents".into(),
                terminal: "term-c".into(),
                session: "term-c".into(),
                agent: None,
                for_bot: None,
            },
        },
    );
    assert!(read_response(&mut c_r, "focus_set C").ok);
    send_req(
        &mut c_w,
        &ControlRequest {
            id: 31,
            op: ControlOp::FocusClear {
                client: "wall-2".into(),
            },
        },
    );
    assert!(read_response(&mut c_r, "focus_clear C").ok);
    let _ = wait_bus_event(
        &mut obs_r,
        |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.client == "wall-2" && c.cleared),
        "explicit clear event",
    );
    drop(c_w);
    drop(c_r);
    assert_eq!(status.wait_active_conns(1, TEST_TIMEOUT), 1);
    publish_changed(
        &node.nc,
        &ChangedEvent {
            host: "hub".into(),
            what: CHANGED_FRICTION.into(),
            id: "post-explicit-clear".into(),
            at: time_now(),
        },
    )
    .unwrap();
    node.nc.flush().unwrap();
    loop {
        let v = read_json(&mut obs_r, "post explicit clear barrier");
        if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
            let ev: ControlEvent = serde_json::from_value(v).unwrap();
            if let KindedEvent::ClientFocus(ref cf) = ev.event {
                assert!(
                    cf.client != "wall-2",
                    "redundant clear emitted on EOF after explicit FocusClear: {cf:?}"
                );
            }
            if matches!(ev.event, KindedEvent::Changed(ref c) if c.id == "post-explicit-clear") {
                break;
            }
        }
    }

    // 5. Low 5: an out-of-band CLI write (`agent focus --client`) replaces
    //    the row without a `control_owner` marker, so the earlier control
    //    connection's EOF must leave the CLI record intact.
    let (mut d_w, mut d_r) = connect_client(&sock_path);
    send_req(
        &mut d_w,
        &ControlRequest {
            id: 40,
            op: ControlOp::FocusSet {
                client: "wall-cli".into(),
                target_host: "hub".into(),
                ns: "agents".into(),
                terminal: "term-ctl".into(),
                session: "term-ctl".into(),
                agent: None,
                for_bot: None,
            },
        },
    );
    assert!(read_response(&mut d_r, "focus_set D").ok);
    let _ = wait_bus_event(
        &mut obs_r,
        |e| matches!(e.event, KindedEvent::ClientFocus(ref c) if c.client == "wall-cli" && c.terminal == "term-ctl"),
        "D focus event",
    );
    agent_fleet::client_focus::set(
        &node.store,
        &ClientFocus {
            host: "hub".into(),
            target_host: "hub".into(),
            client: "wall-cli".into(),
            ns: "agents".into(),
            terminal: "term-cli".into(),
            session: "term-cli".into(),
            agent: None,
            for_bot: None,
            at: time_now(),
            cleared: false,
        },
    )
    .unwrap();
    drop(d_w);
    drop(d_r);
    assert_eq!(status.wait_active_conns(1, TEST_TIMEOUT), 1);
    publish_changed(
        &node.nc,
        &ChangedEvent {
            host: "hub".into(),
            what: CHANGED_FRICTION.into(),
            id: "post-cli-overwrite".into(),
            at: time_now(),
        },
    )
    .unwrap();
    node.nc.flush().unwrap();
    loop {
        let v = read_json(&mut obs_r, "post cli overwrite barrier");
        if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
            let ev: ControlEvent = serde_json::from_value(v).unwrap();
            if let KindedEvent::ClientFocus(ref cf) = ev.event {
                assert!(
                    !(cf.client == "wall-cli" && cf.cleared),
                    "control EOF must not clear CLI-overwritten focus: {cf:?}"
                );
            }
            if matches!(ev.event, KindedEvent::Changed(ref c) if c.id == "post-cli-overwrite") {
                break;
            }
        }
    }
    let still_cli = agent_fleet::client_focus::get(&node.store, "hub", "wall-cli").unwrap();
    assert!(
        !still_cli.cleared && still_cli.terminal == "term-cli",
        "CLI focus record must survive control EOF: {still_cli:?}"
    );

    drop(obs_w);
    drop(obs_r);
    srv.stop();

    // 6. Low 5 startup cleanup: simulate a SIGKILL'd prior bus leaving a
    //    control-owned row alongside the CLI-owned `wall-cli` row. Starting
    //    a fresh ControlServer (new bus_instance) clears & publishes the
    //    stale control-owned row while leaving `wall-cli` untouched.
    agent_fleet::client_focus::set_control_owned(
        &node.store,
        &ClientFocus {
            host: "hub".into(),
            target_host: "hub".into(),
            client: "wall-stale".into(),
            ns: "agents".into(),
            terminal: "term-dead".into(),
            session: "term-dead".into(),
            agent: None,
            for_bot: None,
            at: time_now(),
            cleared: false,
        },
        "crashed-bus-instance:7",
    )
    .unwrap();
    let mut focus_sub = agent_bus::subscribe_client_focus(&node.nc, "hub", "wall-stale").unwrap();
    node.nc.flush().unwrap();

    let mut cfg_restart = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
    cfg_restart.host_ver = Arc::new(HostVersionState::new());
    let mut srv_restart =
        ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg_restart).unwrap();
    let (wait_ctx, _c) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
    let cleared_rec = focus_sub
        .next(&wait_ctx)
        .expect("stale control-owned focus clear must be published on startup");
    assert!(
        cleared_rec.client == "wall-stale" && cleared_rec.cleared,
        "{cleared_rec:?}"
    );
    drop(focus_sub);
    assert!(
        agent_fleet::client_focus::get(&node.store, "hub", "wall-stale")
            .unwrap()
            .cleared
    );
    let manual = agent_fleet::client_focus::get(&node.store, "hub", "wall-cli").unwrap();
    assert!(
        !manual.cleared && manual.terminal == "term-cli",
        "CLI focus record must survive bus restart cleanup: {manual:?}"
    );
    srv_restart.stop();
}
