//! Every event kind on the bus (`agent events --all-kinds`): agent lifecycle, sessions,
//! store changes, hosts' liveliness, and the `connected` a reader gets at the start and when
//! its link to its bus comes back.

use std::time::{Duration, Instant};

use agent_bus::{
    AGENT_CHANGE_SPAWNED, AgentChangeEvent, AllKinds, BusEvent, CHANGED_FRICTION, ChangedEvent,
    SessionEvent, StatusEvent, Time, publish_agent_change, publish_changed, publish_session,
    publish_status, subject_alive, subject_changed, subject_lifecycle, subject_session,
    subscribe_all_kinds,
};

use crate::common::{BusHost, TEST_HOST, TestBus, linked_pair, settle_link};

/// The next event within `within`, skipping decode errors (returned in `errs`).
fn next_event(sub: &mut AllKinds, within: Duration, errs: &mut Vec<String>) -> Option<BusEvent> {
    let end = Instant::now() + within;
    while Instant::now() < end {
        match sub.next(Duration::from_millis(50)).expect("stream closed") {
            Some(Ok(ev)) => return Some(ev),
            Some(Err(e)) => errs.push(format!("{e:#}")),
            None => {}
        }
    }
    None
}

/// Reads until `want` matches an event, returning what came before it.
fn until(sub: &mut AllKinds, what: &str, want: impl Fn(&BusEvent) -> bool) -> Vec<BusEvent> {
    let mut seen = Vec::new();
    let mut errs = Vec::new();
    let end = Instant::now() + Duration::from_secs(20);
    while Instant::now() < end {
        if let Some(ev) = next_event(sub, Duration::from_millis(200), &mut errs) {
            if want(&ev) {
                return seen;
            }
            seen.push(ev);
        }
    }
    panic!("never got {what}; saw {seen:?}, errors {errs:?}");
}

fn status(host: &str, agent: &str) -> StatusEvent {
    StatusEvent {
        host: host.into(),
        agent: agent.into(),
        status: "idle".into(),
        event: "Stop".into(),
        at: Time::now(),
        ..Default::default()
    }
}

#[test]
fn test_each_kind_is_published_and_read_back() {
    let Some(_) = crate::common::require_busd() else {
        return;
    };
    let bus = TestBus::start_as(TEST_HOST);
    let mut sub = subscribe_all_kinds(&bus.conn, TEST_HOST, "*").unwrap();
    let mut errs = Vec::new();
    assert_eq!(
        next_event(&mut sub, Duration::from_secs(2), &mut errs),
        Some(BusEvent::Connected),
        "connected comes first"
    );

    // The host's bus run holds its alive token; a reader started after it sees it up.
    let holder = bus.connect_another();
    let _alive = holder.declare_alive(&subject_alive(TEST_HOST)).unwrap();
    until(&mut sub, "alive up", |ev| {
        *ev == BusEvent::Alive {
            host: TEST_HOST.into(),
            up: true,
        }
    });

    let at = Time::now();
    let change = AgentChangeEvent {
        host: TEST_HOST.into(),
        agent: "worker".into(),
        change: AGENT_CHANGE_SPAWNED.into(),
        at,
    };
    publish_agent_change(&holder, &change).unwrap();
    until(&mut sub, "the agent change", |ev| {
        *ev == BusEvent::Agent(change.clone())
    });

    let session = SessionEvent {
        host: TEST_HOST.into(),
        harness: "claude".into(),
        session_id: "3f3a9c".into(),
        event: "SessionStart".into(),
        status: "idle".into(),
        agent: String::new(),
        at,
    };
    publish_session(&holder, &session).unwrap();
    until(&mut sub, "the session event", |ev| {
        *ev == BusEvent::Session(session.clone())
    });

    let changed = ChangedEvent {
        host: TEST_HOST.into(),
        what: CHANGED_FRICTION.into(),
        at,
    };
    publish_changed(&holder, &changed).unwrap();
    until(&mut sub, "the changed event", |ev| {
        *ev == BusEvent::Changed(changed.clone())
    });

    let st = status(TEST_HOST, "worker");
    publish_status(&holder, &st).unwrap();
    until(&mut sub, "the status event", |ev| {
        *ev == BusEvent::Status(st.clone())
    });

    // The payloads on the wire, as m2's manager reads them.
    let mut raw = bus.conn.subscribe(&subject_session(TEST_HOST)).unwrap();
    bus.conn.flush().unwrap();
    publish_session(&holder, &session).unwrap();
    let msg = raw.next_msg(Duration::from_secs(5)).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&msg.data).unwrap();
    assert_eq!(v["harness"], "claude");
    assert_eq!(v["session_id"], "3f3a9c");
    assert!(
        v.get("agent").is_none(),
        "an unowned session names no agent: {v}"
    );
    assert_eq!(
        subject_lifecycle("h", "a"),
        "rmux/h/agent/a/lifecycle",
        "lifecycle key"
    );
    assert_eq!(subject_changed("h"), "rmux/h/changed");

    // A payload speaking for another host than its key is refused, not printed.
    let forged = serde_json::json!({"host": "other", "what": "friction", "at": at});
    holder
        .publish(&subject_changed(TEST_HOST), forged.to_string())
        .unwrap();
    let forged_agent =
        serde_json::json!({"host": TEST_HOST, "agent": "other", "change": "spawned"});
    holder
        .publish(
            &subject_lifecycle(TEST_HOST, "worker"),
            forged_agent.to_string(),
        )
        .unwrap();
    holder.flush().unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    while errs.len() < 2 && Instant::now() < end {
        match next_event(&mut sub, Duration::from_millis(100), &mut errs) {
            // The raw read's publish, above.
            Some(BusEvent::Session(s)) if s == session => {}
            Some(ev) => panic!("a forged event was read: {ev:?}"),
            None => {}
        }
    }
    assert!(
        errs.iter()
            .any(|e| e
                .contains("changed event on rmux/hosta/changed claims to be from host \"other\""))
            && errs
                .iter()
                .any(|e| e.contains("agent change on rmux/hosta/agent/worker/lifecycle claims")),
        "{errs:?}"
    );

    // Its bus run stops: the host goes down.
    drop(_alive);
    until(&mut sub, "alive down", |ev| {
        *ev == BusEvent::Alive {
            host: TEST_HOST.into(),
            up: false,
        }
    });
}

/// The local router restarts under a reader: it sees its host go down, then `connected`
/// (re-read) once the bus is back, and events published after that reach it.
#[test]
fn test_connected_again_after_the_local_router_restarts() {
    let Some(_) = crate::common::require_busd() else {
        return;
    };
    let host = BusHost::new(TEST_HOST);
    let daemon = host.start("", None);
    let holder = host.connect();
    let token = holder.declare_alive(&subject_alive(TEST_HOST)).unwrap();
    let reader = host.connect();
    let mut sub = subscribe_all_kinds(&reader, TEST_HOST, "*").unwrap();
    let mut errs = Vec::new();
    assert_eq!(
        next_event(&mut sub, Duration::from_secs(2), &mut errs),
        Some(BusEvent::Connected)
    );
    until(&mut sub, "alive up at the start", |ev| {
        *ev == BusEvent::Alive {
            host: TEST_HOST.into(),
            up: true,
        }
    });

    drop(token);
    holder.close();
    daemon.shutdown();
    until(&mut sub, "alive down", |ev| {
        matches!(ev, BusEvent::Alive { up: false, .. })
    });

    let daemon = host.start("", None);
    let holder = host.connect();
    let _token = holder.declare_alive(&subject_alive(TEST_HOST)).unwrap();
    let before = until(&mut sub, "connected again", |ev| *ev == BusEvent::Connected);
    assert!(
        !before.iter().any(|ev| matches!(ev, BusEvent::Connected)),
        "{before:?}"
    );
    assert_eq!(
        next_event(&mut sub, Duration::from_secs(5), &mut errs),
        Some(BusEvent::Alive {
            host: TEST_HOST.into(),
            up: true
        }),
        "the alive line follows connected"
    );
    // The reader's subscriptions came back with its link.
    let st = status(TEST_HOST, "after");
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        publish_status(&holder, &st).unwrap();
        let _ = holder.flush();
        if let Some(BusEvent::Status(got)) =
            next_event(&mut sub, Duration::from_millis(200), &mut errs)
        {
            assert_eq!(got, st);
            break;
        }
        assert!(Instant::now() < end, "no status event after the restart");
    }
    drop(daemon);
}

/// Another host's liveliness: up at the start when its bus already runs, down when it stops.
#[test]
fn test_alive_of_a_linked_host() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };
    settle_link(&pair.hub_conn, &pair.leaf_conn);
    let leaf_token = pair
        .leaf_conn
        .declare_alive(&subject_alive("leaf"))
        .unwrap();
    // Already up when the reader starts.
    let wait_up = || {
        let mut sub = subscribe_all_kinds(&pair.hub_conn, "*", "*").unwrap();
        until(&mut sub, "the leaf up", |ev| {
            *ev == BusEvent::Alive {
                host: "leaf".into(),
                up: true,
            }
        });
        sub
    };
    let mut sub = wait_up();
    drop(leaf_token);
    until(&mut sub, "the leaf down", |ev| {
        *ev == BusEvent::Alive {
            host: "leaf".into(),
            up: false,
        }
    });
}
