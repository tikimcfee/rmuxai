//! Every event kind on the bus (`agent events --all-kinds`): agent lifecycle, sessions,
//! store changes, hosts' liveliness, and the `connected` a reader gets at the start, when
//! its link to its bus comes back, and when it fell behind.

use std::time::{Duration, Instant};

use agent_bus::{
    AGENT_CHANGE_SPAWNED, AgentChangeEvent, AllKinds, BusEvent, CHANGED_FRICTION,
    CONNECTED_DROPPED, CONNECTED_RECONNECTED, CONNECTED_START, ChangedEvent, LINE_MESSAGE,
    MESSAGE_HELD, MessageLine, SessionEvent, StatusEvent, Time, VIA_LOCAL, publish_agent_change,
    publish_changed, publish_message_line, publish_session, publish_status, subject_alive,
    subject_changed, subject_lifecycle, subject_message, subject_session, subscribe_all_kinds,
    subscribe_all_kinds_with,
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

fn is_connected(ev: &BusEvent, why: &str) -> bool {
    matches!(ev, BusEvent::Connected { reason, .. } if reason == why)
}

fn is_waiting(ev: &BusEvent) -> bool {
    matches!(ev, BusEvent::Waiting { host, .. } if host == TEST_HOST)
}

fn is_alive(ev: &BusEvent, of: &str, is_up: bool) -> bool {
    matches!(ev, BusEvent::Alive { host, up, .. } if host == of && *up == is_up)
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
    // No bus run holds this host's token yet: the stream says it waits, and nothing more.
    let first = next_event(&mut sub, Duration::from_secs(2), &mut errs).unwrap();
    assert!(is_waiting(&first), "{first:?} first");
    assert_eq!(
        next_event(&mut sub, Duration::from_millis(700), &mut errs),
        None,
        "connected before this host's bus run was up"
    );

    // Its bus run comes up: connected (start), then the alive line.
    let holder = bus.connect_another();
    let _alive = holder.declare_alive(&subject_alive(TEST_HOST)).unwrap();
    let ev = next_event(&mut sub, Duration::from_secs(5), &mut errs).unwrap();
    assert!(is_connected(&ev, CONNECTED_START), "{ev:?}");
    let ev = next_event(&mut sub, Duration::from_secs(5), &mut errs).unwrap();
    assert!(is_alive(&ev, TEST_HOST, true), "{ev:?}");

    let at = Time::now();
    let change = AgentChangeEvent {
        host: TEST_HOST.into(),
        agent: "worker".into(),
        change: AGENT_CHANGE_SPAWNED.into(),
        reason: String::new(),
        at,
    };
    publish_agent_change(&holder, &change).unwrap();
    until(&mut sub, "the agent change", |ev| {
        *ev == BusEvent::Agent(change.clone())
    });

    // Reason is carried when non-empty, sanitized on decode, and omitted on wire when empty.
    let mut raw_life = bus
        .conn
        .subscribe(&subject_lifecycle(TEST_HOST, "worker"))
        .unwrap();
    bus.conn.flush().unwrap();
    publish_agent_change(&holder, &change).unwrap();
    let raw_spawned = raw_life.next_msg(Duration::from_secs(5)).unwrap();
    let v_spawned: serde_json::Value = serde_json::from_slice(&raw_spawned.data).unwrap();
    assert!(
        v_spawned.get("reason").is_none(),
        "empty reason must be omitted on wire: {v_spawned}"
    );
    let removed = AgentChangeEvent {
        host: TEST_HOST.into(),
        agent: "worker".into(),
        change: agent_bus::AGENT_CHANGE_REMOVED.into(),
        reason: agent_bus::AGENT_CHANGE_REASON_CLEANUP.into(),
        at,
    };
    publish_agent_change(&holder, &removed).unwrap();
    until(&mut sub, "the removed agent change with reason", |ev| {
        *ev == BusEvent::Agent(removed.clone())
    });
    let _ = raw_life.unsubscribe();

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
        id: String::new(),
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

    let msg_line = MessageLine {
        r#type: LINE_MESSAGE.into(),
        id: 42,
        msg: format!("{TEST_HOST}:7"),
        origin: TEST_HOST.into(),
        from: format!("lead@{TEST_HOST}"),
        to: format!("worker@{TEST_HOST}"),
        at,
        state: MESSAGE_HELD.into(),
        via: VIA_LOCAL.into(),
        preview: "run the tests".into(),
    };
    publish_message_line(&holder, &msg_line).unwrap();
    until(&mut sub, "the message event", |ev| {
        *ev == BusEvent::Message(msg_line.clone())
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
    until(&mut sub, "alive down", |ev| is_alive(ev, TEST_HOST, false));
}

/// A reader that falls behind its queue hears it once, as connected (dropped), ahead of
/// the events that still came: it re-reads.
#[test]
fn test_a_reader_behind_hears_dropped() {
    let Some(_) = crate::common::require_busd() else {
        return;
    };
    let bus = TestBus::start_as(TEST_HOST);
    let holder = bus.connect_another();
    let _alive = holder.declare_alive(&subject_alive(TEST_HOST)).unwrap();
    holder.flush().unwrap(); // the router has the token
    let mut sub = subscribe_all_kinds_with(&bus.conn, TEST_HOST, "*", 4).unwrap();
    let mut errs = Vec::new();
    let first = next_event(&mut sub, Duration::from_secs(2), &mut errs).unwrap();
    assert!(is_connected(&first, CONNECTED_START), "{first:?}");
    let second = next_event(&mut sub, Duration::from_secs(2), &mut errs).unwrap();
    assert!(is_alive(&second, TEST_HOST, true), "{second:?}");
    for i in 0..50 {
        publish_status(&holder, &status(TEST_HOST, &format!("a{i}"))).unwrap();
    }
    holder.flush().unwrap();
    std::thread::sleep(Duration::from_millis(500));
    let mut seen = Vec::new();
    while let Some(ev) = next_event(&mut sub, Duration::from_millis(300), &mut errs) {
        seen.push(ev);
    }
    let dropped: Vec<usize> = seen
        .iter()
        .enumerate()
        .filter(|(_, ev)| is_connected(ev, CONNECTED_DROPPED))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(dropped, [0], "one dropped line, first: {seen:?}");
    assert!(seen.len() <= 5, "a queue of 4 kept {}", seen.len() - 1);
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
    holder.flush().unwrap(); // the router has the token
    let reader = host.connect();
    let mut sub = subscribe_all_kinds(&reader, TEST_HOST, "*").unwrap();
    let mut errs = Vec::new();
    // Its bus run was up already: connected first, no waiting.
    let first = next_event(&mut sub, Duration::from_secs(2), &mut errs).unwrap();
    assert!(is_connected(&first, CONNECTED_START), "{first:?}");
    let second = next_event(&mut sub, Duration::from_secs(2), &mut errs).unwrap();
    assert!(is_alive(&second, TEST_HOST, true), "{second:?}");

    drop(token);
    holder.close();
    daemon.shutdown();
    until(&mut sub, "alive down", |ev| is_alive(ev, TEST_HOST, false));
    let ev = next_event(&mut sub, Duration::from_secs(5), &mut errs).unwrap();
    assert!(is_waiting(&ev), "waiting follows the down line: {ev:?}");

    let daemon = host.start("", None);
    let holder = host.connect();
    let _token = holder.declare_alive(&subject_alive(TEST_HOST)).unwrap();
    let before = until(&mut sub, "connected again", |ev| {
        is_connected(ev, CONNECTED_RECONNECTED)
    });
    assert!(
        !before
            .iter()
            .any(|ev| matches!(ev, BusEvent::Connected { .. })),
        "{before:?}"
    );
    let next = next_event(&mut sub, Duration::from_secs(5), &mut errs).unwrap();
    assert!(
        is_alive(&next, TEST_HOST, true),
        "the alive line follows connected: {next:?}"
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
    let mut sub = subscribe_all_kinds(&pair.hub_conn, "*", "*").unwrap();
    until(&mut sub, "the leaf up", |ev| is_alive(ev, "leaf", true));
    // Another host's liveliness and message lines cross links (retry publish until the
    // newly declared subscriber propagates across the router link).
    let leaf_msg = MessageLine {
        r#type: LINE_MESSAGE.into(),
        id: 1,
        msg: "leaf:3".into(),
        origin: "hub".into(),
        from: "lead@hub".into(),
        to: "worker@leaf".into(),
        at: Time::now(),
        state: MESSAGE_HELD.into(),
        via: agent_bus::VIA_BUS.into(),
        preview: "check the build".into(),
    };
    let mut errs = Vec::new();
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        publish_message_line(&pair.leaf_conn, &leaf_msg).unwrap();
        let _ = pair.leaf_conn.flush();
        if let Some(BusEvent::Message(got)) =
            next_event(&mut sub, Duration::from_millis(200), &mut errs)
        {
            assert_eq!(got, leaf_msg);
            break;
        }
        assert!(
            Instant::now() < end,
            "never got the leaf message line across link; errors {errs:?}"
        );
    }

    drop(leaf_token);
    until(&mut sub, "the leaf down", |ev| is_alive(ev, "leaf", false));
}

#[test]
fn test_all_kinds_filters_messages_by_agent_and_rejects_forged() {
    let Some(_) = crate::common::require_busd() else {
        return;
    };
    let bus = TestBus::start_as(TEST_HOST);
    let holder = bus.connect_another();
    let _alive = holder.declare_alive(&subject_alive(TEST_HOST)).unwrap();
    holder.flush().unwrap();
    let mut sub = subscribe_all_kinds(&bus.conn, TEST_HOST, "worker").unwrap();
    until(&mut sub, "start", |ev| is_connected(ev, CONNECTED_START));

    let at = Time::now();
    // Message to another agent is filtered out when watching a single agent.
    let other_msg = MessageLine {
        r#type: LINE_MESSAGE.into(),
        id: 1,
        msg: format!("{TEST_HOST}:1"),
        origin: TEST_HOST.into(),
        from: format!("lead@{TEST_HOST}"),
        to: format!("other@{TEST_HOST}"),
        at,
        state: MESSAGE_HELD.into(),
        via: VIA_LOCAL.into(),
        preview: "skip me".into(),
    };
    // Message to worker arrives.
    let worker_msg = MessageLine {
        id: 2,
        msg: format!("{TEST_HOST}:2"),
        to: format!("worker@{TEST_HOST}"),
        preview: "for worker".into(),
        ..other_msg.clone()
    };
    // Forged host in msg/to is reported as an error, not delivered.
    let forged = serde_json::json!({
        "type": "message",
        "id": 3,
        "msg": "otherhost:3",
        "origin": "otherhost",
        "from": "lead@otherhost",
        "to": "worker@otherhost",
        "at": at,
        "state": "held",
        "via": "local",
        "preview": "forged",
    });
    publish_message_line(&holder, &other_msg).unwrap();
    holder
        .publish(&subject_message(TEST_HOST), forged.to_string())
        .unwrap();
    publish_message_line(&holder, &worker_msg).unwrap();
    holder.flush().unwrap();

    let mut errs = Vec::new();
    let mut got = Vec::new();
    let end = Instant::now() + Duration::from_secs(10);
    while Instant::now() < end && (got.is_empty() || errs.is_empty()) {
        if let Some(ev) = next_event(&mut sub, Duration::from_millis(100), &mut errs)
            && let BusEvent::Message(m) = ev
        {
            got.push(m);
        }
    }
    assert_eq!(got, vec![worker_msg]);
    assert!(
        errs.iter().any(|e| e.contains("claims to be from host")),
        "{errs:?}"
    );
}
