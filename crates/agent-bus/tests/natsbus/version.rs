//! Zero-sleep, event-synchronized tests for [`HostVersionState`],
//! [`HostVersionFunnel`], and `OP_MANAGE` reply-cache invalidation.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use agent_bus::{
    AGENT_CHANGE_SPAWNED, AgentChangeEvent, CHANGED_AGENTS, CHANGED_DATA, CHANGED_DECISIONS,
    CHANGED_FINDINGS, CHANGED_FLEET, CHANGED_FRICTION, CHANGED_HISTORY, CHANGED_JOBS,
    CHANGED_PRACTICE, CHANGED_RESTART, CHANGED_ROSTER, CHANGED_SESSIONS, CHANGED_STATE,
    CHANGED_STORE, CHANGED_TASKS, CHANGED_USAGE, ChangedEvent, ClientFocus, Context,
    DEFAULT_RPC_TIMEOUT, FleetHost, FleetRequest, FocusEvent, Handler, HostVersionFunnel,
    HostVersionState, MessageLine, OP_FLEET, OP_MANAGE, RpcClient, SessionEvent, StatusEvent,
    VersionBump, own_host_version_keys, publish_agent_change, publish_changed,
    publish_client_focus, publish_focus, publish_message_line, publish_session, publish_status,
    serve_rpc, time_now,
};

use crate::common::{TEST_HOST, TestBus};

const EVENT_WAIT: Duration = Duration::from_secs(5);

struct VersionedReadHandler {
    host: String,
    version: Arc<HostVersionState>,
    manage_calls: Arc<AtomicUsize>,
    fleet_calls: Arc<AtomicUsize>,
}

impl Handler for VersionedReadHandler {
    fn list(
        &self,
        _: &Context,
        _: agent_bus::ListRequest,
    ) -> anyhow::Result<agent_bus::ListResponse> {
        anyhow::bail!("unused")
    }
    fn status(
        &self,
        _: &Context,
        _: agent_bus::StatusRequest,
    ) -> anyhow::Result<agent_bus::StatusResponse> {
        anyhow::bail!("unused")
    }
    fn capture(
        &self,
        _: &Context,
        _: agent_bus::CaptureRequest,
    ) -> anyhow::Result<agent_bus::CaptureResponse> {
        anyhow::bail!("unused")
    }
    fn send(
        &self,
        _: &Context,
        _: agent_bus::SendRequest,
    ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
        anyhow::bail!("unused")
    }
    fn respond(&self, _: &Context, _: agent_bus::RespondRequest) -> anyhow::Result<()> {
        anyhow::bail!("unused")
    }
    fn deliver(
        &self,
        _: &Context,
        _: agent_bus::RespondRequest,
    ) -> anyhow::Result<agent_bus::DeliverResponse> {
        anyhow::bail!("unused")
    }
    fn keys(&self, _: &Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
        anyhow::bail!("unused")
    }
    fn spawn(
        &self,
        _: &Context,
        _: agent_bus::SpawnRequest,
    ) -> anyhow::Result<agent_bus::SpawnResponse> {
        anyhow::bail!("unused")
    }
    fn friction(
        &self,
        _: &Context,
        _: agent_bus::FrictionRequest,
    ) -> anyhow::Result<agent_bus::FrictionResponse> {
        anyhow::bail!("unused")
    }
    fn logs(
        &self,
        _: &Context,
        _: agent_bus::LogsRequest,
    ) -> anyhow::Result<agent_bus::LogsResponse> {
        anyhow::bail!("unused")
    }
    fn resume(
        &self,
        _: &Context,
        _: agent_bus::ResumeRequest,
    ) -> anyhow::Result<agent_bus::ResumeResponse> {
        anyhow::bail!("unused")
    }

    fn fleet(&self, _ctx: &Context, _req: FleetRequest) -> anyhow::Result<FleetHost> {
        let (bus_instance, host_ver) = self.version.snapshot();
        self.fleet_calls.fetch_add(1, Ordering::SeqCst);
        Ok(FleetHost {
            host: self.host.clone(),
            bus_instance,
            host_ver,
            reachable: true,
            ..Default::default()
        })
    }

    fn manage(
        &self,
        _ctx: &Context,
        _req: agent_wire::ManageRequest,
    ) -> anyhow::Result<agent_wire::HostView> {
        let (bus_instance, host_ver) = self.version.snapshot();
        self.manage_calls.fetch_add(1, Ordering::SeqCst);
        Ok(agent_wire::HostView {
            host: self.host.clone(),
            bus_instance,
            host_ver,
            reachable: true,
            ..Default::default()
        })
    }
}

#[test]
fn test_funnel_bumps_exact_plus_one_for_all_seven_own_host_subjects_and_ignores_other_hosts() {
    let Some(bus) = TestBus::start() else {
        return;
    };
    let state = Arc::new(HostVersionState::new());
    assert_eq!(state.host_ver(), 1);
    assert!(!state.bus_instance().is_empty());

    let (tx, rx) = mpsc::channel();
    let funnel = HostVersionFunnel::start(
        &bus.conn,
        TEST_HOST,
        Arc::clone(&state),
        Some(Arc::new(move |ev| {
            let _ = tx.send(ev.host_ver);
        })),
    )
    .expect("start host version funnel");

    // 1. status
    publish_status(
        &bus.conn,
        &StatusEvent {
            host: TEST_HOST.into(),
            agent: "worker".into(),
            status: "idle".into(),
            at: time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    assert_eq!(rx.recv_timeout(EVENT_WAIT).expect("status bump"), 2);

    // 2. lifecycle
    publish_agent_change(
        &bus.conn,
        &AgentChangeEvent {
            host: TEST_HOST.into(),
            agent: "worker".into(),
            change: AGENT_CHANGE_SPAWNED.into(),
            at: time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    assert_eq!(rx.recv_timeout(EVENT_WAIT).expect("lifecycle bump"), 3);

    // 3. host focus
    publish_focus(
        &bus.conn,
        &FocusEvent {
            host: TEST_HOST.into(),
            agent: "worker".into(),
            session: "agent-worker".into(),
            at: time_now(),
            by: "tester".into(),
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    assert_eq!(rx.recv_timeout(EVENT_WAIT).expect("focus bump"), 4);

    // 4. client focus
    publish_client_focus(
        &bus.conn,
        &ClientFocus {
            host: TEST_HOST.into(),
            target_host: TEST_HOST.into(),
            client: "wall".into(),
            ns: "agents".into(),
            terminal: "agent-worker".into(),
            session: "agent-worker".into(),
            agent: Some("worker".into()),
            for_bot: None,
            at: time_now(),
            cleared: false,
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    assert_eq!(rx.recv_timeout(EVENT_WAIT).expect("client focus bump"), 5);

    // 5. message
    publish_message_line(
        &bus.conn,
        &MessageLine {
            at: time_now(),
            msg: format!("{TEST_HOST}:1"),
            from: "lead".into(),
            to: format!("worker@{TEST_HOST}"),
            r#type: "message".into(),
            preview: "ping".into(),
            ..Default::default()
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    assert_eq!(rx.recv_timeout(EVENT_WAIT).expect("message bump"), 6);

    // 6. session
    publish_session(
        &bus.conn,
        &SessionEvent {
            host: TEST_HOST.into(),
            harness: "claude".into(),
            session_id: "sess-1".into(),
            agent: "worker".into(),
            status: "idle".into(),
            at: time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    assert_eq!(rx.recv_timeout(EVENT_WAIT).expect("session bump"), 7);

    // 7. changed
    publish_changed(
        &bus.conn,
        &ChangedEvent {
            host: TEST_HOST.into(),
            what: CHANGED_FRICTION.into(),
            id: "1".into(),
            at: time_now(),
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    assert_eq!(rx.recv_timeout(EVENT_WAIT).expect("changed bump"), 8);

    // Events for another host must NOT bump own host_ver. Prove with zero sleeps
    // by following them with one own-host sentinel event and asserting exact +1.
    publish_status(
        &bus.conn,
        &StatusEvent {
            host: "other-host".into(),
            agent: "peer".into(),
            status: "idle".into(),
            at: time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    publish_changed(
        &bus.conn,
        &ChangedEvent {
            host: "other-host".into(),
            what: CHANGED_FRICTION.into(),
            id: "99".into(),
            at: time_now(),
        },
    )
    .unwrap();
    publish_changed(
        &bus.conn,
        &ChangedEvent {
            host: TEST_HOST.into(),
            what: CHANGED_FRICTION.into(),
            id: "sentinel".into(),
            at: time_now(),
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    assert_eq!(
        rx.recv_timeout(EVENT_WAIT).expect("sentinel bump"),
        9,
        "other-host events must not bump own host_ver"
    );
    assert_eq!(state.host_ver(), 9);

    funnel.stop();
}

#[test]
fn test_funnel_on_bump_invalidates_manage_cache_without_coupling_host_ver() {
    let Some(bus) = TestBus::start() else {
        return;
    };
    let state = Arc::new(HostVersionState::new());
    let manage_calls = Arc::new(AtomicUsize::new(0));
    let fleet_calls = Arc::new(AtomicUsize::new(0));
    let handler = Arc::new(VersionedReadHandler {
        host: TEST_HOST.into(),
        version: Arc::clone(&state),
        manage_calls: Arc::clone(&manage_calls),
        fleet_calls: Arc::clone(&fleet_calls),
    });

    let rpc = serve_rpc(&bus.conn, TEST_HOST, handler, &[OP_MANAGE, OP_FLEET]).unwrap();
    let invalidate = rpc.manage_cache_invalidator();
    let (tx, rx) = mpsc::channel();
    let funnel = HostVersionFunnel::start(
        &bus.conn,
        TEST_HOST,
        Arc::clone(&state),
        Some(Arc::new(move |ev| {
            if ev.invalidates_manage {
                invalidate();
            }
            let _ = tx.send(ev.host_ver);
        })),
    )
    .unwrap();

    let client = RpcClient::new(bus.conn.clone(), DEFAULT_RPC_TIMEOUT);
    let ctx = Context::background();

    // First OP_MANAGE populates ReplyCache; second hits cache; neither bumps host_ver.
    let v1 = client
        .manage(&ctx, TEST_HOST, &agent_wire::ManageRequest::default())
        .unwrap();
    let v1_cached = client
        .manage(&ctx, TEST_HOST, &agent_wire::ManageRequest::default())
        .unwrap();
    assert_eq!(manage_calls.load(Ordering::SeqCst), 1);
    assert_eq!(v1.bus_instance, state.bus_instance());
    assert_eq!(v1.host_ver, 1);
    assert_eq!(v1_cached.bus_instance, state.bus_instance());
    assert_eq!(v1_cached.host_ver, 1);
    assert_eq!(state.host_ver(), 1);

    // OP_FLEET carries the exact same (bus_instance, host_ver) and never bumps.
    let f1 = client
        .fleet(&ctx, TEST_HOST, FleetRequest::default())
        .unwrap();
    assert_eq!(fleet_calls.load(Ordering::SeqCst), 1);
    assert_eq!(f1.bus_instance, state.bus_instance());
    assert_eq!(f1.host_ver, 1);
    assert_eq!(state.host_ver(), 1);

    // A local changed event bumps host_ver AND invalidates OP_MANAGE cache at once.
    publish_changed(
        &bus.conn,
        &ChangedEvent {
            host: TEST_HOST.into(),
            what: CHANGED_FRICTION.into(),
            id: "1".into(),
            at: time_now(),
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    assert_eq!(rx.recv_timeout(EVENT_WAIT).expect("changed bump"), 2);
    assert_eq!(state.wait_ver(2, EVENT_WAIT), 2);

    let v2 = client
        .manage(&ctx, TEST_HOST, &agent_wire::ManageRequest::default())
        .unwrap();
    assert_eq!(
        manage_calls.load(Ordering::SeqCst),
        2,
        "funnel on_bump must invalidate OP_MANAGE ReplyCache immediately"
    );
    assert_eq!(v2.bus_instance, state.bus_instance());
    assert_eq!(v2.host_ver, 2);

    // Direct ReplyCache invalidation must NOT bump HostVersionState.
    rpc.invalidate_manage_cache();
    assert_eq!(state.host_ver(), 2);
    let v2_again = client
        .manage(&ctx, TEST_HOST, &agent_wire::ManageRequest::default())
        .unwrap();
    assert_eq!(manage_calls.load(Ordering::SeqCst), 3);
    assert_eq!(v2_again.host_ver, 2);

    rpc.stop();
    funnel.stop();
}

#[test]
fn test_selective_manage_cache_invalidation_only_on_manage_visible_events() {
    let Some(bus) = TestBus::start() else {
        return;
    };
    let state = Arc::new(HostVersionState::new());
    let manage_calls = Arc::new(AtomicUsize::new(0));
    let fleet_calls = Arc::new(AtomicUsize::new(0));
    let handler = Arc::new(VersionedReadHandler {
        host: TEST_HOST.into(),
        version: Arc::clone(&state),
        manage_calls: Arc::clone(&manage_calls),
        fleet_calls: Arc::clone(&fleet_calls),
    });

    let rpc = serve_rpc(&bus.conn, TEST_HOST, handler, &[OP_MANAGE, OP_FLEET]).unwrap();
    let invalidate = rpc.manage_cache_invalidator();
    let (tx, rx) = mpsc::channel::<VersionBump>();
    let funnel = HostVersionFunnel::start(
        &bus.conn,
        TEST_HOST,
        Arc::clone(&state),
        Some(Arc::new(move |ev| {
            if ev.invalidates_manage {
                invalidate();
            }
            let _ = tx.send(ev);
        })),
    )
    .unwrap();

    let client = RpcClient::new(bus.conn.clone(), DEFAULT_RPC_TIMEOUT);
    let ctx = Context::background();
    let req = agent_wire::ManageRequest::default();

    // Populate ReplyCache.
    let v1 = client.manage(&ctx, TEST_HOST, &req).unwrap();
    assert_eq!(manage_calls.load(Ordering::SeqCst), 1);
    assert_eq!(v1.host_ver, 1);

    // Pure in-memory `changed(restart)` phase notice bumps host_ver without
    // invalidating OP_MANAGE ReplyCache (writes no SQLite table and is not in HostView).
    let mut expected_ver = 1u64;
    publish_changed(
        &bus.conn,
        &ChangedEvent {
            host: TEST_HOST.into(),
            what: CHANGED_RESTART.into(),
            id: "worker:draining".into(),
            at: time_now(),
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    expected_ver += 1;
    let bump = rx.recv_timeout(EVENT_WAIT).expect("restart bump");
    assert_eq!(
        bump,
        VersionBump {
            host_ver: expected_ver,
            invalidates_manage: false,
        },
        "changed(restart) must bump host_ver without invalidating OP_MANAGE cache"
    );

    // OP_MANAGE still hits ReplyCache!
    let still_cached = client.manage(&ctx, TEST_HOST, &req).unwrap();
    assert_eq!(
        manage_calls.load(Ordering::SeqCst),
        1,
        "changed(restart) must not invalidate OP_MANAGE ReplyCache"
    );
    assert_eq!(still_cached.host_ver, 1);

    // Every event that writes a SQLite table counted by Slice::Data or a primary
    // HostView slice (focus, focus/*, and every non-restart changed kind) MUST
    // invalidate OP_MANAGE ReplyCache immediately.
    let mut expected_manage_calls = 1usize;
    publish_focus(
        &bus.conn,
        &FocusEvent {
            host: TEST_HOST.into(),
            agent: "worker".into(),
            session: "agent-worker".into(),
            at: time_now(),
            by: "tester".into(),
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    expected_ver += 1;
    let bump = rx.recv_timeout(EVENT_WAIT).expect("focus bump");
    assert_eq!(
        bump,
        VersionBump {
            host_ver: expected_ver,
            invalidates_manage: true,
        }
    );
    assert_eq!(state.wait_ver(expected_ver, EVENT_WAIT), expected_ver);
    let refreshed = client.manage(&ctx, TEST_HOST, &req).unwrap();
    expected_manage_calls += 1;
    assert_eq!(manage_calls.load(Ordering::SeqCst), expected_manage_calls);
    assert_eq!(refreshed.host_ver, expected_ver);

    publish_client_focus(
        &bus.conn,
        &ClientFocus {
            host: TEST_HOST.into(),
            target_host: TEST_HOST.into(),
            client: "wall".into(),
            ns: "agents".into(),
            terminal: "agent-worker".into(),
            session: "agent-worker".into(),
            agent: Some("worker".into()),
            for_bot: None,
            at: time_now(),
            cleared: false,
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    expected_ver += 1;
    let bump = rx.recv_timeout(EVENT_WAIT).expect("client focus bump");
    assert_eq!(
        bump,
        VersionBump {
            host_ver: expected_ver,
            invalidates_manage: true,
        }
    );
    assert_eq!(state.wait_ver(expected_ver, EVENT_WAIT), expected_ver);
    let refreshed = client.manage(&ctx, TEST_HOST, &req).unwrap();
    expected_manage_calls += 1;
    assert_eq!(manage_calls.load(Ordering::SeqCst), expected_manage_calls);
    assert_eq!(refreshed.host_ver, expected_ver);

    for what in [
        CHANGED_FRICTION,
        CHANGED_ROSTER,
        CHANGED_HISTORY,
        CHANGED_TASKS,
        CHANGED_DECISIONS,
        CHANGED_USAGE,
        CHANGED_PRACTICE,
        CHANGED_SESSIONS,
        CHANGED_DATA,
        CHANGED_JOBS,
        CHANGED_FINDINGS,
        CHANGED_STATE,
        CHANGED_AGENTS,
        CHANGED_FLEET,
        CHANGED_STORE,
    ] {
        publish_changed(
            &bus.conn,
            &ChangedEvent {
                host: TEST_HOST.into(),
                what: what.into(),
                id: "1".into(),
                at: time_now(),
            },
        )
        .unwrap();
        bus.conn.flush().unwrap();
        expected_ver += 1;
        let bump = rx
            .recv_timeout(EVENT_WAIT)
            .unwrap_or_else(|e| panic!("{what} bump: {e}"));
        assert_eq!(
            bump,
            VersionBump {
                host_ver: expected_ver,
                invalidates_manage: true,
            },
            "changed({what}) must invalidate OP_MANAGE cache"
        );
        assert_eq!(state.wait_ver(expected_ver, EVENT_WAIT), expected_ver);
        let refreshed = client.manage(&ctx, TEST_HOST, &req).unwrap();
        expected_manage_calls += 1;
        assert_eq!(
            manage_calls.load(Ordering::SeqCst),
            expected_manage_calls,
            "changed({what}) must force OP_MANAGE cache miss"
        );
        assert_eq!(refreshed.host_ver, expected_ver);
    }

    rpc.stop();
    funnel.stop();
}

#[test]
fn test_funnel_overflow_bumps_and_invalidates_manage_cache() {
    let Some(bus) = TestBus::start() else {
        return;
    };
    let state = Arc::new(HostVersionState::new());
    let keys = own_host_version_keys(TEST_HOST);
    let sub = bus.conn.subscribe_keys_with(&keys, 2).unwrap();
    let dropped_sig = sub.dropped_signal();
    bus.conn.flush().unwrap();

    // Publish 5 `changed(restart)` events (which individually have
    // invalidates_manage == false) before the funnel drains the bounded
    // capacity-2 channel, guaranteeing drops.
    for i in 0..5 {
        publish_changed(
            &bus.conn,
            &ChangedEvent {
                host: TEST_HOST.into(),
                what: CHANGED_RESTART.into(),
                id: format!("w{i}:draining"),
                at: time_now(),
            },
        )
        .unwrap();
    }
    bus.conn.flush().unwrap();
    assert!(
        dropped_sig.wait_count(3, EVENT_WAIT),
        "bounded capacity-2 sub should drop at least 3 of 5 queued events"
    );

    let (tx, rx) = mpsc::channel::<VersionBump>();
    let funnel = HostVersionFunnel::start_with_sub(
        TEST_HOST,
        sub,
        Arc::clone(&state),
        Some(Arc::new(move |ev| {
            let _ = tx.send(ev);
        })),
    )
    .unwrap();

    // 1 overflow bump (invalidates_manage == true) + 2 delivered restart events = ver 4.
    let seen = state.wait_ver(4, EVENT_WAIT);
    assert_eq!(seen, 4);
    let bumps: Vec<VersionBump> = (0..3)
        .map(|_| rx.recv_timeout(EVENT_WAIT).expect("bump"))
        .collect();
    assert_eq!(
        bumps[0],
        VersionBump {
            host_ver: 2,
            invalidates_manage: true,
        },
        "overflow must conservatively invalidate OP_MANAGE cache even for restart bursts"
    );
    assert!(!bumps[1].invalidates_manage);
    assert!(!bumps[2].invalidates_manage);

    funnel.stop();
}

#[test]
fn test_funnel_unexpected_subscription_close_reports_stopped_status() {
    let Some(bus) = TestBus::start() else {
        return;
    };
    let state = Arc::new(HostVersionState::new());
    let sub = bus
        .conn
        .subscribe_keys(&own_host_version_keys(TEST_HOST))
        .unwrap();
    bus.conn.flush().unwrap();

    let funnel = HostVersionFunnel::start_with_sub(TEST_HOST, sub, Arc::clone(&state), None)
        .expect("start funnel");
    let status = funnel.status_handle();
    assert_eq!(status.label(), "running");
    assert!(status.is_running());

    // Closing the underlying connection without calling funnel.stop() causes
    // next_msg_ctx to fail unexpectedly; the funnel must record stopped status.
    bus.conn.close();
    let reason = status
        .wait_stopped(EVENT_WAIT)
        .expect("funnel should record unexpected stop when connection closes");
    assert!(!reason.is_empty());
    assert!(
        status.label().starts_with("stopped: "),
        "got {:?}",
        status.label()
    );
    assert!(!status.is_running());
    funnel.stop();
}

#[test]
fn test_bus_restart_assigns_fresh_bus_instance_and_resets_host_ver() {
    let Some(bus) = TestBus::start() else {
        return;
    };
    let client = RpcClient::new(bus.conn.clone(), DEFAULT_RPC_TIMEOUT);
    let ctx = Context::background();

    // First bus instance: bump to host_ver == 2 and verify replies carry (inst1, 2).
    let state1 = Arc::new(HostVersionState::new());
    let inst1 = state1.bus_instance().to_string();
    let funnel1 =
        HostVersionFunnel::start(&bus.conn, TEST_HOST, Arc::clone(&state1), None).unwrap();
    let handler1 = Arc::new(VersionedReadHandler {
        host: TEST_HOST.into(),
        version: Arc::clone(&state1),
        manage_calls: Arc::new(AtomicUsize::new(0)),
        fleet_calls: Arc::new(AtomicUsize::new(0)),
    });
    let rpc1 = serve_rpc(&bus.conn, TEST_HOST, handler1, &[OP_MANAGE, OP_FLEET]).unwrap();

    publish_changed(
        &bus.conn,
        &ChangedEvent {
            host: TEST_HOST.into(),
            what: CHANGED_FRICTION.into(),
            id: "1".into(),
            at: time_now(),
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    assert_eq!(state1.wait_ver(2, EVENT_WAIT), 2);

    let m1 = client
        .manage(&ctx, TEST_HOST, &agent_wire::ManageRequest::default())
        .unwrap();
    let f1 = client
        .fleet(&ctx, TEST_HOST, FleetRequest::default())
        .unwrap();
    assert_eq!((m1.bus_instance.as_str(), m1.host_ver), (inst1.as_str(), 2));
    assert_eq!((f1.bus_instance.as_str(), f1.host_ver), (inst1.as_str(), 2));

    rpc1.stop();
    funnel1.stop();

    // Simulated bus restart: fresh HostVersionState gets a distinct bus_instance
    // and starts host_ver back at 1.
    let state2 = Arc::new(HostVersionState::new());
    let inst2 = state2.bus_instance().to_string();
    assert_ne!(inst1, inst2, "restart must mint a new bus_instance UUID");
    let funnel2 =
        HostVersionFunnel::start(&bus.conn, TEST_HOST, Arc::clone(&state2), None).unwrap();
    let handler2 = Arc::new(VersionedReadHandler {
        host: TEST_HOST.into(),
        version: Arc::clone(&state2),
        manage_calls: Arc::new(AtomicUsize::new(0)),
        fleet_calls: Arc::new(AtomicUsize::new(0)),
    });
    let rpc2 = serve_rpc(&bus.conn, TEST_HOST, handler2, &[OP_MANAGE, OP_FLEET]).unwrap();

    let m2 = client
        .manage(&ctx, TEST_HOST, &agent_wire::ManageRequest::default())
        .unwrap();
    let f2 = client
        .fleet(&ctx, TEST_HOST, FleetRequest::default())
        .unwrap();
    assert_eq!((m2.bus_instance.as_str(), m2.host_ver), (inst2.as_str(), 1));
    assert_eq!((f2.bus_instance.as_str(), f2.host_ver), (inst2.as_str(), 1));

    rpc2.stop();
    funnel2.stop();
}

#[test]
fn test_funnel_fanout_delivers_strictly_post_bump_and_overflow_dropped() {
    let Some(bus) = TestBus::start() else {
        return;
    };
    let state = Arc::new(HostVersionState::new());
    let last_on_bump = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let last_on_bump_cb = Arc::clone(&last_on_bump);
    let state_pre_chk = Arc::clone(&state);
    let funnel = HostVersionFunnel::start(
        &bus.conn,
        TEST_HOST,
        Arc::clone(&state),
        Some(Arc::new(move |b| {
            // L1 invariant: on_bump (manage cache invalidation) runs strictly
            // BEFORE `host_ver` advances to `b.host_ver`.
            assert_eq!(
                state_pre_chk.host_ver(),
                b.host_ver - 1,
                "on_bump must run before host_ver advances"
            );
            last_on_bump_cb.store(b.host_ver, Ordering::SeqCst);
        })),
    )
    .unwrap();

    let (ev_tx, ev_rx) = mpsc::channel::<agent_bus::FunnelEvent>();
    let state_chk = Arc::clone(&state);
    let bump_chk = Arc::clone(&last_on_bump);
    let _guard = funnel.fanout().register(Arc::new(move |ev| {
        // M3 invariant: at listener delivery, HostVersionState has ALREADY
        // advanced to at least `ev.host_ver` and `on_bump` has ALREADY run.
        assert!(
            state_chk.host_ver() >= ev.host_ver,
            "listener observed pre-bump host_ver: state={} ev={}",
            state_chk.host_ver(),
            ev.host_ver
        );
        assert!(
            bump_chk.load(Ordering::SeqCst) >= ev.host_ver,
            "listener fired before on_bump completed for ver {}",
            ev.host_ver
        );
        assert_eq!(ev.bus_instance, state_chk.bus_instance());
        let _ = ev_tx.send(ev.clone());
    }));

    let at = time_now();
    publish_status(
        &bus.conn,
        &StatusEvent {
            host: TEST_HOST.into(),
            agent: "w1".into(),
            status: "idle".into(),
            at,
            ..Default::default()
        },
    )
    .unwrap();
    publish_agent_change(
        &bus.conn,
        &AgentChangeEvent {
            host: TEST_HOST.into(),
            agent: "w1".into(),
            change: AGENT_CHANGE_SPAWNED.into(),
            at,
            ..Default::default()
        },
    )
    .unwrap();
    publish_focus(
        &bus.conn,
        &FocusEvent {
            host: TEST_HOST.into(),
            agent: "w1".into(),
            session: "agent-w1".into(),
            at,
            by: "tester".into(),
        },
    )
    .unwrap();
    publish_client_focus(
        &bus.conn,
        &ClientFocus {
            host: TEST_HOST.into(),
            target_host: TEST_HOST.into(),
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
        &bus.conn,
        &MessageLine {
            r#type: agent_bus::LINE_MESSAGE.into(),
            id: 1,
            msg: format!("{TEST_HOST}:1"),
            origin: TEST_HOST.into(),
            from: format!("person@{TEST_HOST}"),
            to: format!("w1@{TEST_HOST}"),
            at,
            state: agent_bus::MESSAGE_TYPED.into(),
            via: agent_bus::VIA_LOCAL.into(),
            preview: "hi".into(),
        },
    )
    .unwrap();
    publish_session(
        &bus.conn,
        &SessionEvent {
            host: TEST_HOST.into(),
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
        &bus.conn,
        &ChangedEvent {
            host: TEST_HOST.into(),
            what: CHANGED_FRICTION.into(),
            id: "1".into(),
            at,
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    assert_eq!(state.wait_ver(8, EVENT_WAIT), 8);

    let got: Vec<agent_bus::FunnelEvent> = (0..7)
        .map(|_| ev_rx.recv_timeout(EVENT_WAIT).expect("funnel event"))
        .collect();
    let vers: Vec<u64> = got.iter().map(|e| e.host_ver).collect();
    assert_eq!(vers, vec![2, 3, 4, 5, 6, 7, 8]);
    assert!(matches!(got[0].event, agent_wire::KindedEvent::Status(_)));
    assert!(matches!(got[1].event, agent_wire::KindedEvent::Agent(_)));
    assert!(matches!(got[2].event, agent_wire::KindedEvent::Focus(_)));
    assert!(matches!(
        got[3].event,
        agent_wire::KindedEvent::ClientFocus(_)
    ));
    assert!(matches!(got[4].event, agent_wire::KindedEvent::Message(_)));
    assert!(matches!(got[5].event, agent_wire::KindedEvent::Session(_)));
    assert!(matches!(got[6].event, agent_wire::KindedEvent::Changed(_)));

    // L3: malformed payload on an own-host event subject still bumps host_ver
    // and emits a `Connected { reason: "dropped" }` resync hint to subscribers.
    bus.conn
        .publish(
            &agent_bus::subject_changed(TEST_HOST),
            b"{not-json".to_vec(),
        )
        .unwrap();
    bus.conn.flush().unwrap();
    assert_eq!(state.wait_ver(9, EVENT_WAIT), 9);
    let bad_ev = ev_rx
        .recv_timeout(EVENT_WAIT)
        .expect("decode failure resync event");
    assert_eq!(bad_ev.host_ver, 9);
    assert!(
        matches!(
            bad_ev.event,
            agent_wire::KindedEvent::Connected { ref reason, .. } if reason == agent_bus::CONNECTED_DROPPED
        ),
        "decode failure must emit Connected(dropped) resync hint, got {bad_ev:?}"
    );
    funnel.stop();

    // Overflow case: bounded sub drops a burst and fanout emits
    // `Connected { reason: "dropped" }` with a bumped `host_ver` ahead of the
    // surviving event.
    let state2 = Arc::new(HostVersionState::new());
    let keys = own_host_version_keys(TEST_HOST);
    let sub = bus.conn.subscribe_keys_with(&keys, 2).unwrap();
    let dropped_sig = sub.dropped_signal();
    bus.conn.flush().unwrap();
    for i in 0..5 {
        publish_changed(
            &bus.conn,
            &ChangedEvent {
                host: TEST_HOST.into(),
                what: CHANGED_RESTART.into(),
                id: format!("w{i}:draining"),
                at: time_now(),
            },
        )
        .unwrap();
    }
    bus.conn.flush().unwrap();
    assert!(dropped_sig.wait_count(3, EVENT_WAIT));

    let fanout2 = agent_bus::FunnelFanout::new();
    let (ov_tx, ov_rx) = mpsc::channel::<agent_bus::FunnelEvent>();
    let _g2 = fanout2.register(Arc::new(move |ev| {
        let _ = ov_tx.send(ev.clone());
    }));
    let funnel2 = HostVersionFunnel::start_with_sub_and_fanout(
        TEST_HOST,
        sub,
        Arc::clone(&state2),
        None,
        fanout2,
    )
    .unwrap();
    assert_eq!(state2.wait_ver(4, EVENT_WAIT), 4);
    let first = ov_rx.recv_timeout(EVENT_WAIT).expect("overflow event");
    assert_eq!(first.host_ver, 2);
    assert!(
        matches!(
            first.event,
            agent_wire::KindedEvent::Connected { ref reason, .. } if reason == agent_bus::CONNECTED_DROPPED
        ),
        "expected Connected(dropped), got {first:?}"
    );
    let second = ov_rx.recv_timeout(EVENT_WAIT).expect("post-overflow event");
    assert_eq!(second.host_ver, 3);
    assert!(matches!(second.event, agent_wire::KindedEvent::Changed(_)));
    funnel2.stop();
}
