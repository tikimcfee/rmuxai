//! Zero-sleep, event-synchronized tests for [`HostVersionState`],
//! [`HostVersionFunnel`], and `OP_MANAGE` reply-cache invalidation.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use agent_bus::{
    AGENT_CHANGE_SPAWNED, AgentChangeEvent, CHANGED_FRICTION, ChangedEvent, ClientFocus, Context,
    DEFAULT_RPC_TIMEOUT, FleetHost, FleetRequest, FocusEvent, Handler, HostVersionFunnel,
    HostVersionState, MessageLine, OP_FLEET, OP_MANAGE, RpcClient, SessionEvent, StatusEvent, Time,
    publish_agent_change, publish_changed, publish_client_focus, publish_focus,
    publish_message_line, publish_session, publish_status, serve_rpc,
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
        Some(Arc::new(move |ver| {
            let _ = tx.send(ver);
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
            at: Time::now(),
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
            at: Time::now(),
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
            at: Time::now(),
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
            at: Time::now(),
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
            at: Time::now(),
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
            at: Time::now(),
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
            at: Time::now(),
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
            at: Time::now(),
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
            at: Time::now(),
        },
    )
    .unwrap();
    publish_changed(
        &bus.conn,
        &ChangedEvent {
            host: TEST_HOST.into(),
            what: CHANGED_FRICTION.into(),
            id: "sentinel".into(),
            at: Time::now(),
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
        Some(Arc::new(move |ver| {
            invalidate();
            let _ = tx.send(ver);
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
            at: Time::now(),
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    assert_eq!(rx.recv_timeout(EVENT_WAIT).expect("changed bump"), 2);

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

    funnel.stop();
    rpc.stop();
}
