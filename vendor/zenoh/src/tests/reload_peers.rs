//
// Tests of the reload-peers patch (vendor/zenoh-reload-peers.patch):
// `Session::update_access_control` and `Session::update_connect_endpoints`.
//
// Waits here are for an event with a deadline. The only fixed waits are the `QUIET` windows that
// show a dial does *not* come; the retry period is 10 ms, so a live connector would dial many
// times inside one.
//
use std::time::Duration;

use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    time::timeout,
};
use zenoh_config::{WhatAmI, ZenohId};

use crate::{
    api::{config::Config, session::open},
    handlers::FifoChannelHandler,
    sample::SampleKind,
    session::{TransportEvent, TransportEventsListener},
    Session,
};

const DEADLINE: Duration = Duration::from_secs(20);
const QUIET: Duration = Duration::from_millis(300);
const KEY: &str = "test/reload/key";

fn router_config(listen: &[&str], connect: &[String]) -> Config {
    let mut config = Config::default();
    config.set_mode(Some(WhatAmI::Router)).unwrap();
    config.scouting.multicast.set_enabled(Some(false)).unwrap();
    config.scouting.gossip.set_enabled(Some(false)).unwrap();
    config
        .insert_json5("listen/endpoints", &serde_json::to_string(listen).unwrap())
        .unwrap();
    // As agent-busd dials: in the background, for ever, here every 10 ms.
    config
        .insert_json5(
            "connect",
            &format!(
                r#"{{
                    "endpoints": {},
                    "timeout_ms": -1,
                    "exit_on_failure": false,
                    "retry": {{ "period_init_ms": 10, "period_max_ms": 10, "period_increase_factor": 1 }},
                }}"#,
                serde_json::to_string(connect).unwrap()
            ),
        )
        .unwrap();
    // An open that gets no answer stays in flight for the whole test.
    config
        .insert_json5("transport/unicast/open_timeout", "120000")
        .unwrap();
    config
}

fn with_connect(endpoints: &[String]) -> Config {
    router_config(&[], endpoints)
}

async fn listening_router() -> (Session, String) {
    let session = open(router_config(&["tcp/127.0.0.1:0"], &[]))
        .await
        .unwrap();
    let locator = session.info().locators().await.remove(0).to_string();
    (session, locator)
}

type Events = TransportEventsListener<FifoChannelHandler<TransportEvent>>;

async fn transport_events(session: &Session) -> Events {
    session
        .info()
        .transport_events_listener()
        .history(true)
        .await
        .unwrap()
}

/// The next transport event, which must be `kind` for `zid`.
async fn expect_event(events: &Events, kind: SampleKind, zid: ZenohId) {
    let event = timeout(DEADLINE, events.recv_async())
        .await
        .expect("no transport event before the deadline")
        .unwrap();
    assert_eq!(
        (event.kind(), *event.transport().zid()),
        (kind, zid),
        "unexpected transport event"
    );
}

fn acl(put_allowed: bool) -> Config {
    let mut config = Config::default();
    let rules = if put_allowed {
        r#"["sub", "put"]"#
    } else {
        r#"["sub"]"#
    };
    config
        .insert_json5(
            "access_control",
            &format!(
                r#"{{
                    "enabled": true,
                    "default_permission": "deny",
                    "rules": [
                        {{ "id": "sub", "permission": "allow", "flows": ["ingress"],
                           "messages": ["declare_subscriber"], "key_exprs": ["test/reload/**"] }},
                        {{ "id": "put", "permission": "allow", "flows": ["egress"],
                           "messages": ["put"], "key_exprs": ["test/reload/**"] }},
                    ],
                    "subjects": [{{ "id": "all" }}],
                    "policies": [{{ "rules": {rules}, "subjects": ["all"] }}],
                }}"#
            ),
        )
        .unwrap();
    config
}

/// A live face is judged by the new ACL at once, both ways, and its transport never drops.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_access_control_changes_a_live_face_without_reconnecting() {
    let mut config = router_config(&["tcp/127.0.0.1:0"], &[]);
    config.0.access_control = acl(true).0.access_control.clone();
    let router = open(config).await.unwrap();
    let locator = router.info().locators().await.remove(0).to_string();
    let router_events = transport_events(&router).await;

    let leaf = open(with_connect(&[locator])).await.unwrap();
    expect_event(&router_events, SampleKind::Put, leaf.zid()).await;
    let sub = leaf.declare_subscriber(KEY).await.unwrap();
    // Use a declared publisher so Zenoh maps KEY to a resource and populates the face's
    // InterceptorCache (`has_suffix() == false`), proving version-based cache invalidation.
    let publisher = router.declare_publisher(KEY).await.unwrap();

    // Allowed: put until the subscription has crossed and a sample arrives.
    let mut synced = false;
    for _ in 0..2000 {
        publisher.put("sync").await.unwrap();
        if timeout(Duration::from_millis(10), sub.recv_async())
            .await
            .is_ok()
        {
            synced = true;
            break;
        }
    }
    assert!(synced, "no sample crossed while the ACL allowed it");

    // Deny, put; allow, put: the samples are ordered, so after the marker the next sample
    // being "allowed-1" shows "denied-1" was dropped. Then the same again.
    for round in 1..=2 {
        router.update_access_control(&acl(false)).unwrap();
        publisher.put(format!("denied-{round}")).await.unwrap();
        router.update_access_control(&acl(true)).unwrap();
        publisher.put(format!("allowed-{round}")).await.unwrap();
        loop {
            let sample = timeout(DEADLINE, sub.recv_async()).await.unwrap().unwrap();
            let payload = sample.payload().try_to_string().unwrap().into_owned();
            if payload == "sync" {
                continue;
            }
            assert_eq!(payload, format!("allowed-{round}"));
            break;
        }
    }

    // An ACL that doesn't build is refused and the old one stays in force.
    let mut bad = acl(true);
    bad.insert_json5(
        "access_control/policies",
        r#"[{ "rules": ["nope"], "subjects": ["all"] }]"#,
    )
    .unwrap();
    assert!(router.update_access_control(&bad).is_err());
    publisher.put("after-bad").await.unwrap();
    let sample = timeout(DEADLINE, sub.recv_async()).await.unwrap().unwrap();
    assert_eq!(sample.payload().try_to_string().unwrap(), "after-bad");

    // The leaf's transport is the one it opened at the start: no other event came.
    assert!(router_events.try_recv().unwrap().is_none());
}

fn ingress_acl(put_allowed: bool) -> Config {
    let mut config = Config::default();
    let rules = if put_allowed {
        r#"["sub_egress", "put_ingress"]"#
    } else {
        r#"["sub_egress"]"#
    };
    config
        .insert_json5(
            "access_control",
            &format!(
                r#"{{
                    "enabled": true,
                    "default_permission": "deny",
                    "rules": [
                        {{ "id": "sub_egress", "permission": "allow", "flows": ["egress"],
                           "messages": ["declare_subscriber"], "key_exprs": ["test/reload/**"] }},
                        {{ "id": "put_ingress", "permission": "allow", "flows": ["ingress"],
                           "messages": ["put"], "key_exprs": ["test/reload/**"] }},
                    ],
                    "subjects": [{{ "id": "all" }}],
                    "policies": [{{ "rules": {rules}, "subjects": ["all"] }}],
                }}"#
            ),
        )
        .unwrap();
    config
}

/// Ingress ACL reload invalidates cached `InterceptorCache` entries for a leaf's declared
/// publisher on a live face without reconnecting.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_access_control_changes_ingress_on_live_declared_publisher() {
    let mut config = router_config(&["tcp/127.0.0.1:0"], &[]);
    config.0.access_control = ingress_acl(true).0.access_control.clone();
    let router = open(config).await.unwrap();
    let locator = router.info().locators().await.remove(0).to_string();
    let router_events = transport_events(&router).await;

    let sub = router.declare_subscriber(KEY).await.unwrap();
    let leaf = open(with_connect(&[locator])).await.unwrap();
    expect_event(&router_events, SampleKind::Put, leaf.zid()).await;
    let publisher = leaf.declare_publisher(KEY).await.unwrap();

    // Populate the leaf->router ingress InterceptorCache with an allowed sample.
    let mut synced = false;
    for _ in 0..2000 {
        publisher.put("sync").await.unwrap();
        if timeout(Duration::from_millis(10), sub.recv_async())
            .await
            .is_ok()
        {
            synced = true;
            break;
        }
    }
    assert!(synced, "no ingress sample crossed while the ACL allowed it");

    for round in 1..=2 {
        router.update_access_control(&ingress_acl(false)).unwrap();
        publisher.put(format!("denied-{round}")).await.unwrap();
        // Wait briefly so the denied frame is actually processed by the router's ingress path
        // before re-enabling the rule (TCP orders leaf->router writes, but update_access_control
        // runs locally on the router ahead of unread socket bytes unless we give the frame a beat).
        assert!(
            timeout(QUIET, async {
                loop {
                    let s = sub.recv_async().await.unwrap();
                    let p = s.payload().try_to_string().unwrap().into_owned();
                    if p != "sync" {
                        return p;
                    }
                }
            })
            .await
            .is_err(),
            "denied ingress sample crossed while ACL denied put"
        );

        router.update_access_control(&ingress_acl(true)).unwrap();
        publisher.put(format!("allowed-{round}")).await.unwrap();
        loop {
            let sample = timeout(DEADLINE, sub.recv_async()).await.unwrap().unwrap();
            let payload = sample.payload().try_to_string().unwrap().into_owned();
            if payload == "sync" {
                continue;
            }
            assert_eq!(payload, format!("allowed-{round}"));
            break;
        }
    }

    assert!(router_events.try_recv().unwrap().is_none());
}

/// An added router is dialed; removing one endpoint leaves the other transports up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_connect_endpoints_dials_added_and_keeps_unchanged() {
    let (hub_a, at_a) = listening_router().await;
    let (hub_b, at_b) = listening_router().await;
    let (hub_c, at_c) = listening_router().await;
    let a_events = transport_events(&hub_a).await;
    let b_events = transport_events(&hub_b).await;

    let leaf = open(with_connect(&[at_a.clone()])).await.unwrap();
    let leaf_events = transport_events(&leaf).await;
    expect_event(&leaf_events, SampleKind::Put, hub_a.zid()).await;
    expect_event(&a_events, SampleKind::Put, leaf.zid()).await;

    // Add B.
    leaf.update_connect_endpoints(&with_connect(&[at_a.clone(), at_b.clone()]))
        .await
        .unwrap();
    expect_event(&leaf_events, SampleKind::Put, hub_b.zid()).await;
    expect_event(&b_events, SampleKind::Put, leaf.zid()).await;

    // Drop A from the list and add C. A's transport is not closed by this (closing a revoked
    // peer is the caller's job), and B's is untouched: the leaf's next event is C's Put.
    leaf.update_connect_endpoints(&with_connect(&[at_b.clone(), at_c.clone()]))
        .await
        .unwrap();
    expect_event(&leaf_events, SampleKind::Put, hub_c.zid()).await;
    assert!(leaf_events.try_recv().unwrap().is_none());
    assert!(a_events.try_recv().unwrap().is_none());
    assert!(b_events.try_recv().unwrap().is_none());
    assert_eq!(leaf.info().routers_zid().await.count(), 3);

    // The same list again changes nothing.
    leaf.update_connect_endpoints(&with_connect(&[at_b, at_c]))
        .await
        .unwrap();
    assert!(leaf_events.try_recv().unwrap().is_none());
}

/// Reads `stream` to its end: the dialer has dropped its side.
async fn expect_closed_by_dialer(mut stream: TcpStream) {
    let mut buf = [0u8; 1024];
    timeout(DEADLINE, async {
        while matches!(stream.read(&mut buf).await, Ok(n) if n > 0) {}
    })
    .await
    .expect("the dial in flight was not dropped");
}

async fn accept(listener: &TcpListener) -> TcpStream {
    timeout(DEADLINE, listener.accept())
        .await
        .expect("no dial before the deadline")
        .unwrap()
        .0
}

async fn expect_no_dial(listener: &TcpListener) {
    assert!(
        timeout(QUIET, listener.accept()).await.is_err(),
        "a removed endpoint was dialed again"
    );
}

/// Removing an endpoint stops its retry loop, even inside an open that is in flight; adding
/// it back starts a new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_an_endpoint_stops_its_connector_mid_open() {
    // A peer that accepts TCP and never answers Zenoh's InitSyn: every open stays in flight.
    let mute = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at_mute = format!("tcp/{}", mute.local_addr().unwrap());

    let leaf = open(with_connect(&[at_mute.clone()])).await.unwrap();

    // The connector is alive and retrying: a dropped dial is followed by another.
    drop(accept(&mute).await);
    let in_flight = accept(&mute).await;

    leaf.update_connect_endpoints(&with_connect(&[]))
        .await
        .unwrap();
    expect_closed_by_dialer(in_flight).await;
    expect_no_dial(&mute).await;

    // Added back: dialed again, and retried again.
    leaf.update_connect_endpoints(&with_connect(&[at_mute]))
        .await
        .unwrap();
    drop(accept(&mute).await);
    let in_flight = accept(&mute).await;

    // Removed while the same connector is between attempts or in one: it stops too.
    leaf.update_connect_endpoints(&with_connect(&[]))
        .await
        .unwrap();
    expect_closed_by_dialer(in_flight).await;
    expect_no_dial(&mute).await;
}

/// A transport that closes is redialed only if its endpoint is still in the live list.
async fn closed_transport_redial(remove_first: bool) {
    let (hub, at_hub) = listening_router().await;
    let leaf = open(with_connect(&[at_hub.clone()])).await.unwrap();
    let leaf_events = transport_events(&leaf).await;
    expect_event(&leaf_events, SampleKind::Put, hub.zid()).await;

    if remove_first {
        leaf.update_connect_endpoints(&with_connect(&[]))
            .await
            .unwrap();
    }

    let hub_zid = hub.zid();
    hub.close().await.unwrap();
    expect_event(&leaf_events, SampleKind::Delete, hub_zid).await;

    // Take the hub's port: a redial, if there is one, lands here (refused dials are retried
    // every 10 ms until the bind).
    let addr = at_hub.strip_prefix("tcp/").unwrap();
    let port = timeout(DEADLINE, async {
        loop {
            if let Ok(listener) = TcpListener::bind(addr).await {
                break listener;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the hub's port was not released");

    if remove_first {
        expect_no_dial(&port).await;
    } else {
        accept(&port).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closed_transport_is_redialed_while_configured() {
    closed_transport_redial(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closed_transport_is_not_redialed_once_removed() {
    closed_transport_redial(true).await;
}

/// A client's single link is chosen at startup: the update is refused, and nothing changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_connect_endpoints_is_refused_on_a_client() {
    let (_hub, at_hub) = listening_router().await;
    let mut config = with_connect(&[at_hub]);
    config.set_mode(Some(WhatAmI::Client)).unwrap();
    let client = open(config).await.unwrap();
    let err = client
        .update_connect_endpoints(&with_connect(&["tcp/127.0.0.1:1".to_string()]))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("client"), "{err}");
}
