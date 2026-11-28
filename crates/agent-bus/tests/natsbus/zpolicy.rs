//! The bus's link trust and access-control policy, on in-process routers built from
//! `agent_bus::zconfig`: what crosses a link, and what a linked host is refused.

use std::time::Duration;

use serde_json::json;
use zenoh::{Session, Wait};

use crate::zrouter::{ZHost, call, call_until, free_port, linked, serve, wait_linked};

const LINK: Duration = Duration::from_secs(10);

/// A hub and its leaves, linked.
struct Net {
    hub: ZHost,
    leaves: Vec<ZHost>,
    routers: Vec<Session>,
}

impl Net {
    fn new(leaves: &[&str]) -> Self {
        let hub = ZHost::new("hub");
        let leaves: Vec<ZHost> = leaves.iter().map(|n| ZHost::new(n)).collect();
        let port = free_port();
        let url = format!("tls://127.0.0.1:{port}");
        let leaf_bundles: Vec<_> = leaves.iter().map(|l| l.bundle("")).collect();
        let mut routers = vec![hub.router(&leaf_bundles, Some(&format!("127.0.0.1:{port}")))];
        for leaf in &leaves {
            routers.push(leaf.router(&[hub.bundle(&url)], None));
        }
        for (i, r) in routers.iter().enumerate().skip(1) {
            assert!(wait_linked(r, 1, LINK), "leaf {} never linked", leaves[i - 1].name);
        }
        assert!(wait_linked(&routers[0], leaves.len(), LINK), "hub didn't see every leaf");
        Self { hub, leaves, routers }
    }
}

#[test]
fn test_routers_link_and_calls_cross_both_ways() {
    let net = Net::new(&["laptop"]);
    let hub_c = net.hub.client();
    let leaf_c = net.leaves[0].client();
    let _a = serve(&hub_c, "gomux/hub/rpc/status", "hub-status");
    let _b = serve(&leaf_c, "gomux/laptop/rpc/status", "laptop-status");

    let got = call_until(&leaf_c, "gomux/hub/rpc/status", "hub-status", LINK);
    assert_eq!(got, vec!["hub-status"]);
    let got = call_until(&hub_c, "gomux/laptop/rpc/status", "laptop-status", LINK);
    assert_eq!(got, vec!["laptop-status"]);

    // Nobody serves it: no answer, at once, not after the timeout.
    let (got, took) = call(&leaf_c, "gomux/ghost/rpc/list", Duration::from_secs(5));
    assert!(got.is_empty());
    assert!(took < Duration::from_secs(1), "an unserved call took {took:?}");
    drop(net.routers);
}

#[test]
fn test_status_events_cross_and_local_subjects_stay_home() {
    let net = Net::new(&["laptop"]);
    let hub_c = net.hub.client();
    let leaf_c = net.leaves[0].client();
    let status = hub_c.declare_subscriber("gomux/*/agent/*/status").wait().unwrap();
    let everything = hub_c.declare_subscriber("gomux/**").wait().unwrap();
    // Let the subscriptions cross the link.
    std::thread::sleep(Duration::from_millis(500));
    for _ in 0..20 {
        leaf_c.put("gomux/laptop/agent/a1/status", "ok").wait().unwrap();
        leaf_c.put("gomux/laptop/local/bus", "secret").wait().unwrap();
        std::thread::sleep(Duration::from_millis(25));
    }
    std::thread::sleep(Duration::from_millis(300));
    let mut statuses = 0;
    while let Ok(Some(s)) = status.try_recv() {
        assert_eq!(s.key_expr().as_str(), "gomux/laptop/agent/a1/status");
        statuses += 1;
    }
    assert!(statuses > 0, "no status event crossed the link");
    while let Ok(Some(s)) = everything.try_recv() {
        assert!(
            !s.key_expr().as_str().contains("/local/"),
            "a local subject crossed: {}",
            s.key_expr()
        );
    }
    assert_eq!(linked(&net.routers[1]), 1);
}

#[test]
fn test_router_config_refuses_bundles_it_cannot_bless() {
    let hub = ZHost::new("hub");
    let leaf = ZHost::new("laptop");
    let spec = |peers: &[agent_bus::PeerBundle]| {
        agent_bus::zconfig::router_json(&agent_bus::zconfig::RouterSpec {
            dir: hub.dir(),
            id: &hub.id,
            peers,
            listen: Some("127.0.0.1:0"),
            remote_ops: None,
        })
    };
    let mut old = leaf.bundle("");
    old.cert.clear();
    let err = spec(&[old]).unwrap_err().to_string();
    assert!(err.contains("has no certificate") && err.contains("agent bus export"), "{err}");

    let mut wrong = leaf.bundle("");
    wrong.cert = String::from_utf8(ZHost::new("other").id.cert_pem.clone()).unwrap();
    let err = spec(&[wrong]).unwrap_err().to_string();
    assert!(err.contains("doesn't match its pinned"), "{err}");

    let mut twin = leaf.bundle("");
    twin.host = "laptop2".into();
    let mut twin_cert = ZHost::new("laptop");
    twin.cert = String::from_utf8(std::mem::take(&mut twin_cert.id.cert_pem)).unwrap();
    twin.cert_sha = twin_cert.id.cert_sha.clone();
    let err = spec(&[leaf.bundle(""), twin]).unwrap_err().to_string();
    assert!(err.contains("same common name"), "{err}");

    let err = agent_bus::zconfig::router_json(&agent_bus::zconfig::RouterSpec {
        dir: leaf.dir(),
        id: &leaf.id,
        peers: &[hub.bundle("tls://a:1"), ZHost::new("hub2").bundle("tls://b:1")],
        listen: None,
        remote_ops: None,
    })
    .unwrap_err()
    .to_string();
    assert!(err.contains("more than one trusted peer is a hub"), "{err}");

    let ops = vec!["nope".to_string()];
    let err = agent_bus::zconfig::router_json(&agent_bus::zconfig::RouterSpec {
        dir: hub.dir(),
        id: &hub.id,
        peers: &[],
        listen: None,
        remote_ops: Some(&ops),
    })
    .unwrap_err()
    .to_string();
    assert!(err.contains("unknown op"), "{err}");
    let _ = json!(null);
}
