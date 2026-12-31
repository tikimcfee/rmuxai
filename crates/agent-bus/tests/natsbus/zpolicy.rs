//! The bus's link trust and access-control policy, on in-process routers built from
//! `agent_bus::zconfig`: what crosses a link, and what a linked host is refused.

use std::time::Duration;

use serde_json::json;
use zenoh::{Session, Wait};

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::zrouter::{
    ZHost, call, call_until, linked, narrowed_ops, open_json, serve, tls_addr, tls_url,
    try_open_json, wait_connect_refused, wait_linked, watch_connect_refusals,
};

const LINK: Duration = Duration::from_secs(10);

/// A hub and its leaves, linked.
struct Net {
    hub: ZHost,
    leaves: Vec<ZHost>,
    routers: Vec<Session>,
}

impl Net {
    fn new(leaves: &[&str]) -> Self {
        Self::with(leaves, None)
    }

    /// `compromised` names a leaf whose router runs without its own access-control list: a
    /// trusted host whose software is not ours any more. Only the hub's list stands.
    fn with(leaves: &[&str], compromised: Option<&str>) -> Self {
        Self::build(leaves, compromised, true)
    }

    fn build(leaves: &[&str], compromised: Option<&str>, hub_acl: bool) -> Self {
        Self::build_one_way(leaves, compromised, hub_acl, None, false)
    }

    /// `web` is a one-way host whose router has no list of its own (a public server someone
    /// got into), beside `phone`. The hub serves every op, so what it refuses `web` is
    /// refused for being one-way.
    ///
    /// `web`'s router is still an honest one: it asks only for what the hub told it of, and
    /// the hub tells it nothing. With `knows_all` the hub tells it what it tells any host, as
    /// if it had found out for itself, so only the hub's rules on what comes in stand.
    fn one_way_web(knows_all: bool) -> Self {
        Self::build_one_way(&["web", "phone"], Some("web"), true, Some("web"), knows_all)
    }

    fn build_one_way(
        leaves: &[&str],
        compromised: Option<&str>,
        hub_acl: bool,
        one_way: Option<&str>,
        knows_all: bool,
    ) -> Self {
        let hub = ZHost::new("hub");
        let leaves: Vec<ZHost> = leaves.iter().map(|n| ZHost::new(n)).collect();
        let leaf_bundles: Vec<_> = leaves
            .iter()
            .map(|l| {
                let mut b = l.bundle("");
                b.one_way = one_way == Some(l.name.as_str());
                b
            })
            .collect();
        let ops = if one_way.is_some() {
            agent_bus::ALL_OPS.iter().map(|op| op.to_string()).collect()
        } else {
            narrowed_ops()
        };
        let mut hub_cfg = hub.router_json(&leaf_bundles, Some("127.0.0.1:0"), Some(&ops));
        if knows_all {
            let mut ordinary = leaf_bundles.clone();
            ordinary.iter_mut().for_each(|b| b.one_way = false);
            let open = hub.router_json(&ordinary, Some("127.0.0.1:0"), Some(&ops));
            for id in [
                "out-events",
                "out-serve",
                "out-reply",
                "out-stream-put",
                "out-stream-sub",
            ] {
                take_rule(&mut hub_cfg, &open, &format!("peer0-{id}"));
            }
        }
        if !hub_acl {
            hub_cfg["access_control"] = json!({ "enabled": false });
        }
        let hub_router = open_json(&hub_cfg);
        let url = tls_url(&hub_router);
        let mut routers = vec![hub_router];
        for leaf in &leaves {
            let mut cfg = leaf.router_json(&[hub.bundle(&url)], None, Some(&ops));
            if compromised == Some(leaf.name.as_str()) {
                cfg["access_control"] = json!({ "enabled": false });
            }
            routers.push(open_json(&cfg));
        }
        for (i, r) in routers.iter().enumerate().skip(1) {
            assert!(
                wait_linked(r, 1, LINK),
                "leaf {} never linked",
                leaves[i - 1].name
            );
        }
        assert!(
            wait_linked(&routers[0], leaves.len(), LINK),
            "hub didn't see every leaf"
        );
        Self {
            hub,
            leaves,
            routers,
        }
    }
}

/// Gives the first leaf in `cfg` the rule `id` as `from` has it.
fn take_rule(cfg: &mut serde_json::Value, from: &serde_json::Value, id: &str) {
    let rules = from["access_control"]["rules"].as_array().unwrap();
    let rule = rules.iter().find(|r| r["id"] == id).expect(id).clone();
    let acl = &mut cfg["access_control"];
    let rules = acl["rules"].as_array_mut().unwrap();
    rules.retain(|r| r["id"] != id);
    rules.push(rule);
    let policies = acl["policies"].as_array_mut().unwrap();
    let policy = policies
        .iter_mut()
        .find(|p| p["subjects"][0] == "peer0")
        .unwrap();
    let ids = policy["rules"].as_array_mut().unwrap();
    if !ids.iter().any(|r| r == id) {
        ids.push(json!(id));
    }
}

#[test]
fn test_routers_link_and_calls_cross_both_ways() {
    let net = Net::new(&["laptop"]);
    let hub_c = net.hub.client();
    let leaf_c = net.leaves[0].client();
    let _a = serve(&hub_c, "rmux/hub/rpc/status/*", "hub-status");
    let _b = serve(&leaf_c, "rmux/laptop/rpc/status/*", "laptop-status");

    let got = call_until(&leaf_c, "rmux/hub/rpc/status/laptop", "hub-status", LINK);
    assert_eq!(got, vec!["hub-status"]);
    let got = call_until(&hub_c, "rmux/laptop/rpc/status/hub", "laptop-status", LINK);
    assert_eq!(got, vec!["laptop-status"]);

    // Nobody serves it: no answer, at once, not after the timeout.
    let (got, took) = call(
        &leaf_c,
        "rmux/ghost/rpc/fleet/laptop",
        Duration::from_secs(5),
    );
    assert!(got.is_empty());
    assert!(
        took < Duration::from_secs(1),
        "an unserved call took {took:?}"
    );
    drop(net.routers);
}

#[test]
fn test_status_events_cross_and_local_subjects_stay_home() {
    let net = Net::new(&["laptop"]);
    let hub_c = net.hub.client();
    let leaf_c = net.leaves[0].client();
    let status = hub_c
        .declare_subscriber("rmux/*/agent/*/status")
        .wait()
        .unwrap();
    let everything = hub_c.declare_subscriber("rmux/**").wait().unwrap();
    // Let the subscriptions cross the link.
    std::thread::sleep(Duration::from_millis(500));
    for _ in 0..20 {
        leaf_c
            .put("rmux/laptop/agent/a1/status", "ok")
            .wait()
            .unwrap();
        leaf_c
            .put("rmux/laptop/local/bus", "secret")
            .wait()
            .unwrap();
        std::thread::sleep(Duration::from_millis(25));
    }
    std::thread::sleep(Duration::from_millis(300));
    let mut statuses = 0;
    while let Ok(Some(s)) = status.try_recv() {
        assert_eq!(s.key_expr().as_str(), "rmux/laptop/agent/a1/status");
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
    assert!(
        err.contains("has no certificate") && err.contains("agent bus export"),
        "{err}"
    );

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

    // A peer bearing this host's name, or one it had, in any case: its calls would name it.
    std::fs::write(hub.dir().join("host.previous"), "oldhub\n").unwrap();
    for name in ["HUB", "hub", "OldHub"] {
        let mut me = leaf.bundle("");
        me.host = name.into();
        let err = spec(&[me]).unwrap_err().to_string();
        assert!(err.contains("this host's name"), "{name}: {err}");
    }

    let err = agent_bus::zconfig::router_json(&agent_bus::zconfig::RouterSpec {
        dir: leaf.dir(),
        id: &leaf.id,
        peers: &[
            hub.bundle("tls://a:1"),
            ZHost::new("hub2").bundle("tls://b:1"),
        ],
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

/// Counts the queries a queryable receives, answering each with `answer`.
fn serve_counting(
    s: &Session,
    key: &str,
    answer: &'static str,
) -> (zenoh::query::Queryable<()>, Arc<AtomicUsize>) {
    let n = Arc::new(AtomicUsize::new(0));
    let seen = n.clone();
    let q = s
        .declare_queryable(key.to_string())
        .callback(move |q| {
            seen.fetch_add(1, Ordering::SeqCst);
            let k = q.key_expr().clone();
            let _ = q.reply(k, answer).wait();
        })
        .wait()
        .unwrap();
    (q, n)
}

fn drain_keys(
    sub: &zenoh::pubsub::Subscriber<zenoh::handlers::FifoChannelHandler<zenoh::sample::Sample>>,
) -> Vec<String> {
    let mut keys = Vec::new();
    while let Ok(Some(s)) = sub.try_recv() {
        keys.push(s.key_expr().as_str().to_string());
    }
    keys
}

#[test]
fn test_hub_refuses_a_compromised_leaf() {
    // laptop is trusted, but its router has no list of its own: every refusal here is the
    // hub's. (The refusal table the NATS bus tested, against Zenoh's access control.)
    let net = Net::with(&["laptop", "phone"], Some("laptop"));
    let hub_c = net.hub.client();
    let mallory = net.leaves[0].client();
    let phone_c = net.leaves[1].client();

    let _hub_status = serve(&hub_c, "rmux/hub/rpc/status/*", "hub");
    let _hub_keys = serve(&hub_c, "rmux/hub/rpc/keys/*", "hub-keys");
    let _hub_local = serve(&hub_c, "rmux/hub/local/bus", "hub-local");
    let _phone_status = serve(&phone_c, "rmux/phone/rpc/status/*", "phone");
    // mallory serves other hosts' ops, to catch their calls or answer in their place.
    let (_m1, caught_hub) = serve_counting(&mallory, "rmux/hub/rpc/**", "forged");
    let (_m2, caught_phone) = serve_counting(&mallory, "rmux/phone/rpc/**", "forged");

    let hub_events = hub_c
        .declare_subscriber("rmux/*/agent/*/status")
        .wait()
        .unwrap();
    let hub_focus = hub_c.declare_subscriber("rmux/*/focus").wait().unwrap();
    let phone_events = phone_c
        .declare_subscriber("rmux/*/agent/*/status")
        .wait()
        .unwrap();
    let mallory_all = mallory.declare_subscriber("rmux/**").wait().unwrap();

    // Allowed things work first, so the refusals below aren't a link that never came up.
    // (mallory's own calls also reach its own forged queryables, on its own router.)
    assert!(
        call_until(&mallory, "rmux/hub/rpc/status/laptop", "hub", LINK).contains(&"hub".into())
    );
    assert_eq!(
        call_until(&phone_c, "rmux/hub/rpc/status/phone", "hub", LINK),
        vec!["hub"]
    );
    assert_eq!(
        call_until(&hub_c, "rmux/phone/rpc/status/hub", "phone", LINK),
        vec!["phone"]
    );
    assert!(
        call_until(&mallory, "rmux/phone/rpc/status/laptop", "phone", LINK)
            .contains(&"phone".into())
    );
    caught_hub.store(0, Ordering::SeqCst);
    caught_phone.store(0, Ordering::SeqCst);

    // Calls for the hub and phone reach only them: mallory neither answers nor sees them.
    for _ in 0..5 {
        assert_eq!(call(&hub_c, "rmux/hub/rpc/status/hub", LINK).0, vec!["hub"]);
        assert_eq!(
            call(&phone_c, "rmux/hub/rpc/status/phone", LINK).0,
            vec!["hub"]
        );
        assert_eq!(
            call(&hub_c, "rmux/phone/rpc/status/hub", LINK).0,
            vec!["phone"]
        );
    }
    assert_eq!(
        caught_hub.load(Ordering::SeqCst),
        0,
        "mallory received calls for the hub"
    );
    assert_eq!(
        caught_phone.load(Ordering::SeqCst),
        0,
        "mallory received calls for phone"
    );

    // An op the hub doesn't serve to peers, and its local subjects: no answer, at once.
    for key in [
        "rmux/hub/rpc/keys/laptop",
        "rmux/hub/rpc/status",
        "rmux/hub/local/bus",
        "rmux/hub/local/flush",
    ] {
        // Only mallory's own forged queryable (on its own router) may answer.
        let (got, took) = call(&mallory, key, Duration::from_secs(5));
        assert!(
            got.iter().all(|g| g == "forged"),
            "the hub answered mallory on {key}: {got:?}"
        );
        assert!(
            took < Duration::from_secs(1),
            "refusing {key} took {took:?}"
        );
    }

    // mallory speaks for others: status and focus as the hub and as phone.
    std::thread::sleep(Duration::from_millis(300));
    for _ in 0..10 {
        for key in [
            "rmux/hub/agent/forged/status",
            "rmux/phone/agent/forged/status",
            "rmux/hub/focus",
            "rmux/phone/focus",
            "rmux/hub/local/bus",
        ] {
            mallory.put(key, "forged").wait().unwrap();
        }
        // and as itself, which is allowed.
        mallory
            .put("rmux/laptop/agent/a1/status", "ok")
            .wait()
            .unwrap();
        hub_c.put("rmux/hub/local/secret", "secret").wait().unwrap();
        hub_c.put("rmux/hub/agent/a1/status", "ok").wait().unwrap();
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(500));

    let hub_seen = drain_keys(&hub_events);
    assert!(
        hub_seen.iter().any(|k| k == "rmux/laptop/agent/a1/status"),
        "{hub_seen:?}"
    );
    assert!(
        !hub_seen.iter().any(|k| k.contains("forged")),
        "hub saw forged status: {hub_seen:?}"
    );
    let focus_seen = drain_keys(&hub_focus);
    assert!(
        focus_seen.is_empty(),
        "hub saw forged focus: {focus_seen:?}"
    );
    let phone_seen = drain_keys(&phone_events);
    assert!(
        phone_seen
            .iter()
            .any(|k| k == "rmux/laptop/agent/a1/status"),
        "{phone_seen:?}"
    );
    assert!(
        phone_seen.iter().any(|k| k == "rmux/hub/agent/a1/status"),
        "{phone_seen:?}"
    );
    assert!(
        !phone_seen.iter().any(|k| k.contains("forged")),
        "phone saw forged status: {phone_seen:?}"
    );
    // A subscription to everything gets mallory only what any peer may see (and its own
    // puts, on its own router): never the hub's local subjects.
    let mallory_seen = drain_keys(&mallory_all);
    assert!(
        !mallory_seen.iter().any(|k| k == "rmux/hub/local/secret"),
        "the hub's local subjects reached mallory: {mallory_seen:?}"
    );
}

/// The events `agent events --all-kinds` reads (lifecycle, sessions, store changes) and the
/// hosts' alive tokens: a linked host publishes and holds them for itself only, and a
/// compromised one can't speak or be alive for the hub or another host.
#[test]
fn test_lifecycle_session_changed_and_alive_stay_with_their_host() {
    let net = Net::with(&["laptop", "phone"], Some("laptop"));
    let hub_c = net.hub.client();
    let mallory = net.leaves[0].client();
    let phone_c = net.leaves[1].client();

    // Readers subscribe to the event keys themselves (a `rmux/**` subscription isn't one a
    // link carries), and follow every host's tokens.
    let events = |s: &Session| {
        [
            "rmux/*/agent/*/lifecycle",
            "rmux/*/session",
            "rmux/*/changed",
        ]
        .map(|k| s.declare_subscriber(k).wait().unwrap())
    };
    let tokens = |s: &Session| {
        ["rmux/*/alive", "rmux/*/serves/*"].map(|k| {
            s.liveliness()
                .declare_subscriber(k)
                .history(true)
                .wait()
                .unwrap()
        })
    };
    let drain_all = |subs: &[zenoh::pubsub::Subscriber<
        zenoh::handlers::FifoChannelHandler<zenoh::sample::Sample>,
    >]| subs.iter().flat_map(drain_keys).collect::<Vec<_>>();
    let hub_events = events(&hub_c);
    let phone_events = events(&phone_c);
    let hub_tokens = tokens(&hub_c);
    let phone_tokens = tokens(&phone_c);
    // Let the subscriptions cross both links.
    std::thread::sleep(Duration::from_millis(500));

    // mallory holds its own tokens, and forges the hub's and phone's.
    let mut held = Vec::new();
    for key in [
        "rmux/laptop/alive",
        "rmux/laptop/serves/index",
        "rmux/hub/alive",
        "rmux/phone/alive",
        "rmux/hub/serves/index",
        "rmux/phone/serves/index",
    ] {
        held.push(mallory.liveliness().declare_token(key).wait().unwrap());
    }
    for _ in 0..10 {
        for key in [
            "rmux/hub/agent/forged/lifecycle",
            "rmux/phone/agent/forged/lifecycle",
            "rmux/hub/session",
            "rmux/phone/session",
            "rmux/hub/changed",
            "rmux/phone/changed",
        ] {
            mallory.put(key, "forged").wait().unwrap();
        }
        for key in [
            "rmux/laptop/agent/a1/lifecycle",
            "rmux/laptop/session",
            "rmux/laptop/changed",
        ] {
            mallory.put(key, "ok").wait().unwrap();
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(700));

    for (who, subs) in [("hub", &hub_events), ("phone", &phone_events)] {
        let seen = drain_all(subs);
        for key in [
            "rmux/laptop/agent/a1/lifecycle",
            "rmux/laptop/session",
            "rmux/laptop/changed",
        ] {
            assert!(
                seen.iter().any(|k| k == key),
                "{who} missed {key}: {seen:?}"
            );
        }
        assert!(
            !seen
                .iter()
                .any(|k| k.starts_with("rmux/hub/") || k.starts_with("rmux/phone/")),
            "{who} saw mallory speak for another host: {seen:?}"
        );
    }
    for (who, subs) in [("hub", &hub_tokens), ("phone", &phone_tokens)] {
        let seen = drain_all(subs);
        for key in ["rmux/laptop/alive", "rmux/laptop/serves/index"] {
            assert!(
                seen.iter().any(|k| k == key),
                "{who} missed laptop's own {key}: {seen:?}"
            );
        }
        assert!(
            !seen
                .iter()
                .any(|k| k.starts_with("rmux/hub/") || k.starts_with("rmux/phone/")),
            "{who} took a token mallory forged: {seen:?}"
        );
    }

    // A host's own tokens, held by its own bus, reach the others; a reader that follows
    // with history after they were declared still gets them.
    let _phone_own = ["rmux/phone/alive", "rmux/phone/serves/index"]
        .map(|k| phone_c.liveliness().declare_token(k).wait().unwrap());
    std::thread::sleep(Duration::from_millis(500));
    let late = tokens(&hub_c);
    std::thread::sleep(Duration::from_millis(500));
    let seen = drain_all(&late);
    for key in [
        "rmux/phone/alive",
        "rmux/phone/serves/index",
        "rmux/laptop/alive",
    ] {
        assert!(
            seen.iter().any(|k| k == key),
            "a late follower on the hub missed {key}: {seen:?}"
        );
    }
}

#[test]
fn test_leaf_refuses_its_ops_off_the_list_and_calls_as_itself() {
    // The leaf's own list: the hub (trusted as the router) still can't call laptop's ops
    // that aren't served remotely, or answer laptop's calls for itself.
    let net = Net::new(&["laptop"]);
    let hub_c = net.hub.client();
    let leaf_c = net.leaves[0].client();
    let _ok = serve(&leaf_c, "rmux/laptop/rpc/status/*", "laptop");
    let _keys = serve(&leaf_c, "rmux/laptop/rpc/keys/*", "laptop-keys");
    let _spawn = serve(&leaf_c, "rmux/laptop/rpc/spawn/*", "laptop-spawn");
    assert_eq!(
        call_until(&hub_c, "rmux/laptop/rpc/status/hub", "laptop", LINK),
        vec!["laptop"]
    );
    for key in [
        "rmux/laptop/rpc/keys/hub",
        "rmux/laptop/rpc/spawn/hub",
        "rmux/laptop/rpc/resume/hub",
        "rmux/laptop/rpc/status",
    ] {
        let (got, took) = call(&hub_c, key, Duration::from_secs(5));
        assert!(got.is_empty(), "the hub got an answer on {key}: {got:?}");
        assert!(
            took < Duration::from_secs(1),
            "refusing {key} took {took:?}"
        );
    }
    // The hub serving laptop's own ops gets none of laptop's calls.
    let (_fake, caught) = serve_counting(&hub_c, "rmux/laptop/rpc/*/*", "forged");
    std::thread::sleep(Duration::from_millis(300));
    for _ in 0..5 {
        assert_eq!(
            call(&leaf_c, "rmux/laptop/rpc/status/laptop", LINK).0,
            vec!["laptop"]
        );
    }
    assert_eq!(
        caught.load(Ordering::SeqCst),
        0,
        "the hub received laptop's own calls"
    );
}

#[test]
fn test_unblessed_hosts_cannot_link() {
    let hub = ZHost::new("hub");
    let leaf = ZHost::new("laptop");
    let intruder = ZHost::new("intruder");
    let _hub = hub.router(&[leaf.bundle("")], Some("127.0.0.1:0"));
    let addr = tls_addr(&_hub);
    let url = format!("tls://{addr}");

    // A host the hub hasn't blessed, dialing it with its own certificate.
    let since = watch_connect_refusals();
    let r = intruder.router(&[hub.bundle(&url)], None);
    wait_connect_refused(&r, &addr, since, LINK, "an unblessed host linked");
    drop(r);

    // A host presenting a blessed host's certificate with its own key: refused by TLS.
    let mut cfg = intruder.router_json(&[hub.bundle(&url)], None, None);
    cfg["transport"]["link"]["tls"]["connect_certificate_base64"] =
        json!(base64_of(&leaf.id.cert_pem));
    // (An error at start is a refusal too: the key doesn't match the certificate.)
    let since = watch_connect_refusals();
    if let Ok(r) = try_open_json(&cfg) {
        wait_connect_refused(&r, &addr, since, LINK, "a stolen certificate linked");
    }

    // The real leaf, dialing an impostor hub at the address it expects.
    let impostor = ZHost::new("hub");
    let _imp = impostor.router(&[leaf.bundle("")], Some("127.0.0.1:0"));
    let imp_addr = tls_addr(&_imp);
    let since = watch_connect_refusals();
    let r = leaf.router(&[hub.bundle(&format!("tls://{imp_addr}"))], None);
    wait_connect_refused(
        &r,
        &imp_addr,
        since,
        LINK,
        "the leaf linked to an impostor hub",
    );
}

fn base64_of(data: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(data)
}

#[test]
fn test_three_hosts_relay_calls_and_events_through_the_hub() {
    let net = Net::new(&["laptop", "phone"]);
    let laptop = net.leaves[0].client();
    let phone = net.leaves[1].client();
    let _p = serve(&phone, "rmux/phone/rpc/fleet/*", "phone-fleet");
    assert_eq!(
        call_until(&laptop, "rmux/phone/rpc/fleet/laptop", "phone-fleet", LINK),
        vec!["phone-fleet"]
    );
    let events = laptop
        .declare_subscriber("rmux/phone/agent/*/status")
        .wait()
        .unwrap();
    std::thread::sleep(Duration::from_millis(500));
    for _ in 0..10 {
        phone.put("rmux/phone/agent/x/status", "ok").wait().unwrap();
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        !drain_keys(&events).is_empty(),
        "phone's events never reached laptop"
    );
}

type SampleSub =
    zenoh::pubsub::Subscriber<zenoh::handlers::FifoChannelHandler<zenoh::sample::Sample>>;

/// "key=payload" for each sample `sub` holds.
fn drain_samples(sub: &SampleSub) -> Vec<String> {
    let mut got = Vec::new();
    while let Ok(Some(s)) = sub.try_recv() {
        got.push(format!(
            "{}={}",
            s.key_expr(),
            String::from_utf8_lossy(&s.payload().to_bytes())
        ));
    }
    got
}

#[test]
fn test_client_focus_crosses_from_its_own_host_only() {
    // Display-client focus (rmux/<host>/focus/<client>): every host may read and follow any
    // host's records, and only the host itself may publish or answer for them. laptop is
    // compromised, so these refusals are the hub's list.
    let net = Net::with(&["laptop", "phone"], Some("laptop"));
    let hub_c = net.hub.client();
    let mallory = net.leaves[0].client();
    let phone_c = net.leaves[1].client();

    let _hub_wall = serve(&hub_c, "rmux/hub/focus/*", "hub-wall");
    let _phone_wall = serve(&phone_c, "rmux/phone/focus/*", "phone-wall");
    let (_m1, caught_hub) = serve_counting(&mallory, "rmux/hub/focus/*", "forged");
    let (_m2, caught_phone) = serve_counting(&mallory, "rmux/phone/focus/*", "forged");

    let hub_sub = hub_c.declare_subscriber("rmux/*/focus/*").wait().unwrap();
    let hub_legacy = hub_c.declare_subscriber("rmux/*/focus").wait().unwrap();
    let phone_sub = phone_c.declare_subscriber("rmux/*/focus/*").wait().unwrap();
    let mallory_sub = mallory.declare_subscriber("rmux/*/focus/*").wait().unwrap();

    // Reads cross every way, mallory's included.
    assert_eq!(
        call_until(&hub_c, "rmux/phone/focus/wall", "phone-wall", LINK),
        vec!["phone-wall"]
    );
    assert_eq!(
        call_until(&phone_c, "rmux/hub/focus/wall", "hub-wall", LINK),
        vec!["hub-wall"]
    );
    assert!(
        call_until(&mallory, "rmux/phone/focus/wall", "phone-wall", LINK)
            .contains(&"phone-wall".into())
    );
    caught_hub.store(0, Ordering::SeqCst);
    caught_phone.store(0, Ordering::SeqCst);
    for _ in 0..5 {
        assert_eq!(
            call(&hub_c, "rmux/phone/focus/wall", LINK).0,
            vec!["phone-wall"]
        );
        assert_eq!(
            call(&phone_c, "rmux/hub/focus/wall", LINK).0,
            vec!["hub-wall"]
        );
    }
    assert_eq!(
        caught_hub.load(Ordering::SeqCst) + caught_phone.load(Ordering::SeqCst),
        0,
        "mallory received queries for other hosts' focus"
    );

    std::thread::sleep(Duration::from_millis(300));
    for _ in 0..10 {
        phone_c
            .put("rmux/phone/focus/wall", "phone")
            .wait()
            .unwrap();
        hub_c.put("rmux/hub/focus/wall", "hub").wait().unwrap();
        mallory
            .put("rmux/laptop/focus/wall", "laptop")
            .wait()
            .unwrap();
        mallory
            .put("rmux/phone/focus/wall", "forged")
            .wait()
            .unwrap();
        mallory.put("rmux/hub/focus/wall", "forged").wait().unwrap();
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(500));

    let hub_seen = drain_samples(&hub_sub);
    for want in [
        "rmux/phone/focus/wall=phone",
        "rmux/laptop/focus/wall=laptop",
    ] {
        assert!(hub_seen.iter().any(|k| k == want), "hub: {hub_seen:?}");
    }
    assert!(
        !hub_seen.iter().any(|k| k.ends_with("=forged")),
        "hub saw forged focus: {hub_seen:?}"
    );
    let phone_seen = drain_samples(&phone_sub);
    for want in ["rmux/hub/focus/wall=hub", "rmux/laptop/focus/wall=laptop"] {
        assert!(
            phone_seen.iter().any(|k| k == want),
            "phone: {phone_seen:?}"
        );
    }
    assert!(
        !phone_seen.iter().any(|k| k.ends_with("=forged")),
        "phone saw forged focus: {phone_seen:?}"
    );
    let mallory_seen = drain_samples(&mallory_sub);
    assert!(
        mallory_seen
            .iter()
            .any(|k| k == "rmux/phone/focus/wall=phone"),
        "mallory: {mallory_seen:?}"
    );
    // The host-wide focus key and the client keys don't match each other.
    let legacy = drain_keys(&hub_legacy);
    assert!(
        legacy.is_empty(),
        "client focus reached rmux/*/focus: {legacy:?}"
    );
}

#[test]
fn test_leaf_refuses_focus_as_itself_from_its_hub() {
    // laptop's own list: a compromised hub can neither answer laptop's own focus queries nor
    // publish focus as laptop, and still reads laptop's records.
    let net = Net::build(&["laptop"], None, false);
    let hub_c = net.hub.client();
    let leaf_c = net.leaves[0].client();
    let _wall = serve(&leaf_c, "rmux/laptop/focus/*", "laptop-wall");
    assert_eq!(
        call_until(&hub_c, "rmux/laptop/focus/wall", "laptop-wall", LINK),
        vec!["laptop-wall"]
    );
    let (_fake, caught) = serve_counting(&hub_c, "rmux/laptop/focus/*", "forged");
    let sub = leaf_c
        .declare_subscriber("rmux/laptop/focus/*")
        .wait()
        .unwrap();
    std::thread::sleep(Duration::from_millis(500));
    for _ in 0..10 {
        assert_eq!(
            call(&leaf_c, "rmux/laptop/focus/wall", LINK).0,
            vec!["laptop-wall"]
        );
        hub_c
            .put("rmux/laptop/focus/wall", "forged")
            .wait()
            .unwrap();
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        caught.load(Ordering::SeqCst),
        0,
        "the hub received laptop's own focus queries"
    );
    let seen = drain_samples(&sub);
    assert!(
        seen.is_empty(),
        "the hub published focus as laptop: {seen:?}"
    );
}

#[test]
fn test_leaf_refuses_its_own_tokens_from_its_hub() {
    // laptop's own list: a compromised hub can't hold laptop's alive or serves tokens for it,
    // nor publish its lifecycle, sessions or store changes; its own hub token still crosses.
    let net = Net::build(&["laptop"], None, false);
    let hub_c = net.hub.client();
    let leaf_c = net.leaves[0].client();
    let tokens = leaf_c
        .liveliness()
        .declare_subscriber("rmux/*/alive")
        .history(true)
        .wait()
        .unwrap();
    let serves = leaf_c
        .liveliness()
        .declare_subscriber("rmux/*/serves/*")
        .history(true)
        .wait()
        .unwrap();
    let events = [
        "rmux/laptop/agent/*/lifecycle",
        "rmux/laptop/session",
        "rmux/laptop/changed",
    ]
    .map(|k| leaf_c.declare_subscriber(k).wait().unwrap());
    std::thread::sleep(Duration::from_millis(500));
    let _held = [
        "rmux/hub/alive",
        "rmux/laptop/alive",
        "rmux/laptop/serves/index",
    ]
    .map(|k| hub_c.liveliness().declare_token(k).wait().unwrap());
    for _ in 0..10 {
        for key in [
            "rmux/laptop/agent/forged/lifecycle",
            "rmux/laptop/session",
            "rmux/laptop/changed",
        ] {
            hub_c.put(key, "forged").wait().unwrap();
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(500));
    let seen: Vec<String> = [&tokens, &serves]
        .into_iter()
        .flat_map(drain_keys)
        .collect();
    assert!(seen.iter().any(|k| k == "rmux/hub/alive"), "{seen:?}");
    assert!(
        !seen.iter().any(|k| k.starts_with("rmux/laptop/")),
        "the hub held laptop's tokens: {seen:?}"
    );
    let seen: Vec<String> = events.iter().flat_map(drain_keys).collect();
    assert!(seen.is_empty(), "the hub published as laptop: {seen:?}");
}

#[test]
fn test_message_lines_cross_from_their_own_host_only() {
    // rmux/<host>/message: export's message lines. Every host may follow every host's; only
    // the host itself may publish them. laptop is compromised: the refusals are the hub's.
    let net = Net::with(&["laptop", "phone"], Some("laptop"));
    let hub_c = net.hub.client();
    let mallory = net.leaves[0].client();
    let phone_c = net.leaves[1].client();
    let hub_sub = hub_c.declare_subscriber("rmux/*/message").wait().unwrap();
    let phone_sub = phone_c.declare_subscriber("rmux/*/message").wait().unwrap();
    std::thread::sleep(Duration::from_millis(500));
    for _ in 0..10 {
        phone_c.put("rmux/phone/message", "phone").wait().unwrap();
        hub_c.put("rmux/hub/message", "hub").wait().unwrap();
        mallory.put("rmux/laptop/message", "laptop").wait().unwrap();
        mallory.put("rmux/phone/message", "forged").wait().unwrap();
        mallory.put("rmux/hub/message", "forged").wait().unwrap();
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(500));
    let hub_seen = drain_samples(&hub_sub);
    for want in ["rmux/phone/message=phone", "rmux/laptop/message=laptop"] {
        assert!(hub_seen.iter().any(|k| k == want), "hub: {hub_seen:?}");
    }
    assert!(
        !hub_seen.iter().any(|k| k.ends_with("=forged")),
        "hub saw forged message lines: {hub_seen:?}"
    );
    let phone_seen = drain_samples(&phone_sub);
    for want in ["rmux/hub/message=hub", "rmux/laptop/message=laptop"] {
        assert!(
            phone_seen.iter().any(|k| k == want),
            "phone: {phone_seen:?}"
        );
    }
    assert!(
        !phone_seen.iter().any(|k| k.ends_with("=forged")),
        "phone saw forged message lines: {phone_seen:?}"
    );
}

#[test]
fn test_control_without_the_hubs_list_forgeries_cross() {
    // The refusal tests above can tell a working list from a missing one: with the hub's list
    // off as well, a compromised leaf's forged status reaches the hub.
    let net = Net::build(&["laptop"], Some("laptop"), false);
    let hub_c = net.hub.client();
    let mallory = net.leaves[0].client();
    let events = hub_c
        .declare_subscriber("rmux/*/agent/*/status")
        .wait()
        .unwrap();
    std::thread::sleep(Duration::from_millis(500));
    for _ in 0..10 {
        mallory
            .put("rmux/hub/agent/forged/status", "forged")
            .wait()
            .unwrap();
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        drain_keys(&events).iter().any(|k| k.contains("forged")),
        "without any list, the forged status should have crossed (is the test still testing?)"
    );
}

#[test]
fn test_a_hub_with_no_trusted_peers_listens_and_refuses_everyone() {
    let hub = ZHost::new("hub");
    let leaf = ZHost::new("laptop");
    let _hub = hub.router(&[], Some("127.0.0.1:0"));
    let addr = tls_addr(&_hub);
    assert!(
        std::net::TcpStream::connect(&addr).is_ok(),
        "the hub isn't listening on {addr}"
    );
    let since = watch_connect_refusals();
    let r = leaf.router(&[hub.bundle(&format!("tls://{addr}"))], None);
    wait_connect_refused(
        &r,
        &addr,
        since,
        LINK,
        "a hub trusting no one let a leaf link",
    );
}

#[test]
fn test_wildcard_queryables_cross_and_ops_off_the_list_stay_refused() {
    // A host may serve all its verified ops on one wildcard queryable (rmux/<host>/rpc/*/*):
    // it must be reachable across the link, while ops off each host's list and the retired
    // legacy 4-segment keys are refused.
    let net = Net::new(&["laptop"]);
    let hub_c = net.hub.client();
    let leaf_c = net.leaves[0].client();
    let _h = serve(&hub_c, "rmux/hub/rpc/*/*", "hub");
    let _l = serve(&leaf_c, "rmux/laptop/rpc/*/*", "laptop");
    assert_eq!(
        call_until(&leaf_c, "rmux/hub/rpc/status/laptop", "hub", LINK),
        vec!["hub"]
    );
    assert_eq!(
        call_until(&hub_c, "rmux/laptop/rpc/send/hub", "laptop", LINK),
        vec!["laptop"]
    );
    for (c, key) in [
        (&leaf_c, "rmux/hub/rpc/keys/laptop"),
        (&leaf_c, "rmux/hub/rpc/status"),
        (&hub_c, "rmux/laptop/rpc/spawn/hub"),
        (&hub_c, "rmux/laptop/rpc/send"),
    ] {
        let (got, took) = call(c, key, Duration::from_secs(5));
        assert!(got.is_empty(), "{key} answered across the link: {got:?}");
        assert!(
            took < Duration::from_secs(1),
            "refusing {key} took {took:?}"
        );
    }
}

#[test]
fn test_events_cross_a_busy_link_without_loss() {
    // Traffic both ways on one TLS link. zenoh-link-tls 1.10.2 let a read and a write enter
    // the same rustls connection at once, and the link broke and re-opened under it (losing
    // what was in flight, often a burst's last event) until vendor/ carried upstream's fix
    // (PR 2910; vendor/README.md). Drive both directions concurrently across 3 bursts over
    // one live TLS link so read+write overlap directly without rebuilding 5 routers.
    let net = Net::new(&["laptop"]);
    let hub_c = net.hub.client();
    let leaf_c = net.leaves[0].client();
    // Each side subscribes to the other's events only: a subscriber's channel holds 256.
    let hub_sub = hub_c
        .declare_subscriber("rmux/laptop/agent/*/status")
        .wait()
        .unwrap();
    let leaf_sub = leaf_c
        .declare_subscriber("rmux/hub/agent/*/status")
        .wait()
        .unwrap();
    for (sub, publ, host) in [(&hub_sub, &leaf_c, "laptop"), (&leaf_sub, &hub_c, "hub")] {
        let end = std::time::Instant::now() + LINK;
        loop {
            publ.put(format!("rmux/{host}/agent/probe/status"), "probe")
                .wait()
                .unwrap();
            if sub
                .recv_timeout(Duration::from_millis(20))
                .ok()
                .flatten()
                .is_some()
            {
                break;
            }
            assert!(std::time::Instant::now() < end, "no interest from {host}");
        }
    }
    for round in 0..3 {
        let leaf_end = format!("leaf-end-{round}");
        let hub_end = format!("hub-end-{round}");
        std::thread::scope(|s| {
            let leaf_c = &leaf_c;
            let hub_c = &hub_c;
            let leaf_end = &leaf_end;
            let hub_end = &hub_end;
            s.spawn(move || {
                for i in 0..200 {
                    leaf_c
                        .put("rmux/laptop/agent/a/status", format!("leaf-{round}-{i}"))
                        .wait()
                        .unwrap();
                }
                leaf_c
                    .put("rmux/laptop/agent/end/status", leaf_end.as_str())
                    .wait()
                    .unwrap();
            });
            s.spawn(move || {
                for i in 0..200 {
                    hub_c
                        .put("rmux/hub/agent/b/status", format!("hub-{round}-{i}"))
                        .wait()
                        .unwrap();
                }
                hub_c
                    .put("rmux/hub/agent/end/status", hub_end.as_str())
                    .wait()
                    .unwrap();
            });
        });
        for (sub, want) in [(&hub_sub, leaf_end.as_str()), (&leaf_sub, hub_end.as_str())] {
            let end = std::time::Instant::now() + Duration::from_secs(5);
            let mut seen = false;
            while !seen && std::time::Instant::now() < end {
                if let Ok(Some(s)) = sub.recv_timeout(Duration::from_millis(100)) {
                    seen = s.payload().to_bytes().as_ref() == want.as_bytes();
                }
            }
            assert!(seen, "round {round}: {want} never arrived");
        }
    }
}

#[test]
fn test_calls_and_events_cross_again_after_the_hub_restarts() {
    // A hub reboot: the leaf keeps retrying, relinks, and its routing comes back whole
    // (upstream 2864 reports routing that stays broken after a reconnect in 1.10.1).
    let hub = ZHost::new("hub");
    let leaf = ZHost::new("laptop");
    let mut first_hub = Some(hub.router(&[leaf.bundle("")], Some("127.0.0.1:0")));
    let listen = tls_addr(first_hub.as_ref().unwrap());
    let leaf_router = leaf.router(&[hub.bundle(&format!("tls://{listen}"))], None);
    let leaf_c = leaf.client();
    let _l = serve(&leaf_c, "rmux/laptop/rpc/status/*", "laptop");
    let leaf_events = leaf_c
        .declare_subscriber("rmux/hub/agent/*/status")
        .wait()
        .unwrap();

    for round in 0..3 {
        let hub_router = first_hub
            .take()
            .unwrap_or_else(|| hub.router(&[leaf.bundle("")], Some(&listen)));
        assert!(
            wait_linked(&leaf_router, 1, LINK),
            "round {round}: the leaf never relinked"
        );
        let hub_c = hub.client();
        let _h = serve(&hub_c, "rmux/hub/rpc/status/*", "hub");
        assert_eq!(
            call_until(&leaf_c, "rmux/hub/rpc/status/laptop", "hub", LINK),
            vec!["hub"],
            "round {round}: leaf -> hub"
        );
        assert_eq!(
            call_until(&hub_c, "rmux/laptop/rpc/status/hub", "laptop", LINK),
            vec!["laptop"],
            "round {round}: hub -> leaf"
        );
        let end = std::time::Instant::now() + LINK;
        let mut seen = false;
        while !seen && std::time::Instant::now() < end {
            hub_c.put("rmux/hub/agent/x/status", "ok").wait().unwrap();
            seen = leaf_events
                .recv_timeout(Duration::from_millis(100))
                .ok()
                .flatten()
                .is_some();
        }
        assert!(
            seen,
            "round {round}: the hub's events never reached the leaf"
        );
        drop(hub_c);
        hub_router.close().wait().unwrap();
        let end = std::time::Instant::now() + LINK;
        while linked(&leaf_router) > 0 && std::time::Instant::now() < end {
            std::thread::sleep(Duration::from_millis(25));
        }
        assert_eq!(
            linked(&leaf_router),
            0,
            "round {round}: the leaf never saw the hub go"
        );
    }
}

/// Serves `key`, answering every query with the key it came on: what the serving host takes
/// its caller from.
fn serve_echo_key(s: &Session, key: &str) -> zenoh::query::Queryable<()> {
    s.declare_queryable(key.to_string())
        .callback(|q| {
            let k = q.key_expr().clone();
            let _ = q.reply(k.clone(), k.as_str().to_string()).wait();
        })
        .wait()
        .unwrap()
}

/// Asserts no host answers `key` from `s`, and that it took under a second: refused, not lost.
fn assert_refused(s: &Session, key: &str, who: &str) {
    let (got, took) = call(s, key, Duration::from_secs(5));
    assert!(got.is_empty(), "{who} called {key} and got {got:?}");
    assert!(
        took < Duration::from_secs(1),
        "refusing {who}'s {key} took {took:?}"
    );
}

/// Every call names its caller's host as its key's last chunk, and the access lists bind
/// that name to the link it came on: a compromised leaf can call only as itself, a local
/// client only as its own host, and the hub routes a leaf's call to another leaf with the
/// caller kept.
#[test]
fn test_calls_name_their_verified_caller() {
    let net = Net::with(&["laptop", "phone"], Some("laptop"));
    let hub_c = net.hub.client();
    let mallory = net.leaves[0].client();
    let phone_c = net.leaves[1].client();
    // Serve both the verified-caller queryables (`/*`) and local retired legacy keys,
    // so every refusal below (including the retired 4-segment legacy keys) is enforced
    // by the access list even when a local queryable exists.
    let _hub_status = serve_echo_key(&hub_c, "rmux/hub/rpc/status/*");
    let _hub_status_legacy = serve_echo_key(&hub_c, "rmux/hub/rpc/status");
    let _hub_keys = serve_echo_key(&hub_c, "rmux/hub/rpc/keys/*");
    let _hub_keys_legacy = serve_echo_key(&hub_c, "rmux/hub/rpc/keys");
    let _phone_status = serve_echo_key(&phone_c, "rmux/phone/rpc/status/*");
    let _phone_status_legacy = serve_echo_key(&phone_c, "rmux/phone/rpc/status");

    // As itself, mallory reaches the hub and, through it, phone: each sees laptop as the
    // caller. phone calls the hub as itself, and the hub calls phone as itself.
    for (s, key) in [
        (&mallory, "rmux/hub/rpc/status/laptop"),
        (&mallory, "rmux/phone/rpc/status/laptop"),
        (&phone_c, "rmux/hub/rpc/status/phone"),
        (&hub_c, "rmux/phone/rpc/status/hub"),
    ] {
        assert_eq!(
            call_until(s, key, key, LINK),
            vec![key.to_string()],
            "{key}"
        );
    }

    // Naming another caller, a wildcard, or the retired legacy 4-segment key is refused:
    // mallory's by the hub's list (its own router has none), and each local client's by
    // its own host's.
    for key in [
        "rmux/hub/rpc/status",
        "rmux/phone/rpc/status",
        "rmux/hub/rpc/keys",
        "rmux/hub/rpc/status/phone",
        "rmux/hub/rpc/status/hub",
        "rmux/hub/rpc/status/*",
        "rmux/phone/rpc/status/phone",
        "rmux/phone/rpc/status/hub",
        "rmux/phone/rpc/status/*",
        "rmux/phone/rpc/**",
        // Its own name with more after it, in another case, or as a pattern.
        "rmux/hub/rpc/status/laptop/x",
        "rmux/hub/rpc/status/Laptop",
        "rmux/hub/rpc/status/LAPTOP",
        "rmux/hub/rpc/status/lap$*",
        "rmux/hub/rpc/status/**/laptop",
        "rmux/hub/rpc/**/laptop",
        "rmux/*/rpc/*/laptop",
        "rmux/*/rpc/status/laptop",
        "rmux/**/laptop",
        "rmux/phone/rpc/*/laptop",
        "rmux/phone/rpc/status/laptop/x",
        "rmux/phone/rpc/status/Laptop",
        // An op off the hub's list, even as itself.
        "rmux/hub/rpc/keys/laptop",
    ] {
        assert_refused(&mallory, key, "mallory");
    }
    for key in [
        "rmux/hub/rpc/status",
        "rmux/hub/rpc/status/laptop",
        "rmux/hub/rpc/status/*",
    ] {
        assert_refused(&phone_c, key, "phone's local client");
    }
    for key in [
        "rmux/phone/rpc/status",
        "rmux/phone/rpc/status/laptop",
        "rmux/phone/rpc/status/*",
    ] {
        assert_refused(&hub_c, key, "the hub's local client");
    }

    // A second local client (not the session serving, whose calls to its own queryables
    // never reach the router) calls its own host only as that host, never on the legacy key.
    let hub_c2 = net.hub.client();
    let phone_c2 = net.leaves[1].client();
    for key in [
        "rmux/hub/rpc/status",
        "rmux/hub/rpc/keys",
        "rmux/hub/rpc/keys/phone",
        "rmux/hub/rpc/keys/laptop",
        "rmux/hub/rpc/keys/*",
        "rmux/hub/rpc/keys/Hub",
    ] {
        assert_refused(&hub_c2, key, "the hub's second local client");
    }
    let key = "rmux/hub/rpc/keys/hub";
    assert_eq!(call_until(&hub_c2, key, key, LINK), vec![key.to_string()]);
    for key in [
        "rmux/phone/rpc/status",
        "rmux/phone/rpc/status/hub",
        "rmux/phone/rpc/status/laptop",
        "rmux/phone/rpc/status/*",
    ] {
        assert_refused(&phone_c2, key, "phone's second local client");
    }
    let key = "rmux/phone/rpc/status/phone";
    assert_eq!(call_until(&phone_c2, key, key, LINK), vec![key.to_string()]);
}

/// Retired `screen`/`input` RPC calls and `rmux/*/view/*` liveliness tokens no
/// longer cross hub <-> leaf links under default ACLs.
#[test]
fn test_retired_screen_input_and_view_keys_blocked_by_acl() {
    let net = Net::with(&["laptop"], None);
    let hub_c = net.hub.client();
    let laptop_c = net.leaves[0].client();

    // Even if a rogue local queryable were declared on hub, laptop's calls to
    // retired `screen`/`input` are dropped by the hub's ingress ACL.
    let _hub_screen = serve_echo_key(&hub_c, "rmux/hub/rpc/screen/*");
    let _hub_input = serve_echo_key(&hub_c, "rmux/hub/rpc/input/*");
    let _hub_status = serve_echo_key(&hub_c, "rmux/hub/rpc/status/*");

    // Control: an active op crosses normally.
    assert_eq!(
        call_until(
            &laptop_c,
            "rmux/hub/rpc/status/laptop",
            "rmux/hub/rpc/status/laptop",
            LINK
        ),
        vec!["rmux/hub/rpc/status/laptop".to_string()]
    );
    assert_refused(&laptop_c, "rmux/hub/rpc/screen/laptop", "retired screen op");
    assert_refused(&laptop_c, "rmux/hub/rpc/input/laptop", "retired input op");

    // Retired `rmux/<host>/view/*` tokens are blocked across links, while
    // `rmux/<host>/alive` crosses normally (positive control confirming
    // liveliness propagation before asserting no view token arrived).
    let hub_alive_sub = hub_c
        .liveliness()
        .declare_subscriber("rmux/laptop/alive")
        .history(true)
        .wait()
        .unwrap();
    let hub_view_sub = hub_c
        .liveliness()
        .declare_subscriber("rmux/*/view/*")
        .history(true)
        .wait()
        .unwrap();

    let _own_view = laptop_c
        .liveliness()
        .declare_token("rmux/laptop/view/v1")
        .wait()
        .unwrap();
    let _own_alive = laptop_c
        .liveliness()
        .declare_token("rmux/laptop/alive")
        .wait()
        .unwrap();

    let deadline = std::time::Instant::now() + LINK;
    loop {
        let rem = deadline.saturating_duration_since(std::time::Instant::now());
        assert!(
            !rem.is_zero(),
            "positive control rmux/laptop/alive never reached hub"
        );
        let s = hub_alive_sub.recv_timeout(rem).unwrap().unwrap();
        if s.key_expr().as_str() == "rmux/laptop/alive"
            && s.kind() == zenoh::sample::SampleKind::Put
        {
            break;
        }
    }

    let leaked_sub = drain_keys(&hub_view_sub);
    assert!(
        leaked_sub.is_empty(),
        "retired view token reached hub subscriber: {leaked_sub:?}"
    );
    let replies = hub_c
        .liveliness()
        .get("rmux/*/view/*")
        .timeout(Duration::from_millis(500))
        .wait()
        .unwrap();
    let mut live = Vec::new();
    while let Ok(r) = replies.recv() {
        if let Ok(s) = r.result() {
            live.push(s.key_expr().as_str().to_string());
        }
    }
    assert!(
        live.is_empty(),
        "retired view token crossed the link: {live:?}"
    );
}

/// Stream open queries (`rmux/<target>/stream/open/<caller>`) enforce verified
/// callers across hub<->leaf and leaf<->hub<->leaf, and honor `OP_STREAM` in
/// each target's `--remote-ops`.
#[test]
fn test_stream_open_acl_verified_caller_and_remote_ops() {
    let net = Net::with(&["laptop", "phone"], Some("laptop"));
    let hub_c = net.hub.client();
    let mallory = net.leaves[0].client();
    let phone_c = net.leaves[1].client();

    let _hub_open = serve_echo_key(&hub_c, "rmux/hub/stream/open/*");
    let _phone_open = serve_echo_key(&phone_c, "rmux/phone/stream/open/*");

    // Legitimate opens: each host calls as itself (including 2-hop leaf->hub->leaf).
    for (s, key) in [
        (&mallory, "rmux/hub/stream/open/laptop"),
        (&mallory, "rmux/phone/stream/open/laptop"),
        (&phone_c, "rmux/hub/stream/open/phone"),
        (&hub_c, "rmux/phone/stream/open/hub"),
    ] {
        assert_eq!(
            call_until(s, key, key, LINK),
            vec![key.to_string()],
            "{key}"
        );
    }

    // Compromised leaf cannot forge another caller, wildcard, wrong case, or extra chunks.
    for key in [
        "rmux/hub/stream/open/phone",
        "rmux/hub/stream/open/hub",
        "rmux/hub/stream/open/*",
        "rmux/phone/stream/open/phone",
        "rmux/phone/stream/open/hub",
        "rmux/phone/stream/open/*",
        "rmux/hub/stream/open/laptop/extra",
        "rmux/hub/stream/open/Laptop",
        "rmux/phone/stream/open/laptop/extra",
        "rmux/phone/stream/open/Laptop",
        "rmux/*/stream/open/laptop",
        "rmux/hub/stream/**",
        // Legacy keyless stream open does not exist and must be refused.
        "rmux/hub/stream/open",
        "rmux/phone/stream/open",
    ] {
        assert_refused(&mallory, key, "mallory");
    }

    // Local clients on honest hosts can only query stream/open as their own host.
    for key in ["rmux/hub/stream/open/laptop", "rmux/hub/stream/open/*"] {
        assert_refused(&phone_c, key, "phone's local client");
    }
    for key in ["rmux/phone/stream/open/laptop", "rmux/phone/stream/open/*"] {
        assert_refused(&hub_c, key, "hub's local client");
    }

    // When `stream` is omitted from a host's `remote_ops`, peers cannot open streams there.
    let no_stream_ops: Vec<String> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .filter(|op| **op != agent_bus::OP_STREAM)
        .map(|op| op.to_string())
        .collect();
    let hub2 = ZHost::new("hub2");
    let leaf_a = ZHost::new("leafa");
    let leaf_b = ZHost::new("leafb");
    let hub2_r = open_json(&hub2.router_json(
        &[leaf_a.bundle(""), leaf_b.bundle("")],
        Some("127.0.0.1:0"),
        Some(&no_stream_ops),
    ));
    let url2 = tls_url(&hub2_r);
    let mut cfg_a = leaf_a.router_json(&[hub2.bundle(&url2)], None, Some(&narrowed_ops()));
    cfg_a["access_control"] = json!({ "enabled": false });
    let leaf_a_r = open_json(&cfg_a);
    let leaf_b_r =
        open_json(&leaf_b.router_json(&[hub2.bundle(&url2)], None, Some(&no_stream_ops)));
    assert!(wait_linked(&leaf_a_r, 1, LINK));
    assert!(wait_linked(&leaf_b_r, 1, LINK));
    assert!(wait_linked(&hub2_r, 2, LINK));

    let hub2_c = hub2.client();
    let leaf_a_c = leaf_a.client();
    let leaf_b_c = leaf_b.client();
    let _h2_open = serve_echo_key(&hub2_c, "rmux/hub2/stream/open/*");
    let _lb_open = serve_echo_key(&leaf_b_c, "rmux/leafb/stream/open/*");
    let _la_open = serve_echo_key(&leaf_a_c, "rmux/leafa/stream/open/*");

    // Control check: leaf_a (which still has stream enabled) IS reachable from hub2 and leaf_b.
    assert_eq!(
        call_until(
            &hub2_c,
            "rmux/leafa/stream/open/hub2",
            "rmux/leafa/stream/open/hub2",
            LINK
        ),
        vec!["rmux/leafa/stream/open/hub2".to_string()]
    );
    assert_eq!(
        call_until(
            &leaf_b_c,
            "rmux/leafa/stream/open/leafb",
            "rmux/leafa/stream/open/leafb",
            LINK
        ),
        vec!["rmux/leafa/stream/open/leafb".to_string()]
    );

    // Neither hub2 nor leaf_b allows incoming stream/open.
    assert_refused(
        &leaf_a_c,
        "rmux/hub2/stream/open/leafa",
        "leaf_a -> hub2(no stream)",
    );
    assert_refused(
        &leaf_b_c,
        "rmux/hub2/stream/open/leafb",
        "leaf_b -> hub2(no stream)",
    );
    assert_refused(
        &hub2_c,
        "rmux/leafb/stream/open/hub2",
        "hub2 -> leaf_b(no stream)",
    );
    assert_refused(
        &leaf_a_c,
        "rmux/leafb/stream/open/leafa",
        "leaf_a -> leaf_b(no stream)",
    );
}

/// Helper: waits for a publisher's matching status on `key` (event-driven, zero sleeps).
fn wait_pub_matched(
    s: &Session,
    key: &str,
    timeout: Duration,
) -> zenoh::pubsub::Publisher<'static> {
    let pub_ = s.declare_publisher(key.to_string()).wait().unwrap();
    let listener = pub_.matching_listener().wait().unwrap();
    if pub_.matching_status().wait().unwrap().matching() {
        return pub_;
    }
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let rem = deadline.saturating_duration_since(std::time::Instant::now());
        assert!(
            !rem.is_zero(),
            "timed out waiting for subscriber match on {key}"
        );
        let status = listener.recv_timeout(rem).unwrap().unwrap();
        if status.matching() {
            return pub_;
        }
    }
}

/// Stream data keys (`rmux/<target>/s/<caller>/<id>/{c2s,s2c}`) and stream
/// liveliness tokens (`rmux/<caller>/stream/<id>`) isolate each peer strictly
/// to its own direction and identity, even when a leaf's own ACL is disabled.
#[test]
fn test_stream_data_and_liveliness_acl_forgeries_denied() {
    use zenoh::sample::SampleKind;

    let net = Net::with(&["laptop", "phone"], Some("laptop"));
    let hub_c = net.hub.client();
    let mallory = net.leaves[0].client();
    let phone_c = net.leaves[1].client();

    // 1. Legitimate bidirectional data on hub<->phone, hub<->laptop, and 2-hop laptop<->phone.
    let sub_hub_from_phone = hub_c
        .declare_subscriber("rmux/hub/s/phone/s1/c2s")
        .wait()
        .unwrap();
    let sub_phone_from_hub = phone_c
        .declare_subscriber("rmux/hub/s/phone/s1/s2c")
        .wait()
        .unwrap();
    let sub_phone_from_laptop = phone_c
        .declare_subscriber("rmux/phone/s/laptop/s2/c2s")
        .wait()
        .unwrap();
    let sub_laptop_from_phone = mallory
        .declare_subscriber("rmux/phone/s/laptop/s2/s2c")
        .wait()
        .unwrap();
    let _sub_hub_from_laptop = hub_c
        .declare_subscriber("rmux/hub/s/laptop/s3/c2s")
        .wait()
        .unwrap();

    // Wait for legitimate subscriber matches before publishing (zero sleeps).
    let pub_phone_c2s = wait_pub_matched(&phone_c, "rmux/hub/s/phone/s1/c2s", LINK);
    let pub_hub_s2c = wait_pub_matched(&hub_c, "rmux/hub/s/phone/s1/s2c", LINK);
    let pub_laptop_c2s_phone = wait_pub_matched(&mallory, "rmux/phone/s/laptop/s2/c2s", LINK);
    let pub_phone_s2c_laptop = wait_pub_matched(&phone_c, "rmux/phone/s/laptop/s2/s2c", LINK);
    let pub_laptop_c2s_hub = wait_pub_matched(&mallory, "rmux/hub/s/laptop/s3/c2s", LINK);

    // 2. Mallory attempts to eavesdrop on hub<->phone (both directions) and on a third
    //    host's stream (hub->phone c2s / s2c).
    let sub_phone_from_hub_c2s = phone_c
        .declare_subscriber("rmux/phone/s/hub/s9/c2s")
        .wait()
        .unwrap();
    let pub_hub_c2s_phone = wait_pub_matched(&hub_c, "rmux/phone/s/hub/s9/c2s", LINK);
    let eavesdrop_phone_c2s = mallory
        .declare_subscriber("rmux/hub/s/phone/s1/c2s")
        .wait()
        .unwrap();
    let eavesdrop_phone_s2c = mallory
        .declare_subscriber("rmux/hub/s/phone/s1/s2c")
        .wait()
        .unwrap();
    let eavesdrop_hub_to_phone = mallory
        .declare_subscriber("rmux/phone/s/hub/s9/c2s")
        .wait()
        .unwrap();

    // Send real traffic on hub<->phone and laptop<->phone, plus a canary on laptop's own allowed s2c.
    pub_phone_c2s.put(b"real-phone-c2s").wait().unwrap();
    pub_hub_s2c.put(b"real-hub-s2c").wait().unwrap();
    pub_hub_c2s_phone.put(b"real-hub-to-phone").wait().unwrap();
    pub_laptop_c2s_phone.put(b"real-laptop-c2s").wait().unwrap();
    pub_phone_s2c_laptop
        .put(b"canary-to-laptop")
        .wait()
        .unwrap();

    // All legitimate receivers get their exact messages.
    assert_eq!(
        sub_hub_from_phone
            .recv_timeout(LINK)
            .unwrap()
            .unwrap()
            .payload()
            .to_bytes()
            .as_ref(),
        b"real-phone-c2s"
    );
    assert_eq!(
        sub_phone_from_hub
            .recv_timeout(LINK)
            .unwrap()
            .unwrap()
            .payload()
            .to_bytes()
            .as_ref(),
        b"real-hub-s2c"
    );
    assert_eq!(
        sub_phone_from_hub_c2s
            .recv_timeout(LINK)
            .unwrap()
            .unwrap()
            .payload()
            .to_bytes()
            .as_ref(),
        b"real-hub-to-phone"
    );
    assert_eq!(
        sub_phone_from_laptop
            .recv_timeout(LINK)
            .unwrap()
            .unwrap()
            .payload()
            .to_bytes()
            .as_ref(),
        b"real-laptop-c2s"
    );
    assert_eq!(
        sub_laptop_from_phone
            .recv_timeout(LINK)
            .unwrap()
            .unwrap()
            .payload()
            .to_bytes()
            .as_ref(),
        b"canary-to-laptop"
    );

    // Mallory's eavesdrop subscribers must have received NOTHING.
    assert!(
        eavesdrop_phone_c2s.try_recv().unwrap().is_none(),
        "mallory eavesdropped phone c2s"
    );
    assert!(
        eavesdrop_phone_s2c.try_recv().unwrap().is_none(),
        "mallory eavesdropped phone s2c"
    );
    assert!(
        eavesdrop_hub_to_phone.try_recv().unwrap().is_none(),
        "mallory eavesdropped hub->phone c2s"
    );

    // 3. Mallory attempts forged puts on hub<->phone and wrong directions, followed by a
    //    legitimate canary put on its own allowed keys (ordering barrier, zero sleeps).
    let sub_hub_all_s = hub_c
        .declare_subscriber("rmux/*/s/**".to_string())
        .wait()
        .unwrap();
    let sub_phone_all_s = phone_c
        .declare_subscriber("rmux/*/s/**".to_string())
        .wait()
        .unwrap();
    let _ = wait_pub_matched(&mallory, "rmux/hub/s/laptop/s3/c2s", LINK);
    let _ = wait_pub_matched(&mallory, "rmux/phone/s/laptop/s2/c2s", LINK);

    for forged in [
        "rmux/hub/s/phone/s1/c2s",     // spoofing caller phone toward hub
        "rmux/hub/s/phone/s1/s2c",     // spoofing hub s2c toward phone
        "rmux/phone/s/hub/s9/c2s",     // spoofing caller hub toward phone
        "rmux/phone/s/hub/s9/s2c",     // spoofing target phone toward hub
        "rmux/hub/s/laptop/s3/s2c",    // wrong direction (s2c when laptop is caller)
        "rmux/phone/s/laptop/s2/s2c",  // wrong direction (s2c when laptop is caller)
        "rmux/laptop/s/phone/s4/c2s",  // wrong direction (c2s when laptop is target)
        "rmux/laptop/s/laptop/s5/c2s", // self-stream blocked at hub ingress
    ] {
        mallory.put(forged, b"FORGED").wait().unwrap();
    }
    pub_laptop_c2s_hub.put(b"canary-hub").wait().unwrap();
    pub_laptop_c2s_phone.put(b"canary-phone").wait().unwrap();

    // Drain hub and phone until their respective canaries arrive; assert ZERO forged frames.
    let wait_canary = |sub: &zenoh::pubsub::Subscriber<
        zenoh::handlers::FifoChannelHandler<zenoh::sample::Sample>,
    >,
                       want_payload: &[u8],
                       who: &str| {
        let deadline = std::time::Instant::now() + LINK;
        loop {
            let rem = deadline.saturating_duration_since(std::time::Instant::now());
            assert!(!rem.is_zero(), "{who} never received canary");
            let s = sub.recv_timeout(rem).unwrap().unwrap();
            let bytes = s.payload().to_bytes();
            assert_ne!(
                bytes.as_ref(),
                b"FORGED",
                "{who} received forged stream put on {}",
                s.key_expr()
            );
            if bytes.as_ref() == want_payload {
                break;
            }
        }
    };
    wait_canary(&sub_hub_all_s, b"canary-hub", "hub");
    wait_canary(&sub_phone_all_s, b"canary-phone", "phone");

    // 4. Stream liveliness tokens (`rmux/<caller>/stream/<id>`) and `serves/stream`:
    //    mallory can declare its own, never hub's or phone's.
    let hub_live = hub_c
        .liveliness()
        .declare_subscriber("rmux/*/stream/*")
        .history(true)
        .wait()
        .unwrap();
    let phone_live = phone_c
        .liveliness()
        .declare_subscriber("rmux/*/stream/*")
        .history(true)
        .wait()
        .unwrap();

    let _forged_hub = mallory
        .liveliness()
        .declare_token("rmux/hub/stream/f1")
        .wait()
        .unwrap();
    let _forged_phone = mallory
        .liveliness()
        .declare_token("rmux/phone/stream/f1")
        .wait()
        .unwrap();
    let own_tok = mallory
        .liveliness()
        .declare_token("rmux/laptop/stream/id1")
        .wait()
        .unwrap();

    let wait_live = |sub: &zenoh::pubsub::Subscriber<
        zenoh::handlers::FifoChannelHandler<zenoh::sample::Sample>,
    >,
                     want_key: &str,
                     want_kind: SampleKind| {
        let deadline = std::time::Instant::now() + LINK;
        loop {
            let rem = deadline.saturating_duration_since(std::time::Instant::now());
            assert!(!rem.is_zero(), "never saw {want_kind:?} for {want_key}");
            let s = sub.recv_timeout(rem).unwrap().unwrap();
            let k = s.key_expr().as_str();
            assert!(
                !k.starts_with("rmux/hub/stream/") && !k.starts_with("rmux/phone/stream/"),
                "forged stream token crossed link: {k} ({:?})",
                s.kind()
            );
            if k == want_key && s.kind() == want_kind {
                break;
            }
        }
    };
    wait_live(&hub_live, "rmux/laptop/stream/id1", SampleKind::Put);
    wait_live(&phone_live, "rmux/laptop/stream/id1", SampleKind::Put);

    own_tok.undeclare().wait().unwrap();
    wait_live(&hub_live, "rmux/laptop/stream/id1", SampleKind::Delete);
    wait_live(&phone_live, "rmux/laptop/stream/id1", SampleKind::Delete);
}

/// A one-way host stays reachable: the hub and the other hosts call it, stream to it both
/// ways, and see its events and its tokens.
#[test]
fn test_one_way_host_is_reached_by_the_others() {
    let net = Net::one_way_web(false);
    let hub_c = net.hub.client();
    let web = net.leaves[0].client();
    let phone_c = net.leaves[1].client();
    let _keys = serve(&web, "rmux/web/rpc/*/*", "web");
    let _open = serve(&web, "rmux/web/stream/open/*", "opened");
    for (caller, name) in [(&hub_c, "hub"), (&phone_c, "phone")] {
        for op in [agent_bus::OP_KEYS, agent_bus::OP_SPAWN, agent_bus::OP_LOGS] {
            let key = format!("rmux/web/rpc/{op}/{name}");
            assert_eq!(call_until(caller, &key, "web", LINK), vec!["web"], "{key}");
        }
        let key = format!("rmux/web/stream/open/{name}");
        assert_eq!(call_until(caller, &key, "opened", LINK), vec!["opened"]);

        // The stream's data, both ways.
        let c2s = format!("rmux/web/s/{name}/id1/c2s");
        let s2c = format!("rmux/web/s/{name}/id1/s2c");
        let at_web = web.declare_subscriber(c2s.clone()).wait().unwrap();
        let at_caller = caller.declare_subscriber(s2c.clone()).wait().unwrap();
        put_until_seen(caller, &c2s, &at_web);
        put_until_seen(&web, &s2c, &at_caller);
    }

    for sub_at in [&hub_c, &phone_c] {
        let status = sub_at
            .declare_subscriber("rmux/*/agent/*/status")
            .wait()
            .unwrap();
        put_until_seen(&web, "rmux/web/agent/a1/status", &status);
    }

    // Its caller's end is a token it must see to close a stream whose caller went away.
    let _caller_stream = hub_c
        .liveliness()
        .declare_token("rmux/hub/stream/id1")
        .wait()
        .unwrap();
    wait_token(&web, "rmux/*/stream/*", "rmux/hub/stream/id1");
    let _up = web
        .liveliness()
        .declare_token("rmux/web/alive")
        .wait()
        .unwrap();
    let _streams = web
        .liveliness()
        .declare_token("rmux/web/serves/stream")
        .wait()
        .unwrap();
    wait_token(&phone_c, "rmux/*/alive", "rmux/web/alive");
    wait_token(&phone_c, "rmux/*/serves/stream", "rmux/web/serves/stream");
}

/// A one-way host, taken over, gets nowhere: no call and no stream, to the hub or through it,
/// no other host's events, and no claim to be the store the others turn to. Each refusal has
/// an ordinary host (`phone`) doing the same thing beside it, so none passes on a dead link.
#[test]
fn test_one_way_host_reaches_nobody() {
    assert_reaches_nobody(&Net::one_way_web(false));
}

/// The same, by a host that knows what every other one serves and asks for it anyway.
#[test]
fn test_one_way_host_that_knows_the_fleet_reaches_nobody() {
    assert_reaches_nobody(&Net::one_way_web(true));
}

fn assert_reaches_nobody(net: &Net) {
    let hub_c = net.hub.client();
    let web = net.leaves[0].client();
    let phone_c = net.leaves[1].client();
    let (_h, hub_calls) = serve_counting(&hub_c, "rmux/hub/rpc/*/*", "hub");
    let (_hs, hub_opens) = serve_counting(&hub_c, "rmux/hub/stream/open/*", "hub-open");
    let (_hf, hub_focus) = serve_counting(&hub_c, "rmux/hub/focus/*", "hub-focus");
    let (_p, phone_calls) = serve_counting(&phone_c, "rmux/phone/rpc/*/*", "phone");
    let (_ps, phone_opens) = serve_counting(&phone_c, "rmux/phone/stream/open/*", "phone-open");

    // The link is up and web answers; phone calls the hub, and the hub phone.
    let _w = serve(&web, "rmux/web/rpc/*/*", "web");
    assert_eq!(
        call_until(&hub_c, "rmux/web/rpc/status/hub", "web", LINK),
        vec!["web"]
    );
    for key in ["rmux/hub/rpc/keys/phone", "rmux/hub/stream/open/phone"] {
        assert!(!call_until_any(&phone_c, key).is_empty(), "{key}");
    }
    for key in ["rmux/phone/rpc/keys/hub", "rmux/phone/stream/open/hub"] {
        assert!(!call_until_any(&hub_c, key).is_empty(), "{key}");
    }
    let counters = [
        &hub_calls,
        &hub_opens,
        &hub_focus,
        &phone_calls,
        &phone_opens,
    ];
    for n in counters {
        n.store(0, Ordering::SeqCst);
    }

    // As itself, and as others.
    for target in ["hub", "phone"] {
        for caller in ["web", "phone", "hub"] {
            for op in agent_bus::ALL_OPS {
                assert_unanswered(&web, &format!("rmux/{target}/rpc/{op}/{caller}"));
            }
            assert_unanswered(&web, &format!("rmux/{target}/stream/open/{caller}"));
        }
        assert_unanswered(&web, &format!("rmux/{target}/focus/wall"));
        assert_unanswered(&web, &format!("rmux/{target}/rpc/**"));
    }
    assert_unanswered(&web, "rmux/**");
    for (n, what) in counters.iter().zip([
        "hub rpc",
        "hub open",
        "hub focus",
        "phone rpc",
        "phone open",
    ]) {
        assert_eq!(n.load(Ordering::SeqCst), 0, "{what} got a call from web");
    }

    // Others' events, and data for a stream it says it opened.
    let web_all = web.declare_subscriber("rmux/**").wait().unwrap();
    let web_msgs = web.declare_subscriber("rmux/*/message").wait().unwrap();
    let web_status = web
        .declare_subscriber("rmux/hub/agent/*/status")
        .wait()
        .unwrap();
    let web_s2c = web
        .declare_subscriber("rmux/hub/s/web/id9/s2c")
        .wait()
        .unwrap();
    // By its exact key, as a stream's target subscribes: the hub tells web of no wider one.
    let hub_c2s = hub_c
        .declare_subscriber("rmux/hub/s/web/id9/c2s")
        .wait()
        .unwrap();
    let phone_all = phone_c.declare_subscriber("rmux/*/message").wait().unwrap();
    let hub_sees_web = hub_c.declare_subscriber("rmux/web/changed").wait().unwrap();
    put_until_seen(&hub_c, "rmux/hub/message", &phone_all);
    for _ in 0..10 {
        for key in [
            "rmux/hub/message",
            "rmux/hub/session",
            "rmux/hub/changed",
            "rmux/hub/focus",
            "rmux/hub/agent/a1/status",
            "rmux/hub/agent/a1/lifecycle",
            "rmux/hub/s/web/id9/s2c",
        ] {
            hub_c.put(key, "secret").wait().unwrap();
        }
        phone_c.put("rmux/phone/message", "secret").wait().unwrap();
        web.put("rmux/hub/s/web/id9/c2s", "typed").wait().unwrap();
    }
    // Everything above has crossed once the hub has seen web's own event after it, and phone
    // the hub's.
    put_until_seen(&web, "rmux/web/changed", &hub_sees_web);
    drain_keys(&phone_all);
    put_until_seen(&hub_c, "rmux/hub/message", &phone_all);
    for (sub, what) in [
        (&web_msgs, "messages"),
        (&web_status, "status"),
        (&web_s2c, "stream data"),
    ] {
        assert_eq!(
            drain_keys(sub),
            Vec::<String>::new(),
            "web read others' {what}"
        );
    }
    let foreign: Vec<String> = drain_keys(&web_all)
        .into_iter()
        .filter(|k| !k.starts_with("rmux/web/") && k != "rmux/hub/s/web/id9/c2s")
        .collect();
    assert_eq!(foreign, Vec::<String>::new(), "web read others' events");
    assert_eq!(
        drain_keys(&hub_c2s),
        Vec::<String>::new(),
        "web typed into a stream on the hub"
    );

    // It holds itself out as the store, the index and the practice: nobody hears of it.
    let mut held = Vec::new();
    for what in ["tasks", "index", "practice", "stream"] {
        for host in ["web", "hub"] {
            held.push(
                web.liveliness()
                    .declare_token(format!("rmux/{host}/serves/{what}"))
                    .wait()
                    .unwrap(),
            );
        }
    }
    let _phone_serves = phone_c
        .liveliness()
        .declare_token("rmux/phone/serves/index")
        .wait()
        .unwrap();
    for at in [&hub_c, &phone_c] {
        // Held last, so whatever was held before it has had its chance to arrive.
        wait_token(at, "rmux/*/serves/stream", "rmux/web/serves/stream");
        wait_token(at, "rmux/*/serves/index", "rmux/phone/serves/index");
        let seen: Vec<String> = tokens(at, "rmux/*/serves/*")
            .into_iter()
            .filter(|k| k != "rmux/phone/serves/index")
            .collect();
        assert_eq!(seen, ["rmux/web/serves/stream"]);
    }
    // Nor does it learn who does serve them.
    assert_eq!(
        tokens(&web, "rmux/phone/serves/*"),
        Vec::<String>::new(),
        "web sees what others serve"
    );
}

type Sub = zenoh::pubsub::Subscriber<zenoh::handlers::FifoChannelHandler<zenoh::sample::Sample>>;

/// Puts on `key` until `sub` has seen it: both ends' declarations have to cross first.
fn put_until_seen(from: &Session, key: &str, sub: &Sub) {
    let deadline = std::time::Instant::now() + LINK;
    loop {
        from.put(key, "x").wait().unwrap();
        while let Ok(Some(s)) = sub.recv_timeout(Duration::from_millis(100)) {
            if s.key_expr().as_str() == key {
                return;
            }
        }
        assert!(std::time::Instant::now() < deadline, "{key} never arrived");
    }
}

/// Calls `key` until somebody answers.
fn call_until_any(s: &Session, key: &str) -> Vec<String> {
    let deadline = std::time::Instant::now() + LINK;
    loop {
        let (got, _) = call(s, key, Duration::from_secs(2));
        if !got.is_empty() || std::time::Instant::now() > deadline {
            return got;
        }
        std::thread::yield_now();
    }
}

/// `web` calls `key`: nobody but itself may answer, and it learns that at once.
fn assert_unanswered(web: &Session, key: &str) {
    let (got, took) = call(web, key, Duration::from_secs(5));
    assert!(
        got.iter().all(|g| g == "web"),
        "{key} answered web: {got:?}"
    );
    assert!(
        took < Duration::from_secs(2),
        "refusing {key} took {took:?}"
    );
}

/// The tokens under `key` that `s` can see now.
fn tokens(s: &Session, key: &str) -> Vec<String> {
    let replies = s
        .liveliness()
        .get(key)
        .timeout(Duration::from_secs(2))
        .wait()
        .unwrap();
    let mut out: Vec<String> = replies
        .into_iter()
        .filter_map(|r| r.result().ok().map(|s| s.key_expr().as_str().to_string()))
        .collect();
    out.sort();
    out.dedup();
    out
}

fn wait_token(s: &Session, key: &str, want: &str) {
    let deadline = std::time::Instant::now() + LINK;
    while !tokens(s, key).iter().any(|k| k == want) {
        assert!(
            std::time::Instant::now() < deadline,
            "{want} never seen under {key}"
        );
        std::thread::yield_now();
    }
}

/// A certificate in `name`'s name with `key`, signed by `signer`'s key: what a trusted host can
/// make for itself.
fn signed_by(signer: &ZHost, name: &str, key: &rcgen::KeyPair) -> String {
    let named = |host: &str| {
        let mut params = rcgen::CertificateParams::default();
        params.distinguished_name = rcgen::DistinguishedName::new();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, format!("rmux bus {host}"));
        params.extended_key_usages = vec![
            rcgen::ExtendedKeyUsagePurpose::ClientAuth,
            rcgen::ExtendedKeyUsagePurpose::ServerAuth,
        ];
        params
    };
    let signer_key = own_key(signer);
    let issuer = rcgen::Issuer::new(named(&signer.name), &signer_key);
    named(name).signed_by(key, &issuer).unwrap().pem()
}

fn own_key(host: &ZHost) -> rcgen::KeyPair {
    rcgen::KeyPair::from_pem(std::str::from_utf8(&host.id.key_pem).unwrap()).unwrap()
}

/// Each trusted host's certificate is a trust anchor, and to webpki that makes its key an
/// authority. The access list goes by a certificate's name, so a host that could sign itself
/// another's would be that host.
#[test]
fn test_a_trusted_host_cannot_sign_itself_another_name() {
    let hub = ZHost::new("hub");
    let web = ZHost::new("web");
    let phone = ZHost::new("phone");
    let hub_router = hub.router(&[web.bundle(""), phone.bundle("")], Some("127.0.0.1:0"));
    let url = tls_url(&hub_router);
    let fresh = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let webs = own_key(&web);
    let as_web = |cert: &str, key: &rcgen::KeyPair| {
        let mut cfg = web.router_json(&[hub.bundle(&url)], None, None);
        cfg["access_control"] = json!({ "enabled": false });
        let tls = &mut cfg["transport"]["link"]["tls"];
        tls["connect_certificate_base64"] = json!(base64_of(cert.as_bytes()));
        tls["connect_private_key_base64"] = json!(base64_of(key.serialize_pem().as_bytes()));
        cfg
    };
    for (what, cert, key) in [
        (
            "phone's name, a new key",
            signed_by(&web, "phone", &fresh),
            &fresh,
        ),
        (
            "phone's name, its own key",
            signed_by(&web, "phone", &webs),
            &webs,
        ),
        (
            "its own name, a new key",
            signed_by(&web, "web", &fresh),
            &fresh,
        ),
    ] {
        let since = watch_connect_refusals();
        let forged = open_json(&as_web(&cert, key));
        wait_connect_refused(&forged, &tls_addr(&hub_router), since, LINK, what);
        assert_eq!(linked(&hub_router), 0, "{what}");
        forged.close().wait().unwrap();
    }

    // The same certificate made for its own name and key is itself, reissued.
    let own = open_json(&as_web(&signed_by(&web, "web", &webs), &webs));
    assert!(wait_linked(&own, 1, LINK), "web can't link as itself");
}

/// A one-way host isn't told which agents the others ask about: that would say who runs where,
/// and who is waiting for whom.
#[test]
fn test_one_way_host_is_not_told_whom_the_others_follow() {
    let net = Net::one_way_web(false);
    let hub_c = net.hub.client();
    let web = net.leaves[0].client();
    let phone_c = net.leaves[1].client();
    let publisher = |key: &'static str| web.declare_publisher(key).wait().unwrap();
    let told = |p: &zenoh::pubsub::Publisher<'_>| p.matching_status().wait().unwrap().matching();
    let secrets = [
        "rmux/phone/agent/secret/status",
        "rmux/hub/agent/secret/status",
        "rmux/hub/agent/secret/lifecycle",
        "rmux/phone/focus/secret",
    ]
    .map(publisher);
    // Its own agents, it is told of. Each side asks about one of those last, so once web knows
    // of both it knows all it will be told.
    let own = [
        "rmux/web/agent/by-hub/status",
        "rmux/web/agent/by-phone/status",
    ]
    .map(publisher);
    let _subs: Vec<_> = [
        (&hub_c, "rmux/phone/agent/secret/status"),
        (&hub_c, "rmux/hub/agent/secret/status"),
        (&hub_c, "rmux/web/agent/by-hub/status"),
        (&phone_c, "rmux/hub/agent/secret/lifecycle"),
        (&phone_c, "rmux/phone/focus/secret"),
        (&phone_c, "rmux/web/agent/by-phone/status"),
    ]
    .into_iter()
    .map(|(at, key)| at.declare_subscriber(key).wait().unwrap())
    .collect();
    let deadline = std::time::Instant::now() + LINK;
    while !own.iter().all(told) {
        assert!(
            std::time::Instant::now() < deadline,
            "web never heard who follows its own agents"
        );
        std::thread::yield_now();
    }
    for p in &secrets {
        assert!(!told(p), "web was told of {}", p.key_expr());
    }
}
