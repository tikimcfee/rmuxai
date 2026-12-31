//! Live trust reload (`rmux/<host>/local/reload_trust`): peers are added, renamed and
//! revoked on a running hub and leaf without restarting `agent-busd`, and a peer the
//! change doesn't touch keeps its link throughout.

use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::{Duration, Instant};

use agent_bus::dp::{DpDialParams, DpIpcClient, DpIpcResp, dp_socket_path};
use agent_bus::zconfig;
use agent_bus::{
    BUS_LOG_FILE, LOCAL_RELOAD_TRUST, LOCAL_TRUSTED, ReloadTrustResponse, TrustedPeersResponse,
    rename_identity, rename_peer, set_one_way, subject_local, untrust_peer,
};
use zenoh::Wait;

use super::busd::{HostDir, RunningBusd, read_links_file, wait_links_file};

const TIMEOUT: Duration = Duration::from_secs(15);

/// Asks `host`'s running busd (bus dir `dir`) to reload its trusted peers.
fn reload(dir: &Path, host: &str) -> Result<ReloadTrustResponse, String> {
    let client = zenoh::open(zconfig::client_config(dir).expect("client_config"))
        .wait()
        .expect("opening local client");
    let replies = client
        .get(subject_local(host, LOCAL_RELOAD_TRUST))
        .timeout(Duration::from_secs(10))
        .wait()
        .expect("querying reload_trust");
    let reply = replies.recv().expect("one reload_trust reply");
    let out = match reply.result() {
        Ok(sample) => Ok(serde_json::from_slice(&sample.payload().to_bytes())
            .expect("decoding ReloadTrustResponse")),
        Err(err) => Err(err
            .payload()
            .try_to_string()
            .unwrap_or_default()
            .into_owned()),
    };
    client.close().wait().expect("closing local client");
    out
}

/// A local client session on `dir`'s bus, for crossing events between leaves.
fn local_client(dir: &Path) -> zenoh::Session {
    zenoh::open(zconfig::client_config(dir).expect("client_config"))
        .wait()
        .expect("opening local client")
}

/// Waits until an event put on `from`'s bus under `rmux/<from_host>/changed` reaches a
/// subscriber on `to`'s bus (both leaves of one hub). Puts again on each miss: the
/// subscription has to reach the publisher's router across the hub first.
fn wait_event_crosses(from: &Path, from_host: &str, to: &Path) {
    let sub_session = local_client(to);
    let sub = sub_session
        .declare_subscriber("rmux/*/changed")
        .wait()
        .expect("declaring subscriber");
    let pub_session = local_client(from);
    let key = format!("rmux/{from_host}/changed");
    let deadline = Instant::now() + TIMEOUT;
    loop {
        pub_session.put(&key, "ping").wait().expect("put");
        // Another host's event may still be on its way in: only this one's counts.
        let mut got = sub.recv_timeout(Duration::from_millis(200));
        while let Ok(Some(sample)) = &got
            && sample.key_expr().as_str() != key
        {
            got = sub.recv_timeout(Duration::from_millis(200));
        }
        if matches!(got, Ok(Some(_))) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "an event from {from_host} never crossed the hub"
        );
    }
    pub_session.close().wait().unwrap();
    sub_session.close().wait().unwrap();
}

fn log_count(dir: &Path, needle: &str) -> usize {
    std::fs::read_to_string(dir.join(BUS_LOG_FILE))
        .unwrap_or_default()
        .matches(needle)
        .count()
}

/// Waits until `needle` appears in `dir`'s busd log at least `want` times.
fn wait_log_count(dir: &Path, needle: &str, want: usize) {
    let deadline = Instant::now() + TIMEOUT;
    while log_count(dir, needle) < want {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {want} x {needle:?} in {} (got {})",
            dir.display(),
            log_count(dir, needle)
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

const LINK_UP: &str = "wake-timeline: link_up";
const LINK_DOWN: &str = "wake-timeline: link_down";
/// The hub's TLS listener logs each refused handshake as an accept error (upstream's
/// message, which goes on to blame the open-file limit).
const REFUSED: &str = "Hint: increase the system open file limit";

fn link_downs(dir: &Path) -> usize {
    log_count(dir, LINK_DOWN)
}

fn start_hub(hub: &HostDir) -> RunningBusd {
    RunningBusd::start(&[
        "--dir",
        hub.dir().to_str().unwrap(),
        "--host",
        "hub",
        "--listen",
        "127.0.0.1:0",
    ])
}

fn start_leaf(leaf: &HostDir, host: &str) -> RunningBusd {
    RunningBusd::start(&[
        "--dir",
        leaf.dir().to_str().unwrap(),
        "--host",
        host,
        "--backoff-max-ms",
        "100",
    ])
}

#[test]
fn hub_adds_renames_and_revokes_peers_live_without_dropping_others() {
    // The hub starts trusting nobody: enrolling the first peer is live too.
    let hub = HostDir::new("hub");
    let a = HostDir::new("laptopa");
    let b = HostDir::new("laptopb");
    let mut hub_proc = start_hub(&hub);
    let hub_pid = hub_proc.ready.pid;
    let url = format!("tls://{}", hub_proc.ready.leaf_addr);
    a.trust(hub.bundle(&url));
    b.trust(hub.bundle(&url));
    let _a_proc = start_leaf(&a, "laptopa");

    // Enroll A.
    hub.trust(a.bundle(""));
    let r = reload(hub.dir(), "hub").expect("reload adding laptopa");
    assert_eq!(r.trusted, vec!["laptopa".to_string()]);
    assert_eq!(r.tls_closed, 0);
    wait_links_file(hub.dir(), 1, TIMEOUT);
    wait_links_file(a.dir(), 1, TIMEOUT);
    let a_downs = link_downs(a.dir());

    // B dials a hub that doesn't trust it yet, then is enrolled live.
    let mut b_proc = start_leaf(&b, "laptopb");
    hub.trust(b.bundle(""));
    let r = reload(hub.dir(), "hub").expect("reload adding laptopb");
    assert_eq!(r.tls_closed, 0, "adding a peer closes no link");
    wait_links_file(hub.dir(), 2, TIMEOUT);
    wait_links_file(b.dir(), 1, TIMEOUT);
    // The new peer and the old one reach each other through the hub, both ways: the
    // live ACL on A's face now names B.
    wait_event_crosses(a.dir(), "laptopa", b.dir());
    wait_event_crosses(b.dir(), "laptopb", a.dir());

    // Rename B (same key): its link closes and comes back under the new name.
    let b_ups = log_count(b.dir(), LINK_UP);
    rename_peer(hub.dir(), "laptopb", {
        let mut bundle = b.bundle("");
        bundle.host = "laptopb2".into();
        bundle
    })
    .expect("rename_peer");
    let r = reload(hub.dir(), "hub").expect("reload renaming laptopb");
    assert_eq!(r.tls_closed, 1, "the renamed peer's link closes: {r:?}");
    assert!(r.trusted.iter().any(|h| h == "laptopb2"), "{r:?}");
    wait_log_count(b.dir(), LINK_UP, b_ups + 1);
    wait_links_file(hub.dir(), 2, TIMEOUT);

    // Rename B's own identity (same key, new cert CN = laptopb2), update the hub's bundle,
    // and restart B (not hub) to verify live hub ACL routes traffic under the new name both ways.
    drop(b_proc);
    wait_links_file(hub.dir(), 1, TIMEOUT);
    let b2_id = rename_identity(b.dir(), "laptopb", "laptopb2").expect("rename_identity laptopb2");
    hub.trust(b2_id.public_bundle(""));
    let r = reload(hub.dir(), "hub").expect("reload with laptopb2 cert");
    assert!(r.trusted.iter().any(|h| h == "laptopb2"), "{r:?}");
    b_proc = start_leaf(&b, "laptopb2");
    wait_links_file(hub.dir(), 2, TIMEOUT);
    wait_links_file(b.dir(), 1, TIMEOUT);
    wait_event_crosses(b.dir(), "laptopb2", a.dir());
    wait_event_crosses(a.dir(), "laptopa", b.dir());

    // Revoke B: its link closes at once and it can't come back.
    let b_ups = log_count(b.dir(), LINK_UP);
    let refused = log_count(hub.dir(), REFUSED);
    untrust_peer(hub.dir(), "laptopb2").expect("untrust_peer");
    let r = reload(hub.dir(), "hub").expect("reload revoking laptopb2");
    assert_eq!(r.tls_closed, 1, "the revoked peer's link closes: {r:?}");
    assert_eq!(r.trusted, vec!["laptopa".to_string()]);
    wait_links_file(hub.dir(), 1, TIMEOUT);
    wait_links_file(b.dir(), 0, TIMEOUT);
    // B keeps dialing (it still trusts the hub) and every handshake is refused.
    wait_log_count(hub.dir(), REFUSED, refused + 3);
    assert_eq!(
        log_count(b.dir(), LINK_UP),
        b_ups,
        "revoked laptopb linked again"
    );
    assert_eq!(read_links_file(hub.dir()), Some(1));
    drop(b_proc);

    // A was never dropped, and the hub never restarted.
    assert_eq!(link_downs(a.dir()), a_downs, "laptopa's link dropped");
    assert_eq!(read_links_file(a.dir()), Some(1));
    assert_eq!(hub_proc.ready.pid, hub_pid);
    assert!(hub_proc.is_running());
}

#[test]
fn leaf_adds_and_revokes_its_hub_live() {
    let hub = HostDir::new("hub");
    let leaf = HostDir::new("laptop");
    hub.trust(leaf.bundle(""));
    let _hub_proc = start_hub(&hub);
    let url = format!("tls://{}", _hub_proc.ready.leaf_addr);

    // The leaf starts alone, then trusts its hub live.
    let mut leaf_proc = start_leaf(&leaf, "laptop");
    leaf.trust(hub.bundle(&url));
    let r = reload(leaf.dir(), "laptop").expect("reload adding the hub");
    assert_eq!(r.connect, vec![zconfig::hub_endpoint(&url).unwrap()]);
    wait_links_file(leaf.dir(), 1, TIMEOUT);
    wait_links_file(hub.dir(), 1, TIMEOUT);

    // Revoking the hub closes the link and stops dialing it.
    untrust_peer(leaf.dir(), "hub").expect("untrust_peer");
    let r = reload(leaf.dir(), "laptop").expect("reload revoking the hub");
    assert_eq!(r.tls_closed, 1, "{r:?}");
    assert!(r.connect.is_empty(), "{r:?}");
    wait_links_file(leaf.dir(), 0, TIMEOUT);
    wait_links_file(hub.dir(), 0, TIMEOUT);
    assert!(leaf_proc.is_running());
}

#[test]
fn a_bad_peer_bundle_is_refused_and_nothing_changes() {
    let hub = HostDir::new("hub");
    let a = HostDir::new("laptopa");
    hub.trust(a.bundle(""));
    let hub_proc = start_hub(&hub);
    a.trust(hub.bundle(&format!("tls://{}", hub_proc.ready.leaf_addr)));
    let _a_proc = start_leaf(&a, "laptopa");
    wait_links_file(hub.dir(), 1, TIMEOUT);
    let a_downs = link_downs(a.dir());

    // A bundle whose certificate doesn't match its pin can only be planted by hand.
    let mut bad = HostDir::new("laptopc").bundle("");
    bad.cert_sha = "00".repeat(32);
    std::fs::write(
        hub.dir().join("peers").join("laptopc.json"),
        serde_json::to_vec(&bad).unwrap(),
    )
    .unwrap();
    let err = reload(hub.dir(), "hub").expect_err("a bad bundle is refused");
    assert!(err.contains("laptopc"), "{err}");

    // A stays linked and the hub keeps serving.
    std::fs::remove_file(hub.dir().join("peers").join("laptopc.json")).unwrap();
    let r = reload(hub.dir(), "hub").expect("reload after removing the bad bundle");
    assert_eq!(r.trusted, vec!["laptopa".to_string()]);
    assert_eq!(r.tls_closed, 0);
    assert_eq!(link_downs(a.dir()), a_downs);
    assert_eq!(read_links_file(hub.dir()), Some(1));
}

#[test]
fn leaf_moves_to_its_hubs_new_url_live() {
    use std::net::{TcpListener, TcpStream};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let hub = HostDir::new("hub");
    let leaf = HostDir::new("laptop");
    hub.trust(leaf.bundle(""));
    let hub_proc = start_hub(&hub);
    let hub_addr = hub_proc.ready.leaf_addr.clone();
    leaf.trust(hub.bundle(&format!("tls://{hub_addr}")));
    let _leaf_proc = start_leaf(&leaf, "laptop");
    wait_links_file(leaf.dir(), 1, TIMEOUT);
    wait_links_file(hub.dir(), 1, TIMEOUT);
    let ups = log_count(leaf.dir(), LINK_UP);

    // The hub's new url: a forwarder to the same hub that counts connections.
    let fwd = TcpListener::bind("127.0.0.1:0").unwrap();
    let fwd_addr = fwd.local_addr().unwrap();
    let dials = Arc::new(AtomicUsize::new(0));
    {
        let dials = Arc::clone(&dials);
        std::thread::spawn(move || {
            for conn in fwd.incoming() {
                let Ok(conn) = conn else { break };
                dials.fetch_add(1, Ordering::SeqCst);
                let Ok(up) = TcpStream::connect(&hub_addr) else {
                    continue;
                };
                let (mut c1, mut u1) = (conn.try_clone().unwrap(), up.try_clone().unwrap());
                let (mut c2, mut u2) = (conn, up);
                std::thread::spawn(move || {
                    let _ = std::io::copy(&mut c1, &mut u1);
                    let _ = u1.shutdown(std::net::Shutdown::Both);
                });
                std::thread::spawn(move || {
                    let _ = std::io::copy(&mut u2, &mut c2);
                    let _ = c2.shutdown(std::net::Shutdown::Both);
                });
            }
        });
    }

    // The link over the old url closes, and the leaf links again over the new one.
    leaf.trust(hub.bundle(&format!("tls://{fwd_addr}")));
    let r = reload(leaf.dir(), "laptop").expect("reload with the new url");
    assert_eq!(r.connect, vec![format!("tls/{fwd_addr}")]);
    assert_eq!(r.tls_closed, 1, "the link over the old url closes: {r:?}");
    // `link_up` names the link's address: the new one runs over the forwarder.
    wait_log_count(leaf.dir(), &format!("dst={fwd_addr}"), 1);
    assert!(log_count(leaf.dir(), LINK_UP) > ups);
    assert!(dials.load(Ordering::SeqCst) >= 1);
    wait_links_file(leaf.dir(), 1, TIMEOUT);
    wait_links_file(hub.dir(), 1, TIMEOUT);
}

#[test]
fn a_peer_that_reissued_its_certificate_keeps_its_link_on_unrelated_reloads() {
    let hub = HostDir::new("hub");
    let a = HostDir::new("laptopa");
    let b = HostDir::new("laptopb");
    hub.trust(a.bundle(""));
    let hub_proc = start_hub(&hub);
    a.trust(hub.bundle(&format!("tls://{}", hub_proc.ready.leaf_addr)));
    // Same name and key, a new certificate: it links under the hub's old bundle.
    agent_bus::reissue_identity(a.dir(), "laptopa").expect("reissue");
    let _a_proc = start_leaf(&a, "laptopa");
    wait_links_file(hub.dir(), 1, TIMEOUT);
    let downs = link_downs(a.dir());

    hub.trust(b.bundle(""));
    let r = reload(hub.dir(), "hub").expect("reload adding laptopb");
    assert_eq!(r.tls_closed, 0, "an unrelated reload closes no link: {r:?}");
    assert_eq!(link_downs(a.dir()), downs);
    assert_eq!(read_links_file(hub.dir()), Some(1));
}

#[test]
fn hub_reload_trust_closes_live_dp_connection_and_reports_dp_closed() {
    let hub = HostDir::new("hub");
    let leaf = HostDir::new("laptop");
    hub.trust(leaf.bundle(""));

    let hub_proc = RunningBusd::start(&[
        "--dir",
        hub.dir().to_str().unwrap(),
        "--host",
        "hub",
        "--listen",
        "127.0.0.1:0",
        "--dp-listen",
        "127.0.0.1:0",
    ]);
    assert!(
        !hub_proc.ready.dp_addr.is_empty(),
        "hub must report dp_addr: {:?}",
        hub_proc.ready
    );
    let dp_port = hub_proc
        .ready
        .dp_addr
        .parse::<std::net::SocketAddr>()
        .expect("parse hub dp_addr")
        .port();
    let dp_port_str = dp_port.to_string();

    leaf.trust(hub.bundle(&format!("tls://{}", hub_proc.ready.leaf_addr)));
    let _leaf_proc = RunningBusd::start(&[
        "--dir",
        leaf.dir().to_str().unwrap(),
        "--host",
        "laptop",
        "--dp-port",
        &dp_port_str,
        "--backoff-max-ms",
        "100",
    ]);

    wait_links_file(hub.dir(), 1, TIMEOUT);
    wait_links_file(leaf.dir(), 1, TIMEOUT);

    let hub_dp_sock = dp_socket_path(hub.dir());
    let leaf_dp_sock = dp_socket_path(leaf.dir());

    // Open a real QUIC Data Plane connection from leaf -> hub through agent-busd's dp.sock.
    DpIpcClient::dial_peer(&leaf_dp_sock, "hub", &hub_proc.ready.dp_addr)
        .expect("leaf DP dial_peer to hub");
    let deadline = Instant::now() + TIMEOUT;
    while DpIpcClient::status(&hub_dp_sock)
        .expect("hub dp status")
        .active_connections
        < 1
    {
        assert!(Instant::now() < deadline, "hub never saw active DP conn");
        std::thread::sleep(Duration::from_millis(20));
    }

    // Verify local/trusted reports the live applied peer before revocation.
    let query_trusted = |dir: &Path, host: &str| -> Vec<String> {
        let client = local_client(dir);
        let replies = client
            .get(subject_local(host, LOCAL_TRUSTED))
            .timeout(Duration::from_secs(5))
            .wait()
            .expect("querying trusted");
        let reply = replies.recv().expect("one trusted reply");
        let sample = reply.result().expect("trusted ok");
        let resp: TrustedPeersResponse =
            serde_json::from_slice(&sample.payload().to_bytes()).expect("decode trusted");
        client.close().wait().unwrap();
        resp.trusted
    };
    assert_eq!(query_trusted(hub.dir(), "hub"), vec!["laptop".to_string()]);

    // Revoke leaf live: both TLS link and live DP QUIC connection must close.
    untrust_peer(hub.dir(), "laptop").expect("untrust_peer");
    let r = reload(hub.dir(), "hub").expect("reload revoking laptop with live DP");
    assert_eq!(r.tls_closed, 1, "TLS link must close: {r:?}");
    assert_eq!(r.dp_closed, 1, "live DP connection must close: {r:?}");
    assert!(r.trusted.is_empty(), "{r:?}");
    assert!(query_trusted(hub.dir(), "hub").is_empty());

    let deadline = Instant::now() + TIMEOUT;
    while DpIpcClient::status(&hub_dp_sock)
        .expect("hub dp status")
        .active_connections
        > 0
    {
        assert!(
            Instant::now() < deadline,
            "hub DP active_connections never dropped to 0"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    // Subsequent DP stream open from revoked leaf must be rejected by the hub's
    // mTLS client-cert verifier (leaving hub active_connections == 0).
    let (_viewer, sock) = UnixStream::pair().expect("UnixStream::pair");
    let dial_resp = DpIpcClient::dial(
        &leaf_dp_sock,
        &DpDialParams::new("hub", "termd/agents")
            .with_peer_addr(&hub_proc.ready.dp_addr)
            .with_write_ok_reply(false),
        sock.as_raw_fd(),
    )
    .expect("leaf dp.sock dial IPC");
    assert!(
        matches!(
            dial_resp,
            DpIpcResp::Dial {
                ok: false,
                fallback_zenoh: true,
                ..
            }
        ),
        "revoked leaf DP dial must not succeed: {dial_resp:?}"
    );
    assert_eq!(
        DpIpcClient::status(&hub_dp_sock)
            .expect("hub dp status")
            .active_connections,
        0,
        "revoked leaf must not re-establish DP connection on hub"
    );
}

/// Making a linked host one-way takes effect at once: what it already subscribed to stops,
/// it comes back under the new rules, and the others still hear from it. Undoing it does too.
#[test]
fn a_host_made_one_way_live_stops_hearing_the_others() {
    let hub = HostDir::new("hub");
    let web = HostDir::new("web");
    let phone = HostDir::new("phone");
    hub.trust(web.bundle(""));
    hub.trust(phone.bundle(""));
    let hub_proc = start_hub(&hub);
    let url = format!("tls://{}", hub_proc.ready.leaf_addr);
    web.trust(hub.bundle(&url));
    phone.trust(hub.bundle(&url));
    let _web_proc = start_leaf(&web, "web");
    let _phone_proc = start_leaf(&phone, "phone");
    wait_links_file(hub.dir(), 2, TIMEOUT);
    wait_event_crosses(phone.dir(), "phone", web.dir());
    let phone_downs = link_downs(phone.dir());

    // web listens to everyone, from before the change until the end.
    let at_web = local_client(web.dir());
    let heard = at_web.declare_subscriber("rmux/*/changed").wait().unwrap();
    let from_phone = || {
        let mut n = 0;
        while let Ok(Some(s)) = heard.try_recv() {
            n += usize::from(s.key_expr().as_str() == "rmux/phone/changed");
        }
        n
    };
    let at_phone = local_client(phone.dir());
    let deadline = Instant::now() + TIMEOUT;
    while from_phone() == 0 {
        at_phone.put("rmux/phone/changed", "x").wait().unwrap();
        assert!(Instant::now() < deadline, "web never heard phone");
        std::thread::sleep(Duration::from_millis(20));
    }

    // And holds itself out as where the others get their practice.
    let _claim = at_web
        .liveliness()
        .declare_token("rmux/web/serves/practice")
        .wait()
        .unwrap();
    wait_practice_sources(&at_phone, &["rmux/web/serves/practice"]);

    set_one_way(hub.dir(), "web", true).unwrap();
    let web_ups = log_count(web.dir(), LINK_UP);
    let r = reload(hub.dir(), "hub").expect("reload making web one-way");
    assert_eq!(r.one_way, ["web"], "{r:?}");
    assert_eq!(r.tls_closed, 1, "web's link closes: {r:?}");
    wait_log_count(web.dir(), LINK_UP, web_ups + 1);
    wait_links_file(hub.dir(), 2, TIMEOUT);
    from_phone();
    for _ in 0..20 {
        at_phone.put("rmux/phone/changed", "x").wait().unwrap();
    }
    // phone hears web, whose event crossed after phone's own went out.
    wait_event_crosses(web.dir(), "web", phone.dir());
    assert_eq!(from_phone(), 0, "a one-way host heard phone");
    wait_practice_sources(&at_phone, &[]);

    // A reload that changes nothing about it leaves its link alone.
    let r = reload(hub.dir(), "hub").expect("reload again");
    assert_eq!((r.tls_closed, r.one_way), (0, vec!["web".to_string()]));

    set_one_way(hub.dir(), "web", false).unwrap();
    let r = reload(hub.dir(), "hub").expect("reload making web ordinary");
    assert!(r.one_way.is_empty(), "{r:?}");
    assert_eq!(r.tls_closed, 1, "{r:?}");
    wait_event_crosses(phone.dir(), "phone", web.dir());
    assert_eq!(link_downs(phone.dir()), phone_downs, "phone's link dropped");
}

/// Waits until the hosts `at` sees holding `serves/practice` are `want`.
fn wait_practice_sources(at: &zenoh::Session, want: &[&str]) {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let replies = at
            .liveliness()
            .get("rmux/*/serves/practice")
            .timeout(Duration::from_secs(2))
            .wait()
            .unwrap();
        let got: Vec<String> = replies
            .into_iter()
            .filter_map(|r| r.result().ok().map(|s| s.key_expr().as_str().to_string()))
            .collect();
        if got == want {
            return;
        }
        assert!(Instant::now() < deadline, "practice sources: {got:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// With the trust anchors `agent-busd` swaps live, as in `zpolicy.rs` with configured ones: a
/// trusted host's key signs nobody in, whatever name it puts on the certificate.
#[test]
fn a_certificate_a_trusted_host_signed_is_refused() {
    let hub = HostDir::new("hub");
    let web = HostDir::new("web");
    let phone = HostDir::new("phone");
    hub.trust(web.bundle(""));
    hub.trust(phone.bundle(""));
    let hub_proc = start_hub(&hub);
    web.trust(hub.bundle(&format!("tls://{}", hub_proc.ready.leaf_addr)));

    let id = agent_bus::load_identity(web.dir(), "web").unwrap();
    let webs = rcgen::KeyPair::from_pem(std::str::from_utf8(&id.key_pem).unwrap()).unwrap();
    let named = |host: &str| {
        let mut params = rcgen::CertificateParams::default();
        params.distinguished_name = rcgen::DistinguishedName::new();
        let cn = format!("rmux bus {host}");
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, cn);
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
        params
    };
    let fresh = rcgen::KeyPair::generate().unwrap();
    let issuer = rcgen::Issuer::new(named("web"), &webs);
    let b64 = |s: &str| {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(s)
    };
    for name in ["phone", "web"] {
        let cert = named(name).signed_by(&fresh, &issuer).unwrap().pem();
        let mut cfg = zconfig::router_json(&zconfig::RouterSpec {
            dir: web.dir(),
            id: &id,
            peers: &agent_bus::load_peers(web.dir()).unwrap(),
            listen: None,
            remote_ops: None,
        })
        .unwrap();
        cfg["access_control"] = serde_json::json!({ "enabled": false });
        let tls = &mut cfg["transport"]["link"]["tls"];
        tls["connect_certificate_base64"] = b64(&cert).into();
        tls["connect_private_key_base64"] = b64(&fresh.serialize_pem()).into();
        let refused = log_count(hub.dir(), REFUSED);
        let forged = zenoh::open(zenoh::Config::from_json5(&cfg.to_string()).unwrap())
            .wait()
            .unwrap();
        wait_log_count(hub.dir(), REFUSED, refused + 2);
        assert_eq!(read_links_file(hub.dir()).unwrap_or(0), 0, "in as {name}");
        forged.close().wait().unwrap();
    }

    // The certificate the hub trusts does link.
    let _web_proc = start_leaf(&web, "web");
    wait_links_file(hub.dir(), 1, TIMEOUT);
}
