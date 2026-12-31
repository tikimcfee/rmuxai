//! Bus identities: init, trust, untrust, rename, and `canonical_host`.

use std::os::unix::fs::PermissionsExt;

use agent_bus::{
    OP_STATUS, SameKeysError, canonical_host, load_identity, load_peers, previous_hosts,
    reissue_identity, rename_identity, rename_peer, set_one_way, trust_peer, untrust_peer,
};
use x509_parser::extensions::GeneralName;

use crate::common::{
    BusHost, assert_link_refused, bus_log_len, request, require_busd, serve, wait_interest,
    wait_linked,
};

#[test]
fn test_rename_identity_keeps_the_key() {
    let h = BusHost::new("old");
    let before = h.id.public_bundle("");

    let id = rename_identity(h.dir(), "old", "new").expect("rename_identity");
    let after = id.public_bundle("");
    assert_eq!(id.host, "new");
    assert_eq!(after.cert_sha, before.cert_sha);
    assert_ne!(
        after.cert, before.cert,
        "the certificate names the new host"
    );

    let (_, cert) = x509_parser::parse_x509_certificate(&id.cert_der).expect("parse cert");
    let cn = cert
        .subject()
        .iter_common_name()
        .next()
        .and_then(|c| c.as_str().ok())
        .unwrap_or("");
    assert_eq!(cn, "rmux bus new");
    let san = cert
        .subject_alternative_name()
        .expect("san parse")
        .expect("san present");
    let dns_names: Vec<&str> = san
        .value
        .general_names
        .iter()
        .filter_map(|gn| match gn {
            GeneralName::DNSName(d) => Some(*d),
            _ => None,
        })
        .collect();
    assert_eq!(dns_names, vec!["new"]);

    assert_eq!(previous_hosts(h.dir()), vec!["old"]);
    let err = load_identity(h.dir(), "old").unwrap_err();
    assert!(
        err.to_string().contains("renamed from"),
        "loading under old name: {err}"
    );
    let mode = std::fs::metadata(h.dir().join("tls.key"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600, "tls.key mode {mode:o} after rename");
    let left_tmp: Vec<_> = std::fs::read_dir(h.dir())
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(left_tmp.is_empty(), "left behind {left_tmp:?}");

    rename_identity(h.dir(), "new", "old").expect("rename back");
    assert_eq!(previous_hosts(h.dir()), vec!["new"]);
}

#[test]
fn test_rename_identity_refusals() {
    let h = BusHost::new("box");
    let peer = BusHost::new("peer");
    h.trust(peer.id.public_bundle(""));
    let mut b = peer.id.public_bundle("");
    b.host = "peer2".to_string();
    rename_peer(h.dir(), "peer", b).expect("rename_peer");

    for (name, want) in [
        ("box", "already named"),
        ("a.b", "invalid"),
        ("PEER2", "trusted peer peer2"),
        ("Peer", "trusted peer peer2 is (or was) named Peer"),
    ] {
        let err = rename_identity(h.dir(), "box", name).unwrap_err();
        assert!(
            err.to_string().contains(want),
            "rename to {name:?}: {err}, want {want:?}"
        );
    }
    assert!(rename_identity(h.dir(), "other", "x").is_err());
    load_identity(h.dir(), "box").expect("refused rename should not change identity");
}

#[test]
fn test_untrust_peer() {
    let h = BusHost::new("box");
    h.trust(BusHost::new("Hub").id.public_bundle("tls://hub:7422"));
    h.trust(BusHost::new("leaf").id.public_bundle(""));

    let b = untrust_peer(h.dir(), "hub").expect("untrust_peer");
    assert_eq!(b.host, "Hub");
    assert_eq!(b.url, "tls://hub:7422");

    let peers = load_peers(h.dir()).unwrap();
    assert_eq!(peers.len(), 1);
    assert_eq!(peers[0].host, "leaf");

    let err = untrust_peer(h.dir(), "Hub").unwrap_err();
    assert!(
        err.to_string().contains("trusted: leaf"),
        "untrusting again: {err}"
    );
}

// A bundle's certificate is one PEM CERTIFICATE section and nothing else: a
// second certificate would reach the TLS trust anchors unpinned. `trust`
// refuses it up front, and a hand-written peer file holding one is refused on
// load, so neither a restart nor a live reload takes it in.
#[test]
fn test_trust_refuses_a_cert_with_extra_pem_sections() {
    let h = BusHost::new("box");
    let peer = BusHost::new("peer");
    let rogue = BusHost::new("rogue");
    let mut b = peer.id.public_bundle("");
    b.cert.push_str(&rogue.id.public_bundle("").cert);

    let err = trust_peer(h.dir(), b.clone()).unwrap_err();
    assert!(
        format!("{err:#}").contains("exactly one PEM CERTIFICATE"),
        "{err:#}"
    );
    assert!(load_peers(h.dir()).unwrap().is_empty());

    let peers_dir = h.dir().join("peers");
    std::fs::create_dir_all(&peers_dir).unwrap();
    std::fs::write(peers_dir.join("peer.json"), serde_json::to_vec(&b).unwrap()).unwrap();
    let err = load_peers(h.dir()).unwrap_err();
    assert!(
        format!("{err:#}").contains("exactly one PEM CERTIFICATE"),
        "{err:#}"
    );
}

// No peer may bear this host's name or one it had, in any case, by trust or
// by a rename: its calls would name this host as their caller, and the
// router would refuse to start.
#[test]
fn test_no_peer_takes_this_hosts_names() {
    let h = BusHost::new("box");
    rename_identity(h.dir(), "box", "Crate").expect("rename_identity");
    let peer = BusHost::new("peer");
    trust_peer(h.dir(), peer.id.public_bundle("")).unwrap();
    for name in ["crate", "CRATE", "box", "Box"] {
        let renamed = rename_identity(peer.dir(), &peer_name(&peer), name).unwrap();
        let err = rename_peer(h.dir(), "peer", renamed.public_bundle("")).unwrap_err();
        assert!(err.to_string().contains("own name"), "{name}: {err}");
        let err = trust_peer(h.dir(), renamed.public_bundle("")).unwrap_err();
        assert!(err.to_string().contains("own name"), "{name}: {err}");
    }
    assert_eq!(
        load_peers(h.dir())
            .unwrap()
            .iter()
            .map(|p| p.host.as_str())
            .collect::<Vec<_>>(),
        vec!["peer"]
    );
}

/// The name `h`'s identity has now (renames change it).
fn peer_name(h: &BusHost) -> String {
    agent_bus::identity_host(h.dir()).unwrap()
}

#[test]
fn test_trust_peer_same_keys_and_renames() {
    let h = BusHost::new("box");
    let peer = BusHost::new("peer");
    h.trust(peer.id.public_bundle(""));

    let mut renamed = peer.id.public_bundle("tls://peer2:7422");
    renamed.host = "peer2".to_string();
    let err = trust_peer(h.dir(), renamed.clone()).unwrap_err();
    let same = err
        .downcast_ref::<SameKeysError>()
        .expect("expected SameKeysError");
    assert_eq!(same.peer, "peer");
    assert!(err.to_string().contains("--renames peer"), "{err}");

    let stranger = BusHost::new("peer2").id.public_bundle("");
    let err = rename_peer(h.dir(), "peer", stranger).unwrap_err();
    assert!(err.to_string().contains("isn't peer renamed"), "{err}");

    let err = rename_peer(h.dir(), "nobody", renamed.clone()).unwrap_err();
    assert!(err.to_string().contains("no trusted peer"), "{err}");

    let (got, replaced) = rename_peer(h.dir(), "PEER", renamed.clone()).expect("rename_peer");
    assert_eq!(replaced.host, "peer");
    assert_eq!(got.aka, vec!["peer"]);
    assert!(got.names("Peer"));
    assert!(got.names("peer2"));
    assert!(!got.names("box"));
    assert_eq!(load_peers(h.dir()).unwrap(), vec![got]);

    renamed.url.clear();
    h.trust(renamed.clone());
    let peers = load_peers(h.dir()).unwrap();
    assert_eq!(peers.len(), 1);
    assert_eq!(peers[0].aka, vec!["peer"]);
    assert_eq!(peers[0].url, "");

    let mut third = renamed;
    third.host = "peer3".to_string();
    let (got, _) = rename_peer(h.dir(), "peer2", third.clone()).expect("second rename");
    assert_eq!(got.aka, vec!["peer", "peer2"]);

    let mut fourth = third;
    fourth.host = "Peer3".to_string();
    let (got, replaced) = rename_peer(h.dir(), "peer3", fourth).expect("case-only rename");
    assert_eq!(replaced.host, "peer3");
    assert_eq!(got.host, "Peer3");
    assert_eq!(got.aka, vec!["peer", "peer2"]);
    let peers = load_peers(h.dir()).unwrap();
    assert_eq!(peers.len(), 1);
    assert_eq!(peers[0].host, "Peer3");
}

#[test]
fn test_canonical_host() {
    let h = BusHost::new("HubBox");
    let id = rename_identity(h.dir(), "HubBox", "Studio").unwrap();
    assert_eq!(id.host, "Studio");

    let peer = BusHost::new("OldLaptop");
    h.trust(peer.id.public_bundle(""));
    let mut peer_new = peer.id.public_bundle("");
    peer_new.host = "MacAir".to_string();
    rename_peer(h.dir(), "OldLaptop", peer_new).unwrap();

    assert_eq!(canonical_host(h.dir(), "Studio", ""), "");
    assert_eq!(canonical_host(h.dir(), "Studio", "Studio"), "Studio");
    assert_eq!(canonical_host(h.dir(), "Studio", "studio"), "Studio");
    assert_eq!(canonical_host(h.dir(), "Studio", "hubbox"), "Studio");
    assert_eq!(canonical_host(h.dir(), "Studio", "macair"), "MacAir");
    assert_eq!(canonical_host(h.dir(), "Studio", "oldlaptop"), "MacAir");
    assert_eq!(
        canonical_host(h.dir(), "Studio", "other-leaf"),
        "other-leaf"
    );

    // Live extra-host fallback resolves mixed-case transitive spokes while
    // preserving self_host > trusted peers > extra_hosts precedence.
    let alive = ["Spoke-M2", "spoke-roam", "macair"];
    assert_eq!(
        agent_bus::canonical_host_with_extra(h.dir(), "Studio", "studio", alive),
        "Studio"
    );
    assert_eq!(
        agent_bus::canonical_host_with_extra(h.dir(), "Studio", "macair", alive),
        "MacAir"
    );
    assert_eq!(
        agent_bus::canonical_host_with_extra(h.dir(), "Studio", "spoke-m2", alive),
        "Spoke-M2"
    );
    assert_eq!(
        agent_bus::canonical_host_with_extra(h.dir(), "Studio", "SPOKE-ROAM", alive),
        "spoke-roam"
    );
    assert_eq!(
        agent_bus::canonical_host_with_extra(h.dir(), "Studio", "absent", alive),
        "absent"
    );
}

#[test]
fn test_bus_renamed_leaf_needs_the_hub_to_retrust() {
    if require_busd().is_none() {
        return;
    }
    let hub = BusHost::new("hub");
    let mut leaf = BusHost::new("leaf");
    hub.trust(leaf.id.public_bundle(""));
    let hub_d = hub.start("127.0.0.1:-1", None);
    let hub_addr = hub_d.leaf_addr().to_string();
    leaf.trust(hub.id.public_bundle(&format!("tls://{hub_addr}")));
    let leaf_d = leaf.start("", None);
    wait_linked(&hub_d, 1);

    leaf_d.shutdown();
    wait_linked(&hub_d, 0);
    let id = rename_identity(leaf.dir(), "leaf", "leaf2").expect("rename leaf");
    leaf.name = "leaf2".to_string();
    leaf.id = id;
    // The hub trusts the old certificate itself, and the new one names leaf2.
    let log_offset = bus_log_len(hub.dir());
    let leaf_d2 = leaf.start("", None);
    assert_link_refused(hub.dir(), log_offset, &[&hub_d, &leaf_d2]);
    let leaf_conn = leaf.connect();
    let _srv = serve(&leaf_conn, "leaf2");

    rename_peer(hub.dir(), "leaf", leaf.id.public_bundle("")).expect("hub rename_peer");
    hub_d.shutdown();
    let hub_d2 = hub.start(&hub_addr, None);
    wait_linked(&hub_d2, 1);
    let hub_conn2 = hub.connect();
    let got = request(&hub_conn2, "leaf2", OP_STATUS).expect("hub -> leaf2 after re-trust");
    assert_eq!(got, "ran rmux/leaf2/rpc/status/hub");
    wait_interest(&hub_conn2, &leaf_conn, "leaf2");
}

fn common_name(cert_der: &[u8]) -> String {
    let (_, cert) = x509_parser::parse_x509_certificate(cert_der).expect("parse cert");
    cert.subject()
        .iter_common_name()
        .next()
        .and_then(|c| c.as_str().ok())
        .unwrap_or("")
        .to_string()
}

#[test]
fn test_reissue_identity_keeps_the_name_and_key() {
    let h = BusHost::new("box");
    let before = h.id.public_bundle("");

    let id = reissue_identity(h.dir(), "box").expect("reissue_identity");
    let after = id.public_bundle("");
    assert_eq!(id.host, "box");
    assert_eq!(after.cert_sha, before.cert_sha, "same key, same pin");
    assert_ne!(after.cert, before.cert, "a new certificate");
    assert_eq!(common_name(&id.cert_der), "rmux bus box");
    assert!(previous_hosts(h.dir()).is_empty(), "a reissue is no rename");
    let mode = std::fs::metadata(h.dir().join("tls.key"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600, "tls.key mode {mode:o} after reissue");

    let err = reissue_identity(h.dir(), "other").unwrap_err();
    assert!(err.to_string().contains("is for host"), "wrong host: {err}");
}

/// Signs `h` a certificate as the bus did before the rename (CN `gomux bus <host>`), with its
/// own key: what a live host holds until it reissues.
fn with_old_name_cert(h: &mut BusHost) {
    let key_pem = std::fs::read_to_string(h.dir().join("tls.key")).unwrap();
    let key = rcgen::KeyPair::from_pem(&key_pem).expect("parse tls.key");
    let mut params = rcgen::CertificateParams::new(vec![h.name.clone()]).unwrap();
    let mut dn = rcgen::DistinguishedName::new();
    dn.push(rcgen::DnType::CommonName, format!("gomux bus {}", h.name));
    params.distinguished_name = dn;
    let cert = params.self_signed(&key).expect("sign");
    std::fs::write(h.dir().join("tls.crt"), cert.pem()).unwrap();
    h.id = load_identity(h.dir(), &h.name).expect("load the old-name identity");
    assert_eq!(common_name(&h.id.cert_der), format!("gomux bus {}", h.name));
}

// A trusted certificate is an anchor (its name and key), so a certificate signed again under
// the same name and key would still be accepted; one from before the rename names the host
// differently, so the hub refuses the reissued leaf until it trusts the new bundle.
#[test]
fn test_bus_reissued_leaf_needs_the_hub_to_retrust() {
    if require_busd().is_none() {
        return;
    }
    let hub = BusHost::new("hub");
    let mut leaf = BusHost::new("leaf");
    with_old_name_cert(&mut leaf);
    hub.trust(leaf.id.public_bundle(""));
    let hub_d = hub.start("127.0.0.1:-1", None);
    let hub_addr = hub_d.leaf_addr().to_string();
    leaf.trust(hub.id.public_bundle(&format!("tls://{hub_addr}")));
    let leaf_d = leaf.start("", None);
    wait_linked(&hub_d, 1);

    leaf_d.shutdown();
    wait_linked(&hub_d, 0);
    leaf.id = reissue_identity(leaf.dir(), "leaf").expect("reissue leaf");
    assert_eq!(common_name(&leaf.id.cert_der), "rmux bus leaf");
    // The hub trusts the old certificate itself, so the reissued leaf can't link yet.
    let log_offset = bus_log_len(hub.dir());
    let leaf_d2 = leaf.start("", None);
    assert_link_refused(hub.dir(), log_offset, &[&hub_d, &leaf_d2]);
    let leaf_conn = leaf.connect();
    let _srv = serve(&leaf_conn, "leaf");

    // Trusting the new bundle replaces the old one (same name, same pin).
    trust_peer(hub.dir(), leaf.id.public_bundle("")).expect("hub trusts the new bundle");
    let trusted = load_peers(hub.dir()).unwrap();
    assert_eq!(trusted.len(), 1, "replaced, not added: {trusted:?}");
    hub_d.shutdown();
    let hub_d2 = hub.start(&hub_addr, None);
    wait_linked(&hub_d2, 1);
    let hub_conn2 = hub.connect();
    let got = request(&hub_conn2, "leaf", OP_STATUS).expect("hub -> leaf after re-trust");
    assert_eq!(got, "ran rmux/leaf/rpc/status/hub");
    wait_interest(&hub_conn2, &leaf_conn, "leaf");
}

#[test]
fn test_bus_untrust_cuts_the_link() {
    if require_busd().is_none() {
        return;
    }
    for side in ["hub", "leaf"] {
        let hub = BusHost::new("hub");
        let leaf = BusHost::new("leaf");
        hub.trust(leaf.id.public_bundle(""));
        let hub_d = hub.start("127.0.0.1:-1", None);
        let hub_addr = hub_d.leaf_addr().to_string();
        leaf.trust(hub.id.public_bundle(&format!("tls://{hub_addr}")));
        let leaf_d = leaf.start("", None);
        wait_linked(&hub_d, 1);

        if side == "hub" {
            untrust_peer(hub.dir(), "leaf").unwrap();
            hub_d.shutdown();
            let _ = std::fs::remove_file(hub.dir().join("bus.log"));
            let hub_d2 = hub.start(&hub_addr, None);
            assert_link_refused(hub.dir(), 0, &[&hub_d2, &leaf_d]);
        } else {
            untrust_peer(leaf.dir(), "hub").unwrap();
            leaf_d.shutdown();
            let _leaf_d2 = leaf.start("", None);
            wait_linked(&hub_d, 0);
            assert_eq!(hub_d.linked_peers(), 0, "links after untrusting on leaf");
        }
    }
}

/// Nothing but `set_one_way(.., false)` and untrusting it makes a one-way host an ordinary
/// peer: not a new key, not a new name.
#[test]
fn test_one_way_survives_a_new_key_and_a_new_name() {
    let (hub, web, web2, renamed) = (
        crate::common::test_tempdir(),
        crate::common::test_tempdir(),
        crate::common::test_tempdir(),
        crate::common::test_tempdir(),
    );
    agent_bus::init_identity(hub.path(), "hub").unwrap();
    let id = agent_bus::init_identity(web.path(), "web").unwrap();
    let one_way = |host: &str| {
        let peers = load_peers(hub.path()).unwrap();
        peers.iter().find(|p| p.host == host).unwrap().one_way
    };
    trust_peer(hub.path(), id.public_bundle("")).unwrap();
    assert!(!one_way("web"));
    assert!(set_one_way(hub.path(), "WEB", true).unwrap().one_way);
    assert!(one_way("web"));

    // A new key under the same name (the machine was reinstalled).
    let new_key = agent_bus::init_identity(web2.path(), "web").unwrap();
    trust_peer(hub.path(), new_key.public_bundle("")).unwrap();
    assert!(one_way("web"));

    // The same key under a new name.
    let mut bundle = new_key.public_bundle("");
    bundle.host = "shop".into();
    rename_peer(hub.path(), "web", bundle).unwrap();
    assert!(one_way("shop"));

    assert!(!set_one_way(hub.path(), "shop", false).unwrap().one_way);
    assert!(!one_way("shop"));
    assert!(set_one_way(hub.path(), "nobody", true).is_err());

    // Untrusted, it is forgotten; the untrusted record still says what it was.
    set_one_way(hub.path(), "shop", true).unwrap();
    assert!(untrust_peer(hub.path(), "shop").unwrap().one_way);
    let other = agent_bus::init_identity(renamed.path(), "shop").unwrap();
    trust_peer(hub.path(), other.public_bundle("")).unwrap();
    assert!(!one_way("shop"));
}
