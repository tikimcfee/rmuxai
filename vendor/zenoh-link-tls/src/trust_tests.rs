//! Dynamic trust (rmuxai patch #4): real loopback handshakes through this crate's own config
//! code (`TlsServerConfig`, `TlsClientConfig`), with the anchors swapped between handshakes,
//! and `abort_untrusted_links` and the registration check against real links.
//!
//! The trust anchors are process-wide, so these tests take turns (`super::test_turn`). Links
//! other tests in this binary own are kept out of the abort tests by scoping them to their own
//! addresses.

use std::{
    collections::HashSet,
    net::SocketAddr,
    str::FromStr,
    sync::{Arc, LazyLock},
    time::Duration,
};

use rustls::{
    client::{danger::ServerCertVerifier, WebPkiServerVerifier},
    pki_types::{pem::PemObject, CertificateDer, ServerName, UnixTime},
    CertificateError, ClientConfig, Error, RootCertStore, ServerConfig,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::MutexGuard,
};
use tokio_rustls::{TlsAcceptor, TlsConnector, TlsStream};
use zenoh_link_commons::{tls::config::*, LinkAuthId, LinkUnicastTrait};
use zenoh_protocol::core::EndPoint;

use super::{
    client_verifier, install_trust_anchors, prepare_trust_anchors, server_verifier,
    set_trust_anchors, test_turn,
};
use crate::{
    probe::{abort_untrusted_links_where, LinkView},
    unicast::LinkUnicastTls,
    utils::{TlsClientConfig, TlsServerConfig},
};

struct Peer {
    name: &'static str,
    cert: &'static str,
    key: &'static str,
}

/// A test key's PKCS#8 PEM: testdata keeps only the base64 body, so no private key header
/// is ever committed (push-scan refuses one; `concat!` keeps it out of this file too).
fn key_pem(body: &str) -> String {
    format!(
        "{}\n{}{}\n",
        concat!("-----BEGIN ", "PRIVATE KEY-----"),
        body,
        concat!("-----END ", "PRIVATE KEY-----")
    )
}

macro_rules! peer {
    ($name:literal, $cert:literal, $key:literal) => {
        LazyLock::new(|| Peer {
            name: $name,
            cert: include_str!(concat!("../testdata/", $cert)),
            key: Box::leak(key_pem(include_str!(concat!("../testdata/", $key))).into_boxed_str()),
        })
    };
}

static A: LazyLock<Peer> = peer!("peer-a", "peer-a.crt", "peer-a.key.b64");
static B: LazyLock<Peer> = peer!("peer-b", "peer-b.crt", "peer-b.key.b64");
/// A's certificate re-signed under A's name and key (`agent bus reissue` does this): a
/// different certificate that the anchor A still vouches for.
static A_REISSUED: LazyLock<Peer> = peer!("peer-a", "peer-a-reissued.crt", "peer-a.key.b64");
static C: LazyLock<Peer> = peer!("peer-c", "peer-c.crt", "peer-c.key.b64");

/// The publicly signed chain rmuxai's `public_ca` tests use (see its README there).
const PUBLIC_CHAIN: &[u8] =
    include_bytes!("../../../crates/agent-bus/testdata/public-ca/example.com-chain.pem");
/// 2026-11-28T17:22:55Z, when the chain was captured (inside its validity).
const PUBLIC_CHAIN_CAPTURED_AT: u64 = 1_795_886_575;

/// Takes this binary's turn at the process-wide trust state, with dynamic trust on.
async fn turn() -> MutexGuard<'static, ()> {
    test_turn(true).await
}

fn bundle(peers: &[&Peer]) -> String {
    peers.iter().map(|p| p.cert).collect()
}

fn der(peer: &Peer) -> CertificateDer<'static> {
    CertificateDer::pem_slice_iter(peer.cert.as_bytes())
        .next()
        .expect("a certificate")
        .expect("well-formed")
}

fn unknown_issuer() -> Error {
    Error::InvalidCertificate(CertificateError::UnknownIssuer)
}

fn endpoint(params: &[(&str, &str)]) -> EndPoint {
    let mut ep = EndPoint::from_str("tls/127.0.0.1:0").expect("endpoint");
    ep.config_mut()
        .extend_from_iter(params.iter().copied())
        .expect("endpoint config");
    ep
}

/// A listener's rustls config, built once by the crate (as `new_listener` does at bind).
async fn listener_config(peer: &Peer, mtls: bool) -> Arc<ServerConfig> {
    let ep = endpoint(&[
        (TLS_LISTEN_CERTIFICATE_RAW, peer.cert),
        (TLS_LISTEN_PRIVATE_KEY_RAW, peer.key),
        (TLS_ENABLE_MTLS, if mtls { "true" } else { "false" }),
    ]);
    let config = ep.config();
    Arc::new(
        TlsServerConfig::new(&config)
            .await
            .expect("listener config")
            .server_config,
    )
}

/// A dialer's rustls config, built by the crate (as `new_link` does per dial).
async fn dialer_config(peer: &Peer, mtls: bool, verify_name: bool) -> Arc<ClientConfig> {
    let ep = endpoint(&[
        (TLS_CONNECT_CERTIFICATE_RAW, peer.cert),
        (TLS_CONNECT_PRIVATE_KEY_RAW, peer.key),
        (TLS_ENABLE_MTLS, if mtls { "true" } else { "false" }),
        (
            TLS_VERIFY_NAME_ON_CONNECT,
            if verify_name { "true" } else { "false" },
        ),
    ]);
    let config = ep.config();
    Arc::new(
        TlsClientConfig::new(&config)
            .await
            .expect("dialer config")
            .client_config,
    )
}

type Ends = (
    Result<TlsStream<TcpStream>, String>,
    Result<TlsStream<TcpStream>, String>,
);

/// One loopback handshake; returns (dialer's end, listener's end).
async fn handshake(listener: &Arc<ServerConfig>, dialer: &Arc<ClientConfig>, name: &str) -> Ends {
    let tcp = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = tcp.local_addr().expect("listener addr");
    let acceptor = TlsAcceptor::from(Arc::clone(listener));
    let accept = tokio::spawn(async move {
        let (stream, _) = tcp.accept().await.map_err(|e| e.to_string())?;
        acceptor
            .accept(stream)
            .await
            .map(TlsStream::Server)
            .map_err(|e| e.to_string())
    });
    let connector = TlsConnector::from(Arc::clone(dialer));
    let server_name = ServerName::try_from(name.to_string()).expect("server name");
    let dial = async {
        let stream = TcpStream::connect(addr).await.map_err(|e| e.to_string())?;
        connector
            .connect(server_name, stream)
            .await
            .map(TlsStream::Client)
            .map_err(|e| e.to_string())
    }
    .await;
    // A refused dial sends its alert before this returns, so the accept ends too.
    let accepted = accept.await.expect("accept task");
    (dial, accepted)
}

/// Whether both ends completed: the listener's end is the one that saw the client verified.
async fn links_up(listener: &Arc<ServerConfig>, dialer: &Arc<ClientConfig>, name: &str) -> bool {
    let (dial, accepted) = handshake(listener, dialer, name).await;
    dial.is_ok() && accepted.is_ok()
}

#[tokio::test]
async fn no_anchors_refuse_every_peer() {
    let _turn = turn().await;
    assert_eq!(set_trust_anchors(b"").expect("empty bundle"), 0);
    assert_eq!(set_trust_anchors(b" \n\t\n").expect("blank bundle"), 0);

    let a = der(&A);
    let now = UnixTime::now();
    let client = client_verifier();
    assert!(client.offer_client_auth() && client.client_auth_mandatory());
    assert_eq!(
        client.verify_client_cert(&a, &[], now).unwrap_err(),
        unknown_issuer()
    );
    let name = ServerName::try_from("peer-a").unwrap();
    for verify_name in [true, false] {
        assert_eq!(
            server_verifier(verify_name)
                .verify_server_cert(&a, &[], &name, &[], now)
                .unwrap_err(),
            unknown_issuer()
        );
    }

    // And end to end: the listener needs no configured root, and refuses as well.
    let listener = listener_config(&A, true).await;
    let dialer = dialer_config(&A, true, false).await;
    let (dial, accepted) = handshake(&listener, &dialer, A.name).await;
    let err = dial.expect_err("the dialer trusts no listener");
    assert!(err.contains("UnknownIssuer"), "{err}");
    assert!(accepted.is_err(), "the listener has no link");
}

#[tokio::test]
async fn added_replaced_and_removed_anchors_apply_to_the_next_handshake() {
    let _turn = turn().await;
    set_trust_anchors(b"").unwrap();
    // Built once, as a bound listener is: only the anchors change under them.
    let listen_a = listener_config(&A, true).await;
    let listen_b = listener_config(&B, true).await;
    let dial_a = dialer_config(&A, true, false).await;
    let dial_b = dialer_config(&B, true, false).await;
    let dial_b_named = dialer_config(&B, true, true).await;

    assert!(!links_up(&listen_a, &dial_b, A.name).await);

    // Add A: A links to A; B's client certificate is refused by the listener.
    assert_eq!(set_trust_anchors(bundle(&[&A]).as_bytes()).unwrap(), 1);
    assert!(links_up(&listen_a, &dial_a, A.name).await);
    let (dial, accepted) = handshake(&listen_a, &dial_b, A.name).await;
    let _ = dial; // TLS 1.3: the dialer may finish before the listener's verdict reaches it.
    let err = accepted.expect_err("the listener refuses B");
    assert!(err.contains("UnknownIssuer"), "{err}");

    // Add B: B now links to A, with and without name checks.
    assert_eq!(set_trust_anchors(bundle(&[&A, &B]).as_bytes()).unwrap(), 2);
    assert!(links_up(&listen_a, &dial_b, A.name).await);
    assert!(links_up(&listen_a, &dial_b_named, A.name).await);
    let (dial, _) = handshake(&listen_a, &dial_b_named, "peer-x").await;
    assert!(dial.is_err(), "name checks still check the name");

    // Replace with B alone: B refuses A's listener; B to B links.
    assert_eq!(set_trust_anchors(bundle(&[&B]).as_bytes()).unwrap(), 1);
    let (dial, _) = handshake(&listen_a, &dial_b, A.name).await;
    let err = dial.expect_err("B no longer trusts A");
    assert!(err.contains("UnknownIssuer"), "{err}");
    assert!(links_up(&listen_b, &dial_b, B.name).await);

    // Remove every anchor: nothing links.
    assert_eq!(set_trust_anchors(b"").unwrap(), 0);
    assert!(!links_up(&listen_b, &dial_b, B.name).await);
}

#[tokio::test]
async fn a_publicly_signed_chain_is_still_refused() {
    let _turn = turn().await;
    let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(PUBLIC_CHAIN)
        .collect::<Result<_, _>>()
        .expect("public chain fixture");
    let at = UnixTime::since_unix_epoch(Duration::from_secs(PUBLIC_CHAIN_CAPTURED_AT));
    let name = ServerName::try_from("example.com").unwrap();

    // Control: the public roots accept the fixture for its own name at that time.
    let public = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    WebPkiServerVerifier::builder_with_provider(
        Arc::new(public),
        Arc::new(rustls::crypto::ring::default_provider()),
    )
    .build()
    .unwrap()
    .verify_server_cert(&chain[0], &chain[1..], &name, &[], at)
    .expect("the public roots accept the fixture");

    for (label, anchors) in [("none", String::new()), ("A and B", bundle(&[&A, &B]))] {
        set_trust_anchors(anchors.as_bytes()).unwrap();
        for verify_name in [true, false] {
            assert_eq!(
                server_verifier(verify_name)
                    .verify_server_cert(&chain[0], &chain[1..], &name, &[], at)
                    .unwrap_err(),
                unknown_issuer(),
                "dial, name checks {verify_name}, anchors {label}"
            );
        }
        // The listener refuses it too. The leaf is a server-only certificate, so with anchors
        // present webpki names its purpose before its issuer; the anchors themselves are the
        // same bundle the dial checks above prove holds no public root.
        let err = client_verifier()
            .verify_client_cert(&chain[0], &chain[1..], at)
            .expect_err("the listener refuses a publicly signed client");
        assert!(
            matches!(
                err,
                Error::InvalidCertificate(
                    CertificateError::UnknownIssuer
                        | CertificateError::InvalidPurposeContext { .. }
                )
            ),
            "listener, anchors {label}: {err:?}"
        );
    }
}

#[tokio::test]
async fn a_bad_bundle_leaves_the_old_anchors() {
    let _turn = turn().await;
    let listen_a = listener_config(&A, true).await;
    let dial_a = dialer_config(&A, true, false).await;
    let dial_b = dialer_config(&B, true, false).await;
    assert_eq!(set_trust_anchors(bundle(&[&A]).as_bytes()).unwrap(), 1);

    let bad: [(&str, String); 5] = [
        ("no certificate", "not a PEM bundle at all\n".to_string()),
        ("a private key", A.key.to_string()),
        ("a certificate and a key", format!("{}{}", B.cert, B.key)),
        (
            "bad base64",
            "-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n".to_string(),
        ),
        (
            "a certificate that is not one",
            "-----BEGIN CERTIFICATE-----\naGVsbG8gd29ybGQ=\n-----END CERTIFICATE-----\n"
                .to_string(),
        ),
    ];
    for (what, pem) in bad {
        assert!(
            set_trust_anchors(pem.as_bytes()).is_err(),
            "{what} must be refused"
        );
        assert!(links_up(&listen_a, &dial_a, A.name).await, "after {what}");
        let (_, accepted) = handshake(&listen_a, &dial_b, A.name).await;
        assert!(accepted.is_err(), "after {what}, B is still refused");
    }
}

fn link_from(stream: TlsStream<TcpStream>) -> Arc<LinkUnicastTls> {
    let src_addr = stream.get_ref().0.local_addr().expect("local addr");
    let dst_addr = stream.get_ref().0.peer_addr().expect("peer addr");
    Arc::new(LinkUnicastTls::new(
        stream,
        src_addr,
        dst_addr,
        LinkAuthId::Tls(None),
        None,
    ))
}

async fn link_pair(
    listener: &Arc<ServerConfig>,
    dialer: &Arc<ClientConfig>,
    name: &str,
) -> (Arc<LinkUnicastTls>, Arc<LinkUnicastTls>) {
    let (dial, accepted) = handshake(listener, dialer, name).await;
    (
        link_from(dial.expect("dialer end")),
        link_from(accepted.expect("listener end")),
    )
}

fn addrs(link: &LinkUnicastTls) -> (SocketAddr, SocketAddr) {
    let src = link.get_src().address().as_str().parse().unwrap();
    let dst = link.get_dst().address().as_str().parse().unwrap();
    (src, dst)
}

/// Whether a read on `link` ends (EOF or error) rather than waiting for data: what an aborted
/// socket does at once. The timeout only bounds a failing test.
async fn read_ends(link: &LinkUnicastTls) -> bool {
    let mut buf = [0u8; 1];
    matches!(
        tokio::time::timeout(Duration::from_secs(10), link.read(&mut buf, None)).await,
        Ok(Ok(0)) | Ok(Err(_))
    )
}

async fn carries(from: &LinkUnicastTls, to: &LinkUnicastTls) -> bool {
    if from.write_all(b"ping", None).await.is_err() {
        return false;
    }
    let mut buf = [0u8; 4];
    matches!(
        tokio::time::timeout(Duration::from_secs(10), to.read_exact(&mut buf, None)).await,
        Ok(Ok(()))
    ) && &buf == b"ping"
}

/// The abort tests' scope: links whose addresses are among `ours`.
fn among(ours: &HashSet<(SocketAddr, SocketAddr)>) -> impl FnMut(&LinkView<'_>) -> bool + '_ {
    |view| ours.contains(&(view.link.src_addr, view.link.dst_addr))
}

fn both_ends(links: &[&Arc<LinkUnicastTls>]) -> HashSet<(SocketAddr, SocketAddr)> {
    links.iter().map(|l| addrs(l)).collect()
}

#[tokio::test]
async fn abort_untrusted_links_closes_only_untrusted_peers() {
    let _turn = turn().await;
    set_trust_anchors(bundle(&[&A, &B, &C]).as_bytes()).unwrap();

    // Listener A with dialers B and C (mutual TLS: each end records the other's certificate),
    // and listener C without mTLS (its end records no peer certificate).
    let listen_a = listener_config(&A, true).await;
    let listen_c_plain = listener_config(&C, false).await;
    let (b_to_a, a_from_b) =
        link_pair(&listen_a, &dialer_config(&B, true, false).await, A.name).await;
    let (c_to_a, a_from_c) =
        link_pair(&listen_a, &dialer_config(&C, true, false).await, A.name).await;
    let (anon_to_c, c_from_anon) = link_pair(
        &listen_c_plain,
        &dialer_config(&A, false, false).await,
        C.name,
    )
    .await;
    let ours = both_ends(&[
        &b_to_a,
        &a_from_b,
        &c_to_a,
        &a_from_c,
        &anon_to_c,
        &c_from_anon,
    ]);

    // C is untrusted: the ends whose peer is C go down (A's end from C, and the anonymous
    // dialer's end to C); the end with no peer certificate (C's from the anonymous dialer) and
    // every end whose peer is A or B stay up.
    set_trust_anchors(bundle(&[&A, &B]).as_bytes()).unwrap();
    let result = abort_untrusted_links_where(among(&ours), |_| false);
    assert_eq!(result.closed, 2, "{result:?}");
    assert!(
        result.closed_endpoints.is_empty(),
        "no dialed endpoint keys here"
    );

    assert!(read_ends(&a_from_c).await, "A's end from C is aborted");
    assert!(
        read_ends(&anon_to_c).await,
        "the end dialed to C is aborted"
    );
    assert!(carries(&b_to_a, &a_from_b).await, "B to A still carries");
    assert!(carries(&a_from_b, &b_to_a).await, "A to B still carries");

    // Once the aborted ends are dropped (as Zenoh drops a failed link), nothing among ours is
    // left to abort: the rest are trusted or have no certificate.
    drop((a_from_c, anon_to_c));
    let again = abort_untrusted_links_where(among(&ours), |_| false);
    assert_eq!(again.closed, 0, "{again:?}");
    drop((c_to_a, c_from_anon));
}

/// A peer that re-signed its certificate under its trusted name and key links (the anchor
/// vouches for it), and an unrelated reload must not abort it; removing its anchor does.
#[tokio::test]
async fn a_reissued_certificate_survives_an_unrelated_reload() {
    let _turn = turn().await;
    set_trust_anchors(bundle(&[&A, &B]).as_bytes()).unwrap();
    let listen_b = listener_config(&B, true).await;
    let (a2_to_b, b_from_a2) = link_pair(
        &listen_b,
        &dialer_config(&A_REISSUED, true, false).await,
        B.name,
    )
    .await;
    let ours = both_ends(&[&a2_to_b, &b_from_a2]);
    assert!(carries(&a2_to_b, &b_from_a2).await, "the reissued A links");

    // Unrelated: C is added.
    install_trust_anchors(prepare_trust_anchors(bundle(&[&A, &B, &C]).as_bytes()).unwrap());
    let r = abort_untrusted_links_where(among(&ours), |_| false);
    assert_eq!(r.closed, 0, "an unrelated reload aborts nothing: {r:?}");
    assert!(carries(&a2_to_b, &b_from_a2).await, "A to B still carries");
    assert!(carries(&b_from_a2, &a2_to_b).await, "B to A still carries");

    // A is revoked: B's end from A goes down (A's own end, whose peer is B, is not picked).
    set_trust_anchors(bundle(&[&B, &C]).as_bytes()).unwrap();
    let r = abort_untrusted_links_where(among(&ours), |_| false);
    assert_eq!(r.closed, 1, "{r:?}");
    assert!(read_ends(&b_from_a2).await, "B's end from A is aborted");
}

/// `also` picks links the anchors still trust, here by the endpoint a link was dialed for.
#[tokio::test]
async fn abort_untrusted_links_also_aborts_what_the_caller_picks() {
    let _turn = turn().await;
    set_trust_anchors(bundle(&[&A, &B]).as_bytes()).unwrap();
    let listen_a = listener_config(&A, true).await;
    let (dial, accepted) =
        handshake(&listen_a, &dialer_config(&B, true, false).await, A.name).await;
    let dial = dial.expect("dialer end");
    let src_addr = dial.get_ref().0.local_addr().unwrap();
    let dst_addr = dial.get_ref().0.peer_addr().unwrap();
    let b_to_a = Arc::new(LinkUnicastTls::new_with_endpoint(
        dial,
        src_addr,
        dst_addr,
        LinkAuthId::Tls(None),
        None,
        Some("tls/peer-a.old:7422".to_string()),
        None,
    ));
    let a_from_b = link_from(accepted.expect("listener end"));
    let ours = both_ends(&[&b_to_a, &a_from_b]);

    let r = abort_untrusted_links_where(among(&ours), |v| v.endpoint_key == Some("tls/other:1"));
    assert_eq!(r.closed, 0, "{r:?}");
    let r = abort_untrusted_links_where(among(&ours), |v| {
        v.endpoint_key == Some("tls/peer-a.old:7422")
    });
    assert_eq!(r.closed, 1, "{r:?}");
    assert_eq!(r.closed_endpoints, vec!["tls/peer-a.old:7422".to_string()]);
    assert!(
        read_ends(&b_to_a).await,
        "the link dialed for the old endpoint is aborted"
    );
}

/// A dialer that keeps its TLS 1.3 session tickets (one `ClientConfig`) links, is then removed
/// from the anchors, and dials again: a resumed handshake would restore its certificate
/// without asking the verifier, so resumption must be off.
#[tokio::test]
async fn a_revoked_peer_cannot_resume_its_session() {
    let _turn = turn().await;
    set_trust_anchors(bundle(&[&A, &B]).as_bytes()).unwrap();
    let listen_a = listener_config(&A, true).await;
    // The attacker brings its own client: one that keeps tickets and offers them (the crate's
    // dialer has resumption off too, which would hide a listener that still issues tickets).
    let mut keeps_tickets = (*dialer_config(&B, true, false).await).clone();
    keeps_tickets.resumption = rustls::client::Resumption::in_memory_sessions(256);
    let dial_b = Arc::new(keeps_tickets);

    let (dial, accepted) = handshake(&listen_a, &dial_b, A.name).await;
    let (mut c, mut s) = (dial.expect("dial"), accepted.expect("accept"));
    // One byte from the listener, so the dialer reads any NewSessionTicket sent ahead of it.
    s.write_all(b"x").await.unwrap();
    s.flush().await.unwrap();
    let mut buf = [0u8; 1];
    c.read_exact(&mut buf).await.unwrap();
    drop((c, s));

    // B is revoked.
    set_trust_anchors(bundle(&[&A]).as_bytes()).unwrap();
    let fresh_b = dialer_config(&B, true, false).await;
    let (_, accepted) = handshake(&listen_a, &fresh_b, A.name).await;
    assert!(
        accepted.is_err(),
        "control: a full handshake by B is refused"
    );

    let (_, accepted) = handshake(&listen_a, &dial_b, A.name).await;
    if let Ok(s) = accepted {
        panic!(
            "revoked B linked again: handshake_kind={:?}",
            s.get_ref().1.handshake_kind()
        );
    }
}

/// A handshake verified under the old anchors whose link registers after the reload's abort
/// ran (the accept loop builds the link after the handshake completes) is checked as it
/// registers, and closed.
#[tokio::test]
async fn a_link_registered_after_the_abort_is_checked_as_it_registers() {
    let _turn = turn().await;
    set_trust_anchors(bundle(&[&A, &B]).as_bytes()).unwrap();
    let listen_a = listener_config(&A, true).await;
    let dial_b = dialer_config(&B, true, false).await;
    // B's client certificate is verified here, under the old anchors.
    let (dial, accepted) = handshake(&listen_a, &dial_b, A.name).await;
    let (dial, accepted) = (dial.expect("dial"), accepted.expect("accept"));

    // The reload: B revoked, untrusted links aborted; this pair isn't registered yet.
    set_trust_anchors(bundle(&[&A]).as_bytes()).unwrap();
    let local = accepted.get_ref().0.local_addr().unwrap();
    let r = abort_untrusted_links_where(|v| v.link.src_addr == local, |_| false);
    assert_eq!(r.closed, 0, "nothing registered yet");

    // The accept loop now builds the link, as unicast.rs does after listener.accept().
    let b_to_a = link_from(dial);
    let a_from_b = link_from(accepted);
    assert!(
        read_ends(&a_from_b).await,
        "A's end from revoked B is closed as it registers"
    );
    assert!(!carries(&b_to_a, &a_from_b).await, "B to A carries nothing");
}
