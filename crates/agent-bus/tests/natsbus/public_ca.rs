//! Only certificates we bless are ever trusted (vendor/README.md): a hub presenting a
//! publicly signed certificate is refused, by the exact trust store a bus link builds, and
//! live, by a leaf dialing it.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, mpsc};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::ServerCertVerifier;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use rustls::{AlertDescription, CertificateError, RootCertStore};

use crate::zrouter::{ZHost, linked, try_open_json};

const CHAIN: &[u8] = include_bytes!("../../testdata/public-ca/example.com-chain.pem");
/// 2026-11-28T17:22:55Z, when the chain was captured (valid 2026-11-24 to 2027-02-22).
const CAPTURED_AT: u64 = 1_795_886_575;
/// The leaf certificate's notAfter, 2027-02-22T23:53:08Z.
const LEAF_NOT_AFTER: u64 = 1_803_340_388;

fn chain() -> Vec<CertificateDer<'static>> {
    CertificateDer::pem_slice_iter(CHAIN)
        .collect::<Result<Vec<_>, _>>()
        .expect("parsing the public chain fixture")
}

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn verify_at(store: RootCertStore, name: &str, at: u64) -> Result<(), rustls::Error> {
    let verifier = WebPkiServerVerifier::builder_with_provider(Arc::new(store), provider())
        .build()
        .expect("building a verifier");
    let certs = chain();
    let name = ServerName::try_from(name.to_string()).unwrap();
    verifier
        .verify_server_cert(
            &certs[0],
            &certs[1..],
            &name,
            &[],
            UnixTime::since_unix_epoch(Duration::from_secs(at)),
        )
        .map(|_| ())
}

/// The trust store a dialing link builds from blessed certificates (the patched
/// `zenoh_link_tls::client_root_store`), exactly as the link loads them.
fn link_store(blessed_pem: &[u8]) -> RootCertStore {
    let mut configured = RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(blessed_pem) {
        configured.add(cert.unwrap()).unwrap();
    }
    zenoh_link_tls::client_root_store(Some(configured)).expect("a store with blessed roots")
}

#[test]
fn test_public_ca_chain_is_publicly_trusted_control() {
    // The fixture is what it claims: at its capture time, a chain the public roots accept for
    // example.com. Without this, the refusals below would prove nothing.
    let public = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    verify_at(public, "example.com", CAPTURED_AT)
        .expect("the public roots accept the fixture chain for its own name");
}

#[test]
fn test_link_trust_store_refuses_a_publicly_signed_hub_for_the_right_name() {
    let hub = ZHost::new("hub");
    let store = link_store(&hub.id.cert_pem);
    assert_eq!(
        store.len(),
        1,
        "the link trusts the blessed certificate and nothing else"
    );
    let err = verify_at(store, "example.com", CAPTURED_AT)
        .expect_err("a publicly signed certificate must be refused");
    assert_eq!(
        err,
        rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer),
        "refused because its issuer is not blessed"
    );
}

#[test]
fn test_link_with_no_blessed_roots_trusts_nothing() {
    let err = zenoh_link_tls::client_root_store(None).expect_err("no roots configured");
    assert!(err.to_string().contains("trusts no public CAs"), "{err}");
    let err = zenoh_link_tls::client_root_store(Some(RootCertStore::empty()))
        .expect_err("an empty store");
    assert!(err.to_string().contains("trusts no public CAs"), "{err}");
}

/// Presents the public chain with a key of its own (it has no other), so a client that
/// accepted the chain would fail later, on the signature, and one that refused it sends
/// UnknownCA at once.
#[derive(Debug)]
struct PublicChain(Arc<CertifiedKey>);

impl ResolvesServerCert for PublicChain {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.0.clone())
    }
}

/// A fake hub bound once on `127.0.0.1:0`: returns its bound port and a channel
/// delivering each TLS handshake attempt's outcome as the server saw it.
fn fake_public_hub() -> (u16, mpsc::Receiver<String>) {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let key_der = PrivateKeyDer::try_from(key.serialize_der()).unwrap();
    let signer = rustls::crypto::ring::sign::any_supported_type(&key_der).unwrap();
    let certified = Arc::new(CertifiedKey::new(chain(), signer));
    let config = rustls::ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(PublicChain(certified)));
    let config = Arc::new(config);
    let (tx, rx) = mpsc::channel();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for tcp in listener.incoming() {
            let Ok(mut tcp) = tcp else { continue };
            let _ = tcp.set_read_timeout(Some(Duration::from_secs(3)));
            let mut conn = rustls::ServerConnection::new(config.clone()).unwrap();
            let outcome = loop {
                match conn.complete_io(&mut tcp) {
                    Ok(_) if !conn.is_handshaking() => break "handshake completed".to_string(),
                    Ok(_) => continue,
                    Err(e) => break e.to_string(),
                }
            };
            let _ = tx.send(outcome);
            let mut sink = [0u8; 64];
            let _ = tcp.read(&mut sink);
            let _ = tcp.flush();
            drop::<TcpStream>(tcp);
        }
    });
    (port, rx)
}

#[test]
fn test_leaf_refuses_a_hub_presenting_a_publicly_signed_certificate() {
    // The leaf trusts its real hub. At the hub's address, something else answers with a
    // publicly signed chain: the leaf must not link, and must refuse the chain itself.
    let hub = ZHost::new("hub");
    let leaf = ZHost::new("laptop");
    let (port, attempts) = fake_public_hub();
    let cfg = leaf.router_json(
        &[hub.bundle(&format!("tls://127.0.0.1:{port}"))],
        None,
        None,
    );
    let router = try_open_json(&cfg).expect("the leaf's router starts (it keeps retrying)");

    // Wait for the fake hub to observe the leaf's rejected TLS handshake (timeout is only an
    // upper bound for failure, not a sleep).
    let first = attempts
        .recv_timeout(Duration::from_secs(10))
        .expect("the leaf never dialed the fake hub");
    let mut seen = vec![first];
    while let Ok(more) = attempts.try_recv() {
        seen.push(more);
    }
    assert_eq!(
        linked(&router),
        0,
        "the leaf linked to a hub presenting a publicly signed certificate"
    );
    assert!(
        !seen.iter().any(|s| s == "handshake completed"),
        "a handshake completed: {seen:?}"
    );
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let unknown_ca = format!("received fatal alert: {:?}", AlertDescription::UnknownCA);
    if now < LEAF_NOT_AFTER {
        // While the chain is valid, the leaf refuses it for the right reason: not blessed. (A
        // leaf that trusted it would get past the chain and fail on the signature instead.)
        assert!(
            seen.iter().all(|s| s == &unknown_ca),
            "the leaf should refuse the chain as an unknown CA, saw {seen:?}"
        );
    } else {
        eprintln!(
            "note: the public chain fixture expired on 2027-02-22; the leaf still refused it ({seen:?}), \
             but the reason is not checked. Capture a fresh one (testdata/public-ca/README.md)."
        );
    }
}

#[test]
fn test_quic_links_are_not_built() {
    // QUIC carries the upstream public-CA trust this build patches out of TLS; it must not be
    // compiled in (vendor/README.md).
    let host = ZHost::new("hub");
    let mut cfg = host.router_json(&[], Some("127.0.0.1:0"), None);
    cfg["listen"]["endpoints"] = serde_json::json!(["quic/127.0.0.1:0"]);
    let err = try_open_json(&cfg).expect_err("a quic listener must be refused");
    assert!(
        err.to_lowercase().contains("quic"),
        "expected an error about quic, got: {err}"
    );
}
