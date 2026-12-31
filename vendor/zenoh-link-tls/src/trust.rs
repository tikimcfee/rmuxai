//! Process-wide, swappable TLS trust anchors (rmuxai patch #4, `zenoh-link-tls-dynamic-trust.patch`).
//!
//! Upstream builds a listener's client verifier once at bind time and each dial's root store
//! from the endpoint config, so changing which peers are trusted needs a restart. With
//! [`enable_dynamic_trust`] (called only by `agent-busd`, before it opens its Zenoh router),
//! every TLS listener verifies client certificates, and every dial verifies the listener's
//! certificate, against the one bundle last given to [`set_trust_anchors`]; the configured
//! `root_ca_certificate` is then ignored. The next handshake sees a new bundle; links already
//! up are checked again by `abort_untrusted_links`, and a link that registers after the swap
//! is checked as it registers (`probe::LinkGuard::register`). Sessions are never resumed (a
//! resumed handshake skips the certificate check; `utils.rs`).
//!
//! The guarantees of patch #1 hold in both directions: the anchors are exactly the bundle's
//! certificates (never the public WebPKI roots), and an empty bundle refuses every peer
//! (`UnknownIssuer`). Client authentication stays mandatory whenever mTLS is enabled.
//! Without [`enable_dynamic_trust`] the anchors here are not used, and links trust their own
//! config's roots, as upstream does with patch #1 (so in-process multi-router tests keep their
//! own per-config trust).
//!
//! Either way a peer must present one of the trusted certificates itself, or that certificate
//! signed again under its name and key ([`client_pins`], [`server_pins`]; patch #5,
//! `zenoh-link-tls-pinned-peers.patch`). To webpki a trust anchor is an authority, whatever the
//! certificate says of itself: each trusted peer's key could sign a certificate in any other
//! peer's name, and the access list goes by that name.

use std::{
    io::Cursor,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, OnceLock, RwLock,
    },
};

use rustls::{
    client::{
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
        WebPkiServerVerifier,
    },
    crypto::{verify_tls12_signature, verify_tls13_signature, CryptoProvider},
    pki_types::{CertificateDer, ServerName, UnixTime},
    server::{
        danger::{ClientCertVerified, ClientCertVerifier},
        WebPkiClientVerifier,
    },
    CertificateError, DigitallySignedStruct, DistinguishedName, Error, RootCertStore,
    SignatureScheme,
};
use webpki::anchor_from_trusted_cert;
use zenoh_link_commons::tls::WebPkiVerifierAnyServerName;
use zenoh_result::{bail, zerror, ZResult};

static ENABLED: AtomicBool = AtomicBool::new(false);
static ANCHORS: OnceLock<RwLock<Arc<Anchors>>> = OnceLock::new();

/// The verifiers built from one bundle. All `None` when the bundle holds no certificate.
#[derive(Default)]
struct Anchors {
    client: Option<Arc<dyn ClientCertVerifier>>,
    server_named: Option<Arc<dyn ServerCertVerifier>>,
    server_any_name: Option<Arc<dyn ServerCertVerifier>>,
}

fn anchors_cell() -> &'static RwLock<Arc<Anchors>> {
    ANCHORS.get_or_init(|| RwLock::new(Arc::new(Anchors::default())))
}

fn current() -> Arc<Anchors> {
    Arc::clone(&anchors_cell().read().unwrap())
}

fn provider() -> Arc<CryptoProvider> {
    static PROVIDER: OnceLock<Arc<CryptoProvider>> = OnceLock::new();
    Arc::clone(PROVIDER.get_or_init(|| Arc::new(rustls::crypto::ring::default_provider())))
}

/// Makes every TLS listener and dial in this process use the anchors given to
/// [`set_trust_anchors`] (none until then: every peer is refused). Idempotent; there is no way
/// back, so call it once, before the Zenoh router opens.
pub fn enable_dynamic_trust() {
    ENABLED.store(true, Ordering::SeqCst);
}

pub(crate) fn dynamic_trust_enabled() -> bool {
    ENABLED.load(Ordering::SeqCst)
}

/// A validated trust bundle, ready to put in force with [`install_trust_anchors`]. Building one
/// ([`prepare_trust_anchors`]) is where every error is found, so a caller that must change
/// several things at once can check the bundle first and install it later, infallibly.
pub struct TrustAnchors {
    count: usize,
    anchors: Anchors,
}

impl TrustAnchors {
    /// How many certificates the bundle holds.
    pub fn len(&self) -> usize {
        self.count
    }

    /// Whether the bundle holds no certificate (installed, it refuses every peer).
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }
}

/// Validates `pem` as trust anchors for both directions (listeners verify clients against
/// them, dials verify the listener). An empty bundle (nothing but whitespace) is valid and
/// refuses every peer once installed. Anything else that isn't one or more well-formed
/// certificates (bad base64, a key or other PEM section, text with no certificate, a
/// certificate that can't be an anchor) is an error. Changes nothing in force.
pub fn prepare_trust_anchors(pem: &[u8]) -> ZResult<TrustAnchors> {
    let (count, anchors) = build_anchors(pem)?;
    Ok(TrustAnchors { count, anchors })
}

/// Puts `anchors` in force from the next handshake on. Links already up are left to
/// [`crate::abort_untrusted_links`].
pub fn install_trust_anchors(anchors: TrustAnchors) {
    *anchors_cell().write().unwrap() = Arc::new(anchors.anchors);
}

/// [`prepare_trust_anchors`] then [`install_trust_anchors`]: returns how many certificates the
/// bundle holds; on an error the anchors in force stay as they were.
pub fn set_trust_anchors(pem: &[u8]) -> ZResult<usize> {
    let anchors = prepare_trust_anchors(pem)?;
    let count = anchors.len();
    install_trust_anchors(anchors);
    Ok(count)
}

/// Whether a link's recorded peer end-entity certificate still verifies against the anchors
/// in force: an accepted link (`is_outbound` false) as the listener verifies a client, a
/// dialed one as a dial verifies the listener, without the name check (the link table does not
/// keep the name dialed). This is the handshake's own test, so a certificate re-signed under a
/// trusted name and key passes, as it did at the handshake. Only the end-entity certificate is
/// recorded, and no other counts: a peer is one of the bundle's certificates.
pub(crate) fn peer_cert_trusted(der: &[u8], is_outbound: bool) -> bool {
    let cert = CertificateDer::from(der);
    let now = UnixTime::now();
    let anchors = current();
    if is_outbound {
        let Some(v) = &anchors.server_any_name else {
            return false;
        };
        // The name is ignored by the any-name verifier; it only fills the argument.
        let name = ServerName::try_from("peer").expect("a valid DNS name");
        v.verify_server_cert(&cert, &[], &name, &[], now).is_ok()
    } else {
        let Some(v) = &anchors.client else {
            return false;
        };
        v.verify_client_cert(&cert, &[], now).is_ok()
    }
}

fn build_anchors(pem: &[u8]) -> ZResult<(usize, Anchors)> {
    let mut certs: Vec<CertificateDer<'static>> = Vec::new();
    for item in rustls_pemfile::read_all(&mut Cursor::new(pem)) {
        match item.map_err(|e| zerror!("trust anchors: bad PEM: {e:?}"))? {
            rustls_pemfile::Item::X509Certificate(der) => certs.push(der),
            other => bail!(
                "trust anchors: the bundle holds a PEM section that is not a certificate ({})",
                pem_kind(&other)
            ),
        }
    }
    if certs.is_empty() {
        if pem.iter().all(u8::is_ascii_whitespace) {
            return Ok((0, Anchors::default()));
        }
        bail!("trust anchors: the bundle holds no PEM certificate");
    }

    let mut roots = RootCertStore::empty();
    for cert in &certs {
        let anchor = anchor_from_trusted_cert(cert)
            .map_err(|e| zerror!("trust anchors: certificate is not a usable anchor: {e}"))?;
        roots.roots.push(anchor.to_owned());
    }
    Ok((
        certs.len(),
        Anchors {
            client: Some(client_pins(roots.clone())?),
            server_named: Some(server_pins(roots.clone(), true)?),
            server_any_name: Some(server_pins(roots, false)?),
        },
    ))
}

/// Trusted peers' certificates, each vouching for itself and for nothing it signs.
#[derive(Debug)]
struct Pins<V: ?Sized> {
    roots: Arc<RootCertStore>,
    /// Checks the rest as before: validity, use, and for a dial the name.
    webpki: Arc<V>,
}

impl<V: ?Sized> Pins<V> {
    /// Passes a certificate with the name and the key of one of `roots`. The handshake then
    /// proves its holder has that key.
    fn check(&self, cert: &CertificateDer<'_>) -> Result<(), Error> {
        let cert = anchor_from_trusted_cert(cert)
            .map_err(|_| Error::InvalidCertificate(CertificateError::BadEncoding))?;
        let pinned = self.roots.roots.iter().any(|root| {
            root.subject == cert.subject
                && root.subject_public_key_info == cert.subject_public_key_info
        });
        if pinned {
            Ok(())
        } else {
            Err(unknown_issuer())
        }
    }
}

/// How a listener verifies its clients: as one of `roots` themselves.
pub(crate) fn client_pins(roots: RootCertStore) -> ZResult<Arc<dyn ClientCertVerifier>> {
    let roots = Arc::new(roots);
    let webpki = WebPkiClientVerifier::builder_with_provider(Arc::clone(&roots), provider())
        .build()
        .map_err(|e| zerror!("trust anchors: client verifier: {e}"))?;
    Ok(Arc::new(Pins { roots, webpki }))
}

/// How a dial verifies the listener: as one of `roots` itself, and by the name dialed too if
/// `verify_name`.
pub(crate) fn server_pins(
    roots: RootCertStore,
    verify_name: bool,
) -> ZResult<Arc<dyn ServerCertVerifier>> {
    let roots = Arc::new(roots);
    let webpki: Arc<dyn ServerCertVerifier> = if verify_name {
        WebPkiServerVerifier::builder_with_provider(Arc::clone(&roots), provider())
            .build()
            .map_err(|e| zerror!("trust anchors: server verifier: {e}"))?
    } else {
        Arc::new(WebPkiVerifierAnyServerName::new((*roots).clone()))
    };
    Ok(Arc::new(Pins { roots, webpki }))
}

impl ClientCertVerifier for Pins<dyn ClientCertVerifier> {
    fn offer_client_auth(&self) -> bool {
        self.webpki.offer_client_auth()
    }

    fn client_auth_mandatory(&self) -> bool {
        self.webpki.client_auth_mandatory()
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        self.webpki.root_hint_subjects()
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        self.check(end_entity)?;
        self.webpki.verify_client_cert(end_entity, &[], now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.webpki.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.webpki.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.webpki.supported_verify_schemes()
    }
}

impl ServerCertVerifier for Pins<dyn ServerCertVerifier> {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        self.check(end_entity)?;
        self.webpki
            .verify_server_cert(end_entity, &[], server_name, ocsp_response, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.webpki.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.webpki.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.webpki.supported_verify_schemes()
    }
}

fn pem_kind(item: &rustls_pemfile::Item) -> &'static str {
    match item {
        rustls_pemfile::Item::X509Certificate(_) => "certificate",
        rustls_pemfile::Item::SubjectPublicKeyInfo(_) => "public key",
        rustls_pemfile::Item::Pkcs1Key(_)
        | rustls_pemfile::Item::Pkcs8Key(_)
        | rustls_pemfile::Item::Sec1Key(_) => "private key",
        rustls_pemfile::Item::Crl(_) => "CRL",
        rustls_pemfile::Item::Csr(_) => "CSR",
        _ => "unknown",
    }
}

fn unknown_issuer() -> Error {
    Error::InvalidCertificate(CertificateError::UnknownIssuer)
}

/// The listener's client verifier when dynamic trust is on: client authentication is
/// mandatory, and the certificate is checked against the anchors in force at handshake time.
pub(crate) fn client_verifier() -> Arc<dyn ClientCertVerifier> {
    Arc::new(DynamicClientCertVerifier)
}

/// The dial's server verifier when dynamic trust is on (`verify_name`: the endpoint's
/// `verify_name_on_connect`).
pub(crate) fn server_verifier(verify_name: bool) -> Arc<dyn ServerCertVerifier> {
    Arc::new(DynamicServerCertVerifier { verify_name })
}

#[derive(Debug)]
struct DynamicClientCertVerifier;

impl ClientCertVerifier for DynamicClientCertVerifier {
    fn offer_client_auth(&self) -> bool {
        true
    }

    fn client_auth_mandatory(&self) -> bool {
        true
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        match &current().client {
            Some(v) => v.verify_client_cert(end_entity, intermediates, now),
            None => Err(unknown_issuer()),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &provider().signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &provider().signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[derive(Debug)]
struct DynamicServerCertVerifier {
    verify_name: bool,
}

impl ServerCertVerifier for DynamicServerCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        let anchors = current();
        let verifier: &dyn ServerCertVerifier = match (self.verify_name, &*anchors) {
            (
                true,
                Anchors {
                    server_named: Some(v),
                    ..
                },
            ) => v.as_ref(),
            (
                false,
                Anchors {
                    server_any_name: Some(v),
                    ..
                },
            ) => v.as_ref(),
            _ => return Err(unknown_issuer()),
        };
        verifier.verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &provider().signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &provider().signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Tests' turn at the process-wide trust state (`ENABLED` and the anchors), with dynamic trust
/// set to `dynamic` for as long as the turn is held. Every test in this binary that builds a
/// link takes it: with dynamic trust on, a link is checked against the anchors as it
/// registers, which would close the links of a test that brings its own certificates.
#[cfg(test)]
pub(crate) async fn test_turn(dynamic: bool) -> tokio::sync::MutexGuard<'static, ()> {
    static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let guard = TURN.lock().await;
    ENABLED.store(dynamic, Ordering::SeqCst);
    guard
}

#[cfg(test)]
#[path = "trust_tests.rs"]
mod tests;
