//! Fleet Data Plane mTLS verification and config builders (`I2`).
//!
//! Enforces strict per-host SPKI SHA-256 pinning over TLS 1.3 with zero public
//! or OS CA roots and explicit `rustls::crypto::ring::default_provider()`
//! (never relying on a process-global crypto provider).
//!
//! - Clients verify that the server's presented certificate SPKI SHA-256 matches
//!   the exact pin registered for the intended `ServerName` host — refusing any
//!   other trusted peer's certificate.
//! - Servers require a client certificate whose SPKI SHA-256 maps to a trusted
//!   fleet host in [`PeerTrustTable`] and derive the verified caller identity
//!   exclusively from that mapping.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use data_encoding::HEXLOWER;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{CertificateError, DigitallySignedStruct, DistinguishedName, Error, SignatureScheme};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{
    CertificateDer, DnsName, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime,
};

use crate::identity::{Identity, PeerBundle, spki_sha256};

/// ALPN protocol identifier for Fleet Data Plane v1.
pub const DP_ALPN: &[u8] = b"rmux-dp/1";

/// Internal SNI suffix used only when a valid bus host name cannot be passed
/// verbatim as a WHATWG DNS name (for example, an all-numeric host name or one
/// ending with `-`). Normal host names go on the wire verbatim.
const ENCODED_SNI_PREFIX: &str = "h-";
const ENCODED_SNI_SUFFIX: &str = ".dp.rmux";

// PKCS#8 v1 prefix for ECDSA P-256 (prime256v1) — matches `identity.rs` so
// Go-era SEC 1 `EC PRIVATE KEY` files work identically to PKCS#8 `PRIVATE KEY`.
const PKCS8_PREFIX_ECDSA_P256: &[u8] = b"\x02\x01\x00\
    \x30\x13\
    \x06\x07\x2a\x86\x48\xce\x3d\x02\x01\
    \x06\x08\x2a\x86\x48\xce\x3d\x03\x01\x07";

#[derive(Debug, Default)]
struct PeerTrustInner {
    /// Lowercased host -> `(canonical_host, lowercase_spki_sha256)`.
    host_to_spki: HashMap<String, (String, String)>,
    /// Lowercased 64-hex SPKI SHA-256 -> `canonical_host`.
    spki_to_host: HashMap<String, String>,
    /// Lowercased hosts held to one way ([`PeerBundle::one_way`]).
    one_way: HashSet<String>,
}

/// Thread-safe bidirectional mapping between fleet host names and their pinned
/// certificate SPKI SHA-256 digests (`PeerBundle.cert_sha` / JSON `cert_sha256`).
#[derive(Clone, Debug, Default)]
pub struct PeerTrustTable {
    inner: Arc<RwLock<PeerTrustInner>>,
}

impl PeerTrustTable {
    /// Creates an empty trust table (refuses all peers until populated).
    pub fn new() -> Self {
        Self::default()
    }

    /// Seeds a trust table from trusted [`PeerBundle`] records.
    pub fn from_peers(peers: &[PeerBundle]) -> anyhow::Result<Self> {
        let table = Self::new();
        table.replace_peers(peers)?;
        Ok(table)
    }

    /// Atomically replaces all trusted peer entries from `peers`.
    pub fn replace_peers(&self, peers: &[PeerBundle]) -> anyhow::Result<()> {
        let mut next = PeerTrustInner::default();
        for p in peers {
            insert_peer_inner(&mut next, &p.host, &p.cert_sha)?;
            if p.one_way {
                next.one_way.insert(p.host.to_ascii_lowercase());
            }
        }
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        *guard = next;
        Ok(())
    }

    /// Inserts or updates a single trusted peer pin. Refuses if `spki_sha256`
    /// is already pinned to a different host.
    pub fn upsert_peer(&self, host: &str, spki_sha256: &str) -> anyhow::Result<()> {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        insert_peer_inner(&mut guard, host, spki_sha256)
    }

    /// Removes a trusted peer by host name (case-insensitive), returning its
    /// former SPKI pin if present.
    pub fn remove_peer(&self, host: &str) -> Option<String> {
        let key = host.to_ascii_lowercase();
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let (_, spki) = guard.host_to_spki.remove(&key)?;
        guard.spki_to_host.remove(&spki);
        guard.one_way.remove(&key);
        Some(spki)
    }

    /// Reports whether `host` is held to one way: this host may open streams and channels to
    /// it, and it may open none here.
    pub fn is_one_way(&self, host: &str) -> bool {
        self.inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .one_way
            .contains(&host.to_ascii_lowercase())
    }

    /// Returns the pinned lowercase hex SPKI SHA-256 for `host` (case-insensitive).
    pub fn spki_for_host(&self, host: &str) -> Option<String> {
        let key = host.to_ascii_lowercase();
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard.host_to_spki.get(&key).map(|(_, spki)| spki.clone())
    }

    /// Returns the canonical verified host name for `spki_sha256` (case-insensitive hex).
    pub fn host_for_spki(&self, spki_sha256: &str) -> Option<String> {
        let key = spki_sha256.to_ascii_lowercase();
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard.spki_to_host.get(&key).cloned()
    }

    /// Returns the canonical spelling of a trusted host name.
    pub fn canonical_host(&self, host: &str) -> Option<String> {
        let key = host.to_ascii_lowercase();
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard.host_to_spki.get(&key).map(|(canon, _)| canon.clone())
    }

    /// Reports whether `host` is currently trusted.
    pub fn contains_host(&self, host: &str) -> bool {
        let key = host.to_ascii_lowercase();
        self.inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .host_to_spki
            .contains_key(&key)
    }

    /// Returns all currently trusted canonical host names (sorted).
    pub fn hosts(&self) -> Vec<String> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<String> = guard
            .host_to_spki
            .values()
            .map(|(canon, _)| canon.clone())
            .collect();
        out.sort();
        out
    }
}

fn insert_peer_inner(
    inner: &mut PeerTrustInner,
    host: &str,
    spki_sha256: &str,
) -> anyhow::Result<()> {
    crate::contract::validate_host(host)?;
    let spki = normalize_spki_hex(spki_sha256)
        .ok_or_else(|| anyhow::anyhow!("peer {host}: cert_sha256 must be 64 hex characters"))?;
    let host_key = host.to_ascii_lowercase();

    if let Some(existing_host) = inner.spki_to_host.get(&spki)
        && !existing_host.eq_ignore_ascii_case(host)
    {
        anyhow::bail!(
            "peer {host} shares SPKI pin with trusted peer {existing_host}; each peer must have a distinct key"
        );
    }

    if let Some((_, old_spki)) = inner.host_to_spki.remove(&host_key) {
        inner.spki_to_host.remove(&old_spki);
    }
    inner
        .host_to_spki
        .insert(host_key, (host.to_string(), spki.clone()));
    inner.spki_to_host.insert(spki, host.to_string());
    Ok(())
}

fn normalize_spki_hex(s: &str) -> Option<String> {
    if s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(s.to_ascii_lowercase())
}

/// Converts a bus host name into a valid TLS `ServerName` string for
/// [`quinn::Endpoint::connect`]. Normal DNS-compatible host names pass through
/// verbatim; rare valid bus names (such as all-numeric names or trailing `-`)
/// are reversibly encoded so [`PinnedServerVerifier`] still pins the exact host.
pub fn sni_for_host(host: &str) -> String {
    if DnsName::try_from(host).is_ok() {
        host.to_string()
    } else {
        format!(
            "{ENCODED_SNI_PREFIX}{}{ENCODED_SNI_SUFFIX}",
            HEXLOWER.encode(host.as_bytes())
        )
    }
}

fn host_from_sni(sni: &str) -> Option<String> {
    if let Some(hex) = sni
        .strip_prefix(ENCODED_SNI_PREFIX)
        .and_then(|r| r.strip_suffix(ENCODED_SNI_SUFFIX))
    {
        let bytes = HEXLOWER.decode(hex.as_bytes()).ok()?;
        let host = String::from_utf8(bytes).ok()?;
        crate::contract::validate_host(&host).ok()?;
        return Some(host);
    }
    Some(sni.to_string())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Client-side certificate verifier enforcing strict per-host SPKI pinning:
/// the server's presented certificate SPKI SHA-256 MUST equal the pin for the
/// intended `ServerName` host (never merely "any trusted peer").
#[derive(Debug)]
pub struct PinnedServerVerifier {
    trust: PeerTrustTable,
    provider: Arc<CryptoProvider>,
}

impl PinnedServerVerifier {
    pub fn new(trust: PeerTrustTable, provider: Arc<CryptoProvider>) -> Self {
        Self { trust, provider }
    }
}

impl ServerCertVerifier for PinnedServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        let ServerName::DnsName(dns) = server_name else {
            return Err(Error::InvalidCertificate(CertificateError::NotValidForName));
        };
        let Some(intended_host) = host_from_sni(dns.as_ref()) else {
            return Err(Error::InvalidCertificate(CertificateError::NotValidForName));
        };
        let Some(expected_spki) = self.trust.spki_for_host(&intended_host) else {
            return Err(Error::InvalidCertificate(CertificateError::UnknownIssuer));
        };
        let actual_spki = spki_sha256(end_entity.as_ref())
            .map_err(|_| Error::InvalidCertificate(CertificateError::BadEncoding))?;
        if !constant_time_eq(actual_spki.as_bytes(), expected_spki.as_bytes()) {
            return Err(Error::InvalidCertificate(CertificateError::NotValidForName));
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Err(Error::General(
            "TLS 1.2 is disabled for rmux-dp/1".to_string(),
        ))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Server-side client certificate verifier requiring mutual TLS from a peer
/// whose certificate SPKI SHA-256 is registered in [`PeerTrustTable`].
#[derive(Debug)]
pub struct PinnedClientVerifier {
    trust: PeerTrustTable,
    provider: Arc<CryptoProvider>,
}

impl PinnedClientVerifier {
    pub fn new(trust: PeerTrustTable, provider: Arc<CryptoProvider>) -> Self {
        Self { trust, provider }
    }
}

impl ClientCertVerifier for PinnedClientVerifier {
    fn offer_client_auth(&self) -> bool {
        true
    }

    fn client_auth_mandatory(&self) -> bool {
        true
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        // Empty hint list tells clients to always present their own identity cert.
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        let actual_spki = spki_sha256(end_entity.as_ref())
            .map_err(|_| Error::InvalidCertificate(CertificateError::BadEncoding))?;
        if self.trust.host_for_spki(&actual_spki).is_none() {
            return Err(Error::InvalidCertificate(CertificateError::UnknownIssuer));
        }
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Err(Error::General(
            "TLS 1.2 is disabled for rmux-dp/1".to_string(),
        ))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Parses an identity PEM private key into a [`PrivateKeyDer`], normalizing
/// legacy SEC 1 P-256 (`EC PRIVATE KEY`) keys into PKCS#8 v1 DER.
pub fn parse_identity_key_der(key_pem: &[u8]) -> anyhow::Result<PrivateKeyDer<'static>> {
    let key_der = PrivateKeyDer::from_pem_slice(key_pem)
        .map_err(|e| anyhow::anyhow!("parsing DP TLS private key PEM: {e}"))?;
    match key_der {
        PrivateKeyDer::Pkcs8(pkcs8) => Ok(PrivateKeyDer::Pkcs8(pkcs8)),
        PrivateKeyDer::Sec1(sec1) => {
            let pkcs8_bytes = sec1_p256_to_pkcs8(sec1.secret_sec1_der());
            Ok(PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pkcs8_bytes)))
        }
        other => Ok(other),
    }
}

fn sec1_p256_to_pkcs8(sec1_der: &[u8]) -> Vec<u8> {
    let octet_string = der_tlv(0x04, sec1_der);
    let mut seq_body = Vec::with_capacity(PKCS8_PREFIX_ECDSA_P256.len() + octet_string.len());
    seq_body.extend_from_slice(PKCS8_PREFIX_ECDSA_P256);
    seq_body.extend_from_slice(&octet_string);
    der_tlv(0x30, &seq_body)
}

fn der_tlv(tag: u8, payload: &[u8]) -> Vec<u8> {
    let len = payload.len();
    let mut out = Vec::with_capacity(4 + len);
    out.push(tag);
    if len < 0x80 {
        out.push(len as u8);
    } else if len <= 0xff {
        out.push(0x81);
        out.push(len as u8);
    } else {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push((len & 0xff) as u8);
    }
    out.extend_from_slice(payload);
    out
}

/// Builds a `rustls::ClientConfig` for `rmux-dp/1` using an explicit `ring`
/// provider (never the process-global default), TLS 1.3 only, 0-RTT and session
/// resumption disabled, mutual TLS client auth, and strict per-host SPKI verification.
pub fn build_client_tls_config(
    id: &Identity,
    trust: PeerTrustTable,
) -> anyhow::Result<rustls::ClientConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cert_chain = vec![CertificateDer::from(id.cert_der.clone())];
    let key_der = parse_identity_key_der(&id.key_pem)?;

    let mut cfg = rustls::ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| anyhow::anyhow!("configuring DP client TLS 1.3: {e}"))?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(PinnedServerVerifier::new(trust, provider)))
        .with_client_auth_cert(cert_chain, key_der)
        .map_err(|e| anyhow::anyhow!("configuring DP client identity cert: {e}"))?;

    cfg.alpn_protocols = vec![DP_ALPN.to_vec()];
    cfg.enable_early_data = false;
    // A resumed handshake skips the server-certificate check, so a hub whose
    // key was revoked could get back in on a cached ticket: always verify.
    cfg.resumption = rustls::client::Resumption::disabled();
    Ok(cfg)
}

/// Builds a `rustls::ServerConfig` for `rmux-dp/1` using an explicit `ring`
/// provider (never the process-global default), TLS 1.3 only, `max_early_data_size = 0`,
/// no session cache or tickets, and mandatory SPKI-pinned client auth.
pub fn build_server_tls_config(
    id: &Identity,
    trust: PeerTrustTable,
) -> anyhow::Result<rustls::ServerConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cert_chain = vec![CertificateDer::from(id.cert_der.clone())];
    let key_der = parse_identity_key_der(&id.key_pem)?;

    let mut cfg = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| anyhow::anyhow!("configuring DP server TLS 1.3: {e}"))?
        .with_client_cert_verifier(Arc::new(PinnedClientVerifier::new(trust, provider)))
        .with_single_cert(cert_chain, key_der)
        .map_err(|e| anyhow::anyhow!("configuring DP server identity cert: {e}"))?;

    cfg.alpn_protocols = vec![DP_ALPN.to_vec()];
    cfg.max_early_data_size = 0;
    // No session resumption: a resumed handshake restores the client's
    // certificate from the session and never calls the verifier, so a peer
    // revoked by a live trust reload could reconnect on its ticket.
    cfg.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
    cfg.send_tls13_tickets = 0;
    Ok(cfg)
}

/// Extracts the verified peer host name from an established QUIC connection by
/// hashing the peer's presented end-entity certificate SPKI and looking it up
/// in `trust`. Returns `None` if no certificate was presented or its SPKI is
/// not trusted.
pub fn verified_peer_host(conn: &quinn::Connection, trust: &PeerTrustTable) -> Option<String> {
    let identity = conn.peer_identity()?;
    let certs = identity.downcast::<Vec<CertificateDer<'static>>>().ok()?;
    let end_entity = certs.first()?;
    let spki = spki_sha256(end_entity.as_ref()).ok()?;
    trust.host_for_spki(&spki)
}
