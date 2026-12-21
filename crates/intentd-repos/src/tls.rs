//! Internal mTLS configuration and peer-role verification for `intentd-repos`.
//!
//! - This service presents a leaf certificate carrying URI SAN
//!   `urn:intent:peer:repos`.
//! - It accepts ONLY client certificates chaining to the configured cluster CA
//!   that carry URI SAN `urn:intent:peer:server` (and no other
//!   `urn:intent:peer:*` role SAN).
//! - Negotiates HTTP/2 (`h2`) via ALPN.

use std::sync::Arc;

use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::WebPkiClientVerifier;
use rustls::{DigitallySignedStruct, DistinguishedName, SignatureScheme};
use x509_parser::prelude::{FromDer as _, GeneralName, X509Certificate};

/// Required URI SAN on `intentd-server` client certificates.
pub const PEER_ROLE_SERVER: &str = "urn:intent:peer:server";
/// Required URI SAN on `intentd-repos`'s own server certificate.
pub const PEER_ROLE_REPOS: &str = "urn:intent:peer:repos";
const PEER_ROLE_PREFIX: &str = "urn:intent:peer:";

/// Returns `true` iff the DER certificate carries `expected_role` as its only
/// `urn:intent:peer:*` URI SAN.
#[must_use]
pub fn has_exact_peer_role(der: &[u8], expected_role: &str) -> bool {
    let Ok((_, cert)) = X509Certificate::from_der(der) else {
        return false;
    };
    let Ok(Some(san)) = cert.subject_alternative_name() else {
        return false;
    };
    let mut matched = false;
    for name in &san.value.general_names {
        if let GeneralName::URI(uri) = name {
            if uri.starts_with(PEER_ROLE_PREFIX) {
                if *uri == expected_role {
                    matched = true;
                } else {
                    return false;
                }
            }
        }
    }
    matched
}

/// Returns `true` iff the DER client certificate carries `urn:intent:peer:server`
/// and no other `urn:intent:peer:*` role SAN.
#[must_use]
pub fn peer_is_server(der: &[u8]) -> bool {
    has_exact_peer_role(der, PEER_ROLE_SERVER)
}

/// Returns `true` iff the DER server certificate carries `urn:intent:peer:repos`
/// and no other `urn:intent:peer:*` role SAN.
#[must_use]
pub fn cert_is_repos(der: &[u8]) -> bool {
    has_exact_peer_role(der, PEER_ROLE_REPOS)
}

#[derive(Debug)]
struct ServerRoleVerifier(Arc<dyn ClientCertVerifier>);

#[derive(Debug)]
struct WrongPeerRole;

impl std::fmt::Display for WrongPeerRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "intentd-repos client certificate must carry only the URI SAN {PEER_ROLE_SERVER}"
        )
    }
}

impl std::error::Error for WrongPeerRole {}

impl ClientCertVerifier for ServerRoleVerifier {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        self.0.root_hint_subjects()
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        let verified = self.0.verify_client_cert(end_entity, intermediates, now)?;
        if !peer_is_server(end_entity.as_ref()) {
            return Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::Other(rustls::OtherError(Arc::new(WrongPeerRole))),
            ));
        }
        Ok(verified)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

/// The `ring` rustls provider, matching `intent-accounts` and `intent-transport`.
#[must_use]
#[expect(
    deprecated,
    reason = "ring is pinned because aws-lc-sys needs NASM and breaks Windows GNU cross lint"
)]
pub fn ring_crypto_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

/// Build the `rustls::ServerConfig` for `intentd-repos`'s internal HTTP/2 mTLS listener.
///
/// Validates that:
/// - `cert_pem` contains a certificate chain whose leaf carries `urn:intent:peer:repos`;
/// - `key_pem` contains a valid private key (error messages never quote key material);
/// - `ca_pem` contains at least one CA certificate;
/// - client certificates chain to `ca_pem` and carry only `urn:intent:peer:server`;
/// - ALPN negotiates `h2`.
///
/// # Errors
/// Returns an error describing any PEM, role SAN, or rustls configuration failure.
pub fn repos_tls_config(
    cert_pem: &str,
    key_pem: &str,
    ca_pem: &str,
) -> Result<Arc<rustls::ServerConfig>, String> {
    let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_pem.as_bytes())
        .collect::<Result<_, _>>()
        .map_err(|e| format!("repos certificate: {e}"))?;
    let Some(leaf) = chain.first() else {
        return Err("repos certificate: no certificate in the PEM".into());
    };
    if !cert_is_repos(leaf.as_ref()) {
        return Err(format!(
            "repos certificate: leaf must carry only the URI SAN {PEER_ROLE_REPOS}"
        ));
    }
    let key = PrivateKeyDer::from_pem_slice(key_pem.as_bytes())
        .map_err(|_| "repos key: no private key in the PEM".to_owned())?;
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
        let cert = cert.map_err(|e| format!("repos CA: {e}"))?;
        roots.add(cert).map_err(|e| format!("repos CA: {e}"))?;
    }
    if roots.is_empty() {
        return Err("repos CA: no certificate in the PEM".into());
    }

    let provider = Arc::new(ring_crypto_provider());
    let webpki =
        WebPkiClientVerifier::builder_with_provider(Arc::new(roots), Arc::clone(&provider))
            .build()
            .map_err(|e| format!("repos client verifier: {e}"))?;
    let mut config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS versions: {e}"))?
        .with_client_cert_verifier(Arc::new(ServerRoleVerifier(webpki)))
        .with_single_cert(chain, key)
        .map_err(|e| format!("repos certificate: {e}"))?;
    config.alpn_protocols = vec![b"h2".to_vec()];
    Ok(Arc::new(config))
}
