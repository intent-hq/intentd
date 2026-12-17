//! Shared mTLS bundle and TLS-fingerprint-capturing client helpers for the
//! `intentd-router` and `intentd-server` e2e suites (R3 and R4).

use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use sha2::{Digest as _, Sha256};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

/// Self-signed cluster CA + leaf certs for router (`urn:intent:peer:router`),
/// server (`urn:intent:peer:server`), and an unlabelled CA-signed leaf cert
/// (no role SAN, for negative tests) to test real mTLS on the internal hop.
#[derive(Debug, Clone)]
pub struct MtlsBundle {
    pub ca: String,
    pub server_cert: String,
    pub server_key: String,
    pub client_cert: String,
    pub client_key: String,
    pub unlabelled_cert: String,
    pub unlabelled_key: String,
}

/// On-disk PEM paths produced by [`MtlsBundle::write_to`] for real binaries.
#[derive(Debug, Clone)]
pub struct MtlsPaths {
    pub ca: PathBuf,
    pub server_cert: PathBuf,
    pub server_key: PathBuf,
    pub client_cert: PathBuf,
    pub client_key: PathBuf,
}

impl MtlsBundle {
    /// Write all PEM files into `dir` and return their paths.
    ///
    /// # Panics
    /// Panics if writing any file fails.
    #[must_use]
    pub fn write_to(&self, dir: &Path) -> MtlsPaths {
        let ca = dir.join("cluster-ca.pem");
        let server_cert = dir.join("internal-server.crt");
        let server_key = dir.join("internal-server.key");
        let client_cert = dir.join("internal-router.crt");
        let client_key = dir.join("internal-router.key");
        std::fs::write(&ca, &self.ca).expect("write cluster CA PEM");
        std::fs::write(&server_cert, &self.server_cert).expect("write server cert PEM");
        std::fs::write(&server_key, &self.server_key).expect("write server key PEM");
        std::fs::write(&client_cert, &self.client_cert).expect("write client cert PEM");
        std::fs::write(&client_key, &self.client_key).expect("write client key PEM");
        MtlsPaths {
            ca,
            server_cert,
            server_key,
            client_cert,
            client_key,
        }
    }
}

/// Generate a fresh cluster CA plus signed server (`localhost` / `127.0.0.1`)
/// and router (`intentd-router`) leaf certificates.
///
/// # Panics
/// Panics if certificate generation fails.
#[must_use]
pub fn generate_mtls_bundle() -> MtlsBundle {
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "Intent Cluster CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);

    let mut srv_params =
        CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()]).unwrap();
    srv_params.subject_alt_names.push(rcgen::SanType::URI(
        "urn:intent:peer:server".try_into().unwrap(),
    ));
    srv_params
        .distinguished_name
        .push(DnType::CommonName, "intentd-server");
    let srv_key = KeyPair::generate().unwrap();
    let srv_cert = srv_params.signed_by(&srv_key, &issuer).unwrap();

    let mut cli_params = CertificateParams::new(vec!["intentd-router".to_owned()]).unwrap();
    cli_params.subject_alt_names.push(rcgen::SanType::URI(
        "urn:intent:peer:router".try_into().unwrap(),
    ));
    cli_params
        .distinguished_name
        .push(DnType::CommonName, "intentd-router");
    let cli_key = KeyPair::generate().unwrap();
    let cli_cert = cli_params.signed_by(&cli_key, &issuer).unwrap();

    let mut unlabelled_params = CertificateParams::new(vec!["unlabelled".to_owned()]).unwrap();
    unlabelled_params
        .distinguished_name
        .push(DnType::CommonName, "unlabelled-peer");
    let unlabelled_key = KeyPair::generate().unwrap();
    let unlabelled_cert = unlabelled_params
        .signed_by(&unlabelled_key, &issuer)
        .unwrap();

    MtlsBundle {
        ca: ca_cert.pem(),
        server_cert: srv_cert.pem(),
        server_key: srv_key.serialize_pem(),
        client_cert: cli_cert.pem(),
        client_key: cli_key.serialize_pem(),
        unlabelled_cert: unlabelled_cert.pem(),
        unlabelled_key: unlabelled_key.serialize_pem(),
    }
}

/// SHA-256 fingerprint of a DER-encoded X.509 certificate, matching
/// `intent_transport::fingerprint_from_der` (`XX:XX:...` uppercase hex).
#[must_use]
pub fn fingerprint_from_der(der: &[u8]) -> String {
    Sha256::digest(der)
        .iter()
        .map(|b| format!("{b:02X}"))
        .collect::<Vec<_>>()
        .join(":")
}

/// Custom verifier that accepts self-signed certs (matching `cloudlands-fe`'s
/// `rejectUnauthorized: false` + fingerprint pinning) and records the peer's
/// SHA-256 fingerprint.
#[derive(Debug)]
pub struct FingerprintCapturingVerifier {
    seen: Arc<Mutex<Option<String>>>,
}

impl FingerprintCapturingVerifier {
    #[must_use]
    pub const fn new(seen: Arc<Mutex<Option<String>>>) -> Self {
        Self { seen }
    }
}

#[expect(
    deprecated,
    reason = "ring is pinned because aws-lc-sys needs NASM and breaks Windows GNU cross lint"
)]
fn ring_crypto_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

impl ServerCertVerifier for FingerprintCapturingVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        *self.seen.lock().unwrap() = Some(fingerprint_from_der(end_entity.as_ref()));
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        ring_crypto_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Connect over TLS to `127.0.0.1:<port>` with TLS SNI `sni`, capturing and
/// returning the peer certificate's SHA-256 fingerprint.
///
/// # Panics
/// Panics if the TCP connection or TLS handshake fails.
pub async fn connect_tls_client(
    port: u16,
    sni: &str,
) -> (tokio_rustls::client::TlsStream<TcpStream>, String) {
    try_connect_tls_client(port, sni)
        .await
        .expect("router TLS connect")
}

/// Fallible variant of [`connect_tls_client`] for retry loops during router
/// startup or takeover.
///
/// # Errors
/// Returns an I/O error if TCP connect or TLS handshake fails.
///
/// # Panics
/// Panics if building the default rustls client configuration or acquiring the
/// internal fingerprint mutex fails.
pub async fn try_connect_tls_client(
    port: u16,
    sni: &str,
) -> std::io::Result<(tokio_rustls::client::TlsStream<TcpStream>, String)> {
    let tcp = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await?;
    try_connect_tls_client_on_stream(tcp, sni).await
}

/// Like [`try_connect_tls_client`] over a caller-configured [`TcpStream`]
/// (e.g., with a small `SO_RCVBUF` for deterministic backpressure tests).
///
/// # Errors
/// Returns an I/O error if the TLS handshake fails.
///
/// # Panics
/// Panics if building the default rustls client configuration or acquiring the
/// internal fingerprint mutex fails.
pub async fn try_connect_tls_client_on_stream(
    tcp: TcpStream,
    sni: &str,
) -> std::io::Result<(tokio_rustls::client::TlsStream<TcpStream>, String)> {
    let seen = Arc::new(Mutex::new(None));
    let verifier = Arc::new(FingerprintCapturingVerifier::new(seen.clone()));
    let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(ring_crypto_provider()))
        .with_safe_default_protocol_versions()
        .expect("default TLS protocol versions")
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(cfg));
    let server_name = ServerName::try_from(sni.to_owned())
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string()))?;
    let tls = connector.connect(server_name, tcp).await?;
    let fp =
        seen.lock().unwrap().clone().ok_or_else(|| {
            std::io::Error::other("fingerprint not captured during TLS handshake")
        })?;
    Ok((tls, fp))
}
