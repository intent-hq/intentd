//! TLS certificate management + SHA-256 fingerprint pinning (§5.4).
//!
//! Ports `src/main/websocket-tls.ts`: a self-signed cert is generated with
//! `rcgen` (EC P-256, SHA-256, 10-year validity) and persisted under the data
//! dir as `ws-cert.pem` (`0644`) + `ws-key.pem` (`0600`). It is reused across
//! restarts and regenerated when expired or unparseable. The SHA-256
//! fingerprint over the DER body (colon-separated UPPERCASE hex, e.g.
//! `AB:CD:EF:...`, PROTOCOL §1.2) is exposed for client pinning. Loaded/
//! generated certs are cached in memory.

use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use rcgen::{
    CertificateParams, DistinguishedName, DnType, IsCa, KeyPair, KeyUsagePurpose,
    PKCS_ECDSA_P256_SHA256,
};
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use sha2::{Digest, Sha256};
use time::{Duration, OffsetDateTime};
use x509_parser::prelude::{FromDer, X509Certificate};

use intent_core::{Error, Result};

/// On-disk name of the certificate (PEM, mode `0644`).
const CERT_FILENAME: &str = "ws-cert.pem";
/// On-disk name of the private key (PEM, mode `0600`).
const KEY_FILENAME: &str = "ws-key.pem";
/// Validity period: 10 years from generation.
const VALIDITY_YEARS: i32 = 10;
/// Interface name prefixes for virtual/container NICs excluded from the SAN.
const SKIP_IFACE_PREFIXES: [&str; 5] = ["vmnet", "bridge", "veth", "docker", "br-"];

/// A self-signed TLS certificate plus its pinned SHA-256 fingerprint.
#[derive(Debug, Clone)]
pub struct TlsCertificate {
    /// PEM-encoded certificate.
    pub cert: String,
    /// PEM-encoded private key.
    pub key: String,
    /// SHA-256 fingerprint of the DER body (colon-separated UPPERCASE hex).
    pub fingerprint256: String,
}

static CACHE: Mutex<Option<TlsCertificate>> = Mutex::new(None);

/// Ensure a TLS certificate is available under `data_dir`. Returns the cached
/// cert if present, otherwise loads a valid persisted cert, otherwise generates
/// and persists a new one. The result is cached in memory.
///
/// # Errors
///
/// Returns an error if generating or persisting a new certificate fails.
///
/// # Panics
///
/// Panics if the in-memory certificate cache mutex is poisoned (a prior panic while holding the lock).
pub fn ensure_tls_certificate(data_dir: &Path) -> Result<TlsCertificate> {
    let cached = CACHE.lock().expect("tls cache poisoned").clone();
    if let Some(cert) = cached {
        return Ok(cert);
    }
    let cert = load_or_generate_cert(data_dir)?;
    *CACHE.lock().expect("tls cache poisoned") = Some(cert.clone());
    Ok(cert)
}

/// Load a valid persisted certificate under `data_dir` or generate and persist
/// a new one, without reading or writing the process-global cache.
///
/// # Errors
///
/// Returns an error if generating or persisting a new certificate fails.
pub fn load_or_generate_cert(data_dir: &Path) -> Result<TlsCertificate> {
    match load_existing_cert(data_dir) {
        Some(cert) => Ok(cert),
        None => generate_new_cert(data_dir),
    }
}

/// Parse a PEM certificate + private key pair into a [`TlsCertificate`] with
/// its SHA-256 fingerprint, without touching the process-global cache.
///
/// # Errors
///
/// Returns an error if either PEM is missing or malformed.
pub fn parse_tls_certificate(cert_pem: &str, key_pem: &str) -> Result<TlsCertificate> {
    let certs = parse_certs_pem(cert_pem)?;
    let _ = parse_key_pem(key_pem)?;
    let fingerprint256 = fingerprint_from_der(certs[0].as_ref());
    Ok(TlsCertificate {
        cert: cert_pem.to_owned(),
        key: key_pem.to_owned(),
        fingerprint256,
    })
}

/// Compute the colon-separated UPPERCASE hex SHA-256 fingerprint over a DER body.
#[must_use]
pub fn fingerprint_from_der(der: &[u8]) -> String {
    compute_fingerprint(der)
}

/// Parse one or more X.509 certificates from PEM.
///
/// # Errors
///
/// Returns an error if the PEM is malformed or contains no certificates.
pub fn parse_certs_pem(pem: &str) -> Result<Vec<CertificateDer<'static>>> {
    let mut reader: &[u8] = pem.as_bytes();
    let certs: std::result::Result<Vec<_>, _> = rustls_pemfile::certs(&mut reader).collect();
    let certs = certs.map_err(|e| Error::Internal(format!("parse certificate pem: {e}")))?;
    if certs.is_empty() {
        return Err(Error::Internal("no certificate found in PEM".to_string()));
    }
    Ok(certs)
}

/// Parse a single private key from PEM.
///
/// # Errors
///
/// Returns an error if the PEM is malformed or contains no private key.
pub fn parse_key_pem(pem: &str) -> Result<PrivateKeyDer<'static>> {
    let mut reader: &[u8] = pem.as_bytes();
    rustls_pemfile::private_key(&mut reader)
        .map_err(|e| Error::Internal(format!("parse private key pem: {e}")))?
        .ok_or_else(|| Error::Internal("no private key found in PEM".to_string()))
}

/// Return the workspace's `ring`-backed rustls [`rustls::crypto::CryptoProvider`].
///
/// `rustls` 0.23.48 deprecated `rustls::crypto::ring::default_provider` because
/// `ring` lacks post-quantum key exchange, while `aws-lc-rs` (`aws-lc-sys`)
/// needs NASM and breaks the `x86_64-pc-windows-gnu` cross lint. Centralize the
/// `ring` provider here so callers do not repeat per-site suppressions.
#[must_use]
#[expect(
    deprecated,
    reason = "ring is pinned because aws-lc-sys needs NASM and breaks Windows GNU cross lint"
)]
pub fn ring_crypto_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

/// Build a rustls [`rustls::ServerConfig`] from a self-signed certificate/key
/// pair without client authentication, pinning the ring crypto provider.
///
/// # Errors
///
/// Returns an error if the PEM cannot be parsed or rejected by rustls.
pub fn build_server_tls_config(tls: &TlsCertificate) -> Result<Arc<rustls::ServerConfig>> {
    let certs = parse_certs_pem(&tls.cert)?;
    let key = parse_key_pem(&tls.key)?;
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(ring_crypto_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::Internal(format!("tls protocol versions: {e}")))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| Error::Internal(format!("tls certificate: {e}")))?;
    Ok(Arc::new(config))
}

/// URI SAN required on `intentd-router` client certificates authenticating on
/// `intentd-server`'s internal mTLS port.
pub const PEER_ROLE_ROUTER_URI: &str = "urn:intent:peer:router";

/// URI SAN required on `intentd-server` peer certificates authenticating on
/// another `intentd-server`'s internal mTLS port (`/internal/forward`).
pub const PEER_ROLE_SERVER_URI: &str = "urn:intent:peer:server";

/// Peer class identified by a verified client certificate's positive role SAN
/// on `intentd-server`'s internal mTLS port.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InternalPeerRole {
    /// Edge router (`urn:intent:peer:router`): allowed on `/ws`, `/tunnel`, `/invite`;
    /// refused (`403`) on `/internal/*`.
    Router,
    /// Server peer (`urn:intent:peer:server`): allowed on `/internal/forward`;
    /// refused (`403`) on client endpoints.
    Server,
}

/// Inspect a DER-encoded X.509 leaf certificate and return its positive peer
/// role from the Subject Alternative Name URI extension.
///
/// Returns `None` if the certificate cannot be parsed, carries neither
/// [`PEER_ROLE_ROUTER_URI`] nor [`PEER_ROLE_SERVER_URI`], or carries both.
#[must_use]
pub fn classify_internal_peer_cert(leaf_der: &[u8]) -> Option<InternalPeerRole> {
    use x509_parser::extensions::GeneralName;

    let (_, cert) = X509Certificate::from_der(leaf_der).ok()?;
    let san = cert.subject_alternative_name().ok()??;
    let mut has_router = false;
    let mut has_server = false;
    for name in &san.value.general_names {
        if let GeneralName::URI(uri) = name {
            if *uri == PEER_ROLE_ROUTER_URI {
                has_router = true;
            } else if *uri == PEER_ROLE_SERVER_URI {
                has_server = true;
            }
        }
    }
    match (has_router, has_server) {
        (true, false) => Some(InternalPeerRole::Router),
        (false, true) => Some(InternalPeerRole::Server),
        _ => None,
    }
}

/// Inspect the first leaf certificate in a PEM string and return its positive
/// [`InternalPeerRole`], or `None` if parsing fails or no unique role SAN is present.
#[must_use]
pub fn classify_internal_peer_cert_pem(cert_pem: &str) -> Option<InternalPeerRole> {
    let certs = parse_certs_pem(cert_pem).ok()?;
    classify_internal_peer_cert(certs.first()?.as_ref())
}

#[derive(Debug)]
struct MissingPeerRoleSanError;

impl std::fmt::Display for MissingPeerRoleSanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "internal mTLS client certificate must carry exactly one positive role URI SAN \
             ({PEER_ROLE_ROUTER_URI} or {PEER_ROLE_SERVER_URI})"
        )
    }
}

impl std::error::Error for MissingPeerRoleSanError {}

#[derive(Debug)]
struct RoleCheckingClientVerifier {
    router_verifier: Arc<dyn rustls::server::danger::ClientCertVerifier>,
    server_verifier: Arc<dyn rustls::server::danger::ClientCertVerifier>,
    subjects: Vec<rustls::DistinguishedName>,
}

impl RoleCheckingClientVerifier {
    fn new(
        router_verifier: Arc<dyn rustls::server::danger::ClientCertVerifier>,
        server_verifier: Arc<dyn rustls::server::danger::ClientCertVerifier>,
    ) -> Self {
        let mut subjects = router_verifier.root_hint_subjects().to_vec();
        for subject in server_verifier.root_hint_subjects() {
            if !subjects.iter().any(|s| s.as_ref() == subject.as_ref()) {
                subjects.push(subject.clone());
            }
        }
        Self {
            router_verifier,
            server_verifier,
            subjects,
        }
    }
}

impl rustls::server::danger::ClientCertVerifier for RoleCheckingClientVerifier {
    fn root_hint_subjects(&self) -> &[rustls::DistinguishedName] {
        &self.subjects
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: rustls_pki_types::UnixTime,
    ) -> std::result::Result<rustls::server::danger::ClientCertVerified, rustls::Error> {
        match classify_internal_peer_cert(end_entity.as_ref()) {
            Some(InternalPeerRole::Router) => {
                self.router_verifier
                    .verify_client_cert(end_entity, intermediates, now)
            }
            Some(InternalPeerRole::Server) => {
                self.server_verifier
                    .verify_client_cert(end_entity, intermediates, now)
            }
            None => Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::Other(rustls::OtherError(Arc::new(
                    MissingPeerRoleSanError,
                ))),
            )),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.router_verifier
            .verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.router_verifier
            .verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.router_verifier.supported_verify_schemes()
    }
}

fn build_webpki_client_verifier(
    ca_pem: &str,
    provider: Arc<rustls::crypto::CryptoProvider>,
) -> Result<Arc<dyn rustls::server::danger::ClientCertVerifier>> {
    let ca_certs = parse_certs_pem(ca_pem)?;
    let mut roots = rustls::RootCertStore::empty();
    for cert in ca_certs {
        roots
            .add(cert)
            .map_err(|e| Error::Internal(format!("client CA certificate: {e}")))?;
    }
    rustls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
        .build()
        .map_err(|e| Error::Internal(format!("mTLS client verifier: {e}")))
}

/// Build a rustls [`rustls::ServerConfig`] that requires a valid client
/// certificate signed by `client_ca_pem` carrying a positive peer role SAN
/// ([`PEER_ROLE_ROUTER_URI`] or [`PEER_ROLE_SERVER_URI`]).
///
/// # Errors
///
/// Returns an error if any PEM is invalid or rejected by rustls.
pub fn build_mtls_server_tls_config(
    server_cert_pem: &str,
    server_key_pem: &str,
    client_ca_pem: &str,
) -> Result<Arc<rustls::ServerConfig>> {
    build_mtls_server_tls_config_with_peer_ca(server_cert_pem, server_key_pem, client_ca_pem, None)
}

/// Build a rustls [`rustls::ServerConfig`] for `intentd-server`'s internal mTLS
/// port with positive peer role enforcement:
/// - Router peers (`urn:intent:peer:router`) verify against `router_ca_pem`.
/// - Server peers (`urn:intent:peer:server`) verify against `peer_ca_pem` when
///   configured, otherwise against `router_ca_pem`.
/// - Any CA-signed certificate without a unique positive role SAN is refused.
///
/// # Errors
///
/// Returns an error if any PEM is invalid or rejected by rustls.
pub fn build_mtls_server_tls_config_with_peer_ca(
    server_cert_pem: &str,
    server_key_pem: &str,
    router_ca_pem: &str,
    peer_ca_pem: Option<&str>,
) -> Result<Arc<rustls::ServerConfig>> {
    let certs = parse_certs_pem(server_cert_pem)?;
    let key = parse_key_pem(server_key_pem)?;
    let provider = Arc::new(ring_crypto_provider());
    let router_verifier = build_webpki_client_verifier(router_ca_pem, provider.clone())?;
    let server_verifier = match peer_ca_pem {
        Some(ca) => build_webpki_client_verifier(ca, provider.clone())?,
        None => router_verifier.clone(),
    };
    let verifier = Arc::new(RoleCheckingClientVerifier::new(
        router_verifier,
        server_verifier,
    ));
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::Internal(format!("tls protocol versions: {e}")))?
        .with_client_cert_verifier(verifier)
        .with_single_cert(certs, key)
        .map_err(|e| Error::Internal(format!("mTLS server certificate: {e}")))?;
    Ok(Arc::new(config))
}

/// Build a rustls [`rustls::ClientConfig`] that authenticates with a client
/// certificate and verifies the server against `server_ca_pem` (mTLS for the
/// router → server hop).
///
/// # Errors
///
/// Returns an error if any PEM is invalid or rejected by rustls.
pub fn build_internal_client_tls_config(
    client_cert_pem: &str,
    client_key_pem: &str,
    server_ca_pem: &str,
) -> Result<Arc<rustls::ClientConfig>> {
    let client_certs = parse_certs_pem(client_cert_pem)?;
    let client_key = parse_key_pem(client_key_pem)?;
    let ca_certs = parse_certs_pem(server_ca_pem)?;
    let mut roots = rustls::RootCertStore::empty();
    for cert in ca_certs {
        roots
            .add(cert)
            .map_err(|e| Error::Internal(format!("server CA certificate: {e}")))?;
    }
    let provider = Arc::new(ring_crypto_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::Internal(format!("tls protocol versions: {e}")))?
        .with_root_certificates(roots)
        .with_client_auth_cert(client_certs, client_key)
        .map_err(|e| Error::Internal(format!("mTLS client certificate: {e}")))?;
    Ok(Arc::new(config))
}

/// SHA-256 fingerprint of the cached certificate, or `None` before one has been
/// loaded or generated.
#[cfg(test)]
pub(crate) fn cert_fingerprint() -> Option<String> {
    CACHE
        .lock()
        .expect("tls cache poisoned")
        .as_ref()
        .map(|c| c.fingerprint256.clone())
}

/// Clear the in-memory cache. Used in tests to ensure hermetic test isolation.
#[cfg(test)]
pub(crate) fn clear_cert_cache() {
    *CACHE.lock().expect("tls cache poisoned") = None;
}

fn cert_paths(data_dir: &Path) -> (PathBuf, PathBuf) {
    (data_dir.join(CERT_FILENAME), data_dir.join(KEY_FILENAME))
}

/// Result of inspecting the persisted certificate on disk, used by `intentd
/// doctor` (§5.7) to report cert validity without generating a new one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CertStatus {
    /// No cert/key pair persisted yet (generated on first TCP serve).
    Missing,
    /// A valid, in-window certificate; carries its pinned fingerprint.
    Valid { fingerprint: String },
    /// A persisted certificate that is expired or not yet valid.
    Expired,
    /// A persisted certificate (or key) that could not be parsed.
    Unparseable,
}

/// Inspect the persisted certificate under `data_dir` without mutating it
/// (read-only; never generates). Drives the `doctor` cert-validity check.
#[must_use]
pub fn inspect_cert(data_dir: &Path) -> CertStatus {
    let (cert_path, key_path) = cert_paths(data_dir);
    if !cert_path.exists() || !key_path.exists() {
        return CertStatus::Missing;
    }
    let Ok(cert) = std::fs::read_to_string(&cert_path) else {
        return CertStatus::Unparseable;
    };
    let Some(der) = der_from_pem(&cert) else {
        return CertStatus::Unparseable;
    };
    if !is_cert_valid(&der) {
        return CertStatus::Expired;
    }
    CertStatus::Valid {
        fingerprint: compute_fingerprint(&der),
    }
}

/// Compute the colon-separated UPPERCASE hex SHA-256 fingerprint over a DER body.
fn compute_fingerprint(der: &[u8]) -> String {
    Sha256::digest(der)
        .iter()
        .map(|b| format!("{b:02X}"))
        .collect::<Vec<_>>()
        .join(":")
}

/// Extract the first certificate's DER body from a PEM string.
fn der_from_pem(pem: &str) -> Option<Vec<u8>> {
    let mut reader: &[u8] = pem.as_bytes();
    let first = rustls_pemfile::certs(&mut reader).next()?;
    first.ok().map(|der| der.as_ref().to_vec())
}

/// Whether a DER certificate parses and is within its validity window now.
fn is_cert_valid(der: &[u8]) -> bool {
    match X509Certificate::from_der(der) {
        Ok((_, cert)) => cert.validity().is_valid(),
        Err(_) => false,
    }
}

/// Load a valid persisted certificate from disk, or `None` if missing,
/// expired, or unparseable (in which case the caller regenerates).
fn load_existing_cert(data_dir: &Path) -> Option<TlsCertificate> {
    let (cert_path, key_path) = cert_paths(data_dir);
    if !cert_path.exists() || !key_path.exists() {
        return None;
    }
    let cert = std::fs::read_to_string(&cert_path).ok()?;
    let key = std::fs::read_to_string(&key_path).ok()?;
    let der = der_from_pem(&cert)?;
    if !is_cert_valid(&der) {
        tracing::info!("existing TLS certificate expired or unparseable; regenerating");
        return None;
    }
    let fingerprint256 = compute_fingerprint(&der);
    Some(TlsCertificate {
        cert,
        key,
        fingerprint256,
    })
}

/// Collect SAN entries: `localhost`, loopback IPs, and every non-internal IPv4
/// address (skipping virtual/container interfaces).
fn collect_san() -> Vec<String> {
    let mut san = vec![
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "::1".to_string(),
    ];
    if let Ok(ifaces) = if_addrs::get_if_addrs() {
        for iface in ifaces {
            if SKIP_IFACE_PREFIXES
                .iter()
                .any(|p| iface.name.starts_with(p))
            {
                continue;
            }
            if iface.is_loopback() {
                continue;
            }
            if let IpAddr::V4(v4) = iface.ip() {
                let addr = v4.to_string();
                if !san.contains(&addr) {
                    san.push(addr);
                }
            }
        }
    }
    san
}

/// Generate a new self-signed certificate, persist it (cert `0644`, key
/// `0600`), and return it with its fingerprint.
fn generate_new_cert(data_dir: &Path) -> Result<TlsCertificate> {
    let generated = generate_certificate(collect_san())?;
    std::fs::create_dir_all(data_dir).map_err(internal)?;
    let (cert_path, key_path) = cert_paths(data_dir);
    write_with_mode(&cert_path, generated.cert.as_bytes(), 0o644)?;
    write_with_mode(&key_path, generated.key.as_bytes(), 0o600)?;
    Ok(generated)
}

/// Generate a self-signed certificate for `names` in memory, without
/// persisting or caching it. Execution nodes use it for their link listener;
/// head pins its SHA-256 fingerprint.
///
/// # Errors
///
/// Returns an error if certificate generation fails.
pub fn generate_certificate(names: Vec<String>) -> Result<TlsCertificate> {
    let now = OffsetDateTime::now_utc();
    let not_after = now
        .replace_year(now.year() + VALIDITY_YEARS)
        .unwrap_or_else(|_| now + Duration::days(365 * i64::from(VALIDITY_YEARS)));

    let mut params = CertificateParams::new(names).map_err(internal)?;
    params.not_before = now;
    params.not_after = not_after;
    params.is_ca = IsCa::NoCa;
    params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
    ];
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, "Intent Local");
    params.distinguished_name = dn;

    let key_pair = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).map_err(internal)?;
    let cert = params.self_signed(&key_pair).map_err(internal)?;

    let cert_pem = cert.pem();
    let key_pem = key_pair.serialize_pem();
    let fingerprint256 = compute_fingerprint(cert.der().as_ref());

    Ok(TlsCertificate {
        cert: cert_pem,
        key: key_pem,
        fingerprint256,
    })
}

/// Write a file, then enforce its mode (umask-independent) on unix.
fn write_with_mode(path: &Path, contents: &[u8], mode: u32) -> Result<()> {
    std::fs::write(path, contents).map_err(internal)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).map_err(internal)?;
    }
    #[cfg(not(unix))]
    let _ = mode;
    Ok(())
}

fn internal<E: std::fmt::Display>(err: E) -> Error {
    Error::Internal(err.to_string())
}

#[cfg(test)]
mod tests;
