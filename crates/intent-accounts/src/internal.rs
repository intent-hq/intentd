//! The internal listener (A0 §2): endpoints for routers and servers, on a
//! separate port that is never behind the public load balancer.
//!
//! Every connection is mutual TLS. The client certificate must chain to
//! the configured cluster CA and carry exactly one peer role as a URI SAN,
//! [`PEER_ROLE_ROUTER`] or [`PEER_ROLE_SERVER`] (the roles routers and
//! servers already present on the server's internal port). Anything else
//! fails the handshake.
//!
//! | Request | Peers | Answer |
//! |---|---|---|
//! | `GET /internal/v1/revocations?after=<id>&limit=<n>` | router, server | `{revocations}` after the cursor, oldest first (see [`crate::revocations`]) |
//! | `GET /internal/v1/jwks` | router, server | the published signing keys (`{keys}`), as `/.well-known/jwks.json` |
//! | `GET /internal/v1/tenants/{id}/members` | server | `{tenant: {id, status, generation}, members: [{user, role}]}`: who can open the tenant now (org owners and admins as `admin`; disabled accounts left out) |

use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::Full;
use hyper::body::{Body as _, Bytes, Incoming};
use hyper::header::{HeaderValue, CACHE_CONTROL, CONTENT_TYPE};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::WebPkiClientVerifier;
use rustls::{DigitallySignedStruct, DistinguishedName, SignatureScheme};
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use x509_parser::prelude::{FromDer as _, GeneralName, X509Certificate};

use crate::AccountService;

/// The URI SAN of a router's client certificate.
pub const PEER_ROLE_ROUTER: &str = "urn:intent:peer:router";
/// The URI SAN of a server's client certificate.
pub const PEER_ROLE_SERVER: &str = "urn:intent:peer:server";

/// Open internal connections at once.
pub const MAX_CONNECTIONS: usize = 256;
/// TLS handshakes in progress at once. Separate from [`MAX_CONNECTIONS`],
/// so sockets that never finish a handshake cannot hold connection slots.
pub const MAX_HANDSHAKES: usize = 32;
/// How long a TLS handshake may take (in-cluster: milliseconds).
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(3);
/// How long a request head may take, and how long a connection may idle
/// between requests.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// How long shutdown waits for requests in flight.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

type Body = Full<Bytes>;

/// Who is calling, from the client certificate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerRole {
    /// An `intentd-router`.
    Router,
    /// An `intentd-server`.
    Server,
}

/// The peer role of a DER client certificate: exactly one of the role
/// SANs, or `None`.
#[must_use]
pub fn peer_role(der: &[u8]) -> Option<PeerRole> {
    let (_, cert) = X509Certificate::from_der(der).ok()?;
    let san = cert.subject_alternative_name().ok()??;
    let (mut router, mut server) = (false, false);
    for name in &san.value.general_names {
        if let GeneralName::URI(uri) = name {
            router |= *uri == PEER_ROLE_ROUTER;
            server |= *uri == PEER_ROLE_SERVER;
        }
    }
    match (router, server) {
        (true, false) => Some(PeerRole::Router),
        (false, true) => Some(PeerRole::Server),
        _ => None,
    }
}

/// Checks the chain with webpki, then that the leaf carries one role.
#[derive(Debug)]
struct RoleVerifier(Arc<dyn ClientCertVerifier>);

#[derive(Debug)]
struct NoPeerRole;

impl std::fmt::Display for NoPeerRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "an internal client certificate needs exactly one of the URI SANs \
             {PEER_ROLE_ROUTER} and {PEER_ROLE_SERVER}"
        )
    }
}

impl std::error::Error for NoPeerRole {}

impl ClientCertVerifier for RoleVerifier {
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
        if peer_role(end_entity.as_ref()).is_none() {
            return Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::Other(rustls::OtherError(Arc::new(NoPeerRole))),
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

/// The `ring` rustls provider, as `intent_transport::tls::ring_crypto_provider`
/// (copied to keep this binary off the transport stack).
#[must_use]
#[expect(
    deprecated,
    reason = "ring is pinned because aws-lc-sys needs NASM and breaks Windows GNU cross lint"
)]
pub fn ring_crypto_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

/// The internal listener's TLS config: this server's certificate chain and
/// key, and client certificates required from `ca_pem` with a peer role.
///
/// # Errors
/// A malformed PEM, or one rustls refuses. Messages never include a key.
pub fn internal_tls_config(
    cert_pem: &str,
    key_pem: &str,
    ca_pem: &str,
) -> Result<Arc<rustls::ServerConfig>, String> {
    let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_pem.as_bytes())
        .collect::<Result<_, _>>()
        .map_err(|e| format!("internal certificate: {e}"))?;
    if chain.is_empty() {
        return Err("internal certificate: no certificate in the PEM".into());
    }
    let key = PrivateKeyDer::from_pem_slice(key_pem.as_bytes())
        .map_err(|_| "internal key: no private key in the PEM".to_owned())?;
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
        let cert = cert.map_err(|e| format!("internal CA: {e}"))?;
        roots.add(cert).map_err(|e| format!("internal CA: {e}"))?;
    }
    if roots.is_empty() {
        return Err("internal CA: no certificate in the PEM".into());
    }
    let provider = Arc::new(ring_crypto_provider());
    let webpki =
        WebPkiClientVerifier::builder_with_provider(Arc::new(roots), Arc::clone(&provider))
            .build()
            .map_err(|e| format!("internal client verifier: {e}"))?;
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS versions: {e}"))?
        .with_client_cert_verifier(Arc::new(RoleVerifier(webpki)))
        .with_single_cert(chain, key)
        .map_err(|e| format!("internal certificate: {e}"))?;
    Ok(Arc::new(config))
}

/// Serves the internal endpoints on `listener` until `shutdown` resolves,
/// then lets requests in flight finish (up to ten seconds) and closes idle
/// connections before returning.
///
/// The listener sheds rather than queues: a socket that arrives while
/// [`MAX_HANDSHAKES`] handshakes are in progress, or that completes its
/// handshake while [`MAX_CONNECTIONS`] connections are open, is closed at
/// once, so stalled peers never stop it accepting.
pub async fn serve_internal(
    listener: TcpListener,
    tls: Arc<rustls::ServerConfig>,
    service: Arc<AccountService>,
    shutdown: impl Future<Output = ()>,
) {
    let acceptor = tokio_rustls::TlsAcceptor::from(tls);
    let handshakes = Arc::new(Semaphore::new(MAX_HANDSHAKES));
    let connections = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let (stop, stopping) = tokio::sync::watch::channel(false);
    let mut tasks = tokio::task::JoinSet::new();
    tokio::pin!(shutdown);
    loop {
        let stream = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => stream,
                Err(error) => {
                    tracing::warn!(%error, "internal accept failed");
                    // timing-guard: keeps a failing accept from spinning.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            },
            Some(_) = tasks.join_next(), if !tasks.is_empty() => continue,
            () = &mut shutdown => break,
        };
        let Ok(handshake) = Arc::clone(&handshakes).try_acquire_owned() else {
            tracing::debug!("internal handshakes full; closing a new connection");
            continue;
        };
        let (acceptor, service, connections, mut stopping) = (
            acceptor.clone(),
            Arc::clone(&service),
            Arc::clone(&connections),
            stopping.clone(),
        );
        tasks.spawn(async move {
            let accepted = tokio::select! {
                accepted = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)) => accepted,
                () = stopped(&mut stopping) => return,
            };
            drop(handshake);
            let tls = match accepted {
                Ok(Ok(tls)) => tls,
                Ok(Err(error)) => {
                    tracing::debug!(%error, "internal TLS handshake refused");
                    return;
                }
                Err(_) => return,
            };
            let Ok(_slot) = connections.try_acquire_owned() else {
                tracing::debug!("internal connections full; closing a new connection");
                return;
            };
            let Some(role) = tls
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|chain| chain.first())
                .and_then(|leaf| peer_role(leaf.as_ref()))
            else {
                return;
            };
            let handler = hyper::service::service_fn(move |request| {
                let service = Arc::clone(&service);
                async move { Ok::<_, Infallible>(handle_internal(&service, role, request).await) }
            });
            let mut builder = hyper::server::conn::http1::Builder::new();
            builder
                .timer(TokioTimer::new())
                .header_read_timeout(HEADER_READ_TIMEOUT);
            let connection = builder.serve_connection(TokioIo::new(tls), handler);
            tokio::pin!(connection);
            let ended = tokio::select! {
                ended = connection.as_mut() => ended,
                () = stopped(&mut stopping) => {
                    // Finish the request in flight, then close; an idle
                    // connection closes at once.
                    connection.as_mut().graceful_shutdown();
                    connection.await
                }
            };
            if let Err(error) = ended {
                tracing::debug!(%error, "internal connection ended");
            }
        });
    }
    drop(listener);
    stop.send_replace(true);
    let drained = tokio::time::timeout(SHUTDOWN_GRACE, async {
        while tasks.join_next().await.is_some() {}
    })
    .await;
    if drained.is_err() {
        tracing::warn!("internal shutdown grace over; dropping connections still open");
        tasks.shutdown().await;
    }
}

/// Resolves once shutdown starts (or the listener is gone).
async fn stopped(stopping: &mut tokio::sync::watch::Receiver<bool>) {
    // The read guard is dropped here, before the caller's next await.
    let _ = stopping.wait_for(|stop| *stop).await;
}

/// Answers one internal request from a peer with `role`.
pub async fn handle_internal(
    service: &AccountService,
    role: PeerRole,
    request: Request<Incoming>,
) -> Response<Body> {
    let (parts, body) = request.into_parts();
    // Every endpoint is a GET: refuse a body without reading it, so a peer
    // cannot hold the connection (or memory) by streaming one.
    if !body.is_end_stream() {
        let mut response = problem(
            StatusCode::PAYLOAD_TOO_LARGE,
            "these endpoints take no body",
        );
        response
            .headers_mut()
            .insert(hyper::header::CONNECTION, HeaderValue::from_static("close"));
        return response;
    }
    drop(body);
    let path = parts.uri.path();
    let query = parts.uri.query().unwrap_or_default();
    let segments: Vec<&str> = path.strip_prefix('/').unwrap_or("").split('/').collect();
    let answer = match (&parts.method, segments.as_slice()) {
        (&Method::GET, ["internal", "v1", "revocations"]) => revocations(service, query).await,
        (&Method::GET, ["internal", "v1", "jwks"]) => match service.jwks().await {
            Ok(jwks) => json_response(StatusCode::OK, &jwks),
            Err(error) => server_error(&error),
        },
        (&Method::GET, ["internal", "v1", "tenants", tenant, "members"]) => {
            if role == PeerRole::Server {
                members(service, tenant).await
            } else {
                problem(StatusCode::FORBIDDEN, "only servers read tenant members")
            }
        }
        (
            _,
            ["internal", "v1", "revocations" | "jwks"]
            | ["internal", "v1", "tenants", _, "members"],
        ) => {
            let mut response = problem(StatusCode::METHOD_NOT_ALLOWED, "use GET");
            response
                .headers_mut()
                .insert(hyper::header::ALLOW, HeaderValue::from_static("GET"));
            response
        }
        _ => problem(StatusCode::NOT_FOUND, "no such internal endpoint"),
    };
    let mut answer = answer;
    answer
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    answer
}

async fn revocations(service: &AccountService, query: &str) -> Response<Body> {
    let mut after = 0_i64;
    let mut limit = 1000_u32;
    for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
        let parsed = match name.as_ref() {
            "after" => value.parse().map(|v| after = v).is_ok(),
            "limit" => value.parse().map(|v| limit = v).is_ok(),
            _ => true,
        };
        if !parsed {
            return problem(StatusCode::BAD_REQUEST, "after and limit are whole numbers");
        }
    }
    match service.revocations_after(after, limit).await {
        Ok(revocations) => json_response(StatusCode::OK, &json!({ "revocations": revocations })),
        Err(error) => server_error(&error),
    }
}

async fn members(service: &AccountService, tenant: &str) -> Response<Body> {
    match service.internal_tenant_members(tenant).await {
        Ok(Some(members)) => json_response(StatusCode::OK, &members),
        Ok(None) => problem(StatusCode::NOT_FOUND, "no such tenant"),
        Err(error) => server_error(&error),
    }
}

fn json_response(status: StatusCode, value: &impl serde::Serialize) -> Response<Body> {
    let body = serde_json::to_vec(value).unwrap_or_default();
    let mut response = Response::new(Full::new(Bytes::from(body)));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

fn problem(status: StatusCode, message: &str) -> Response<Body> {
    json_response(status, &json!({ "error": message }))
}

fn server_error(error: &crate::AccountError) -> Response<Body> {
    tracing::error!(%error, "internal request failed");
    problem(StatusCode::INTERNAL_SERVER_ERROR, "internal error")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leaf(sans: &[&str]) -> Vec<u8> {
        let mut params = rcgen::CertificateParams::new(vec!["peer".to_owned()]).unwrap();
        for san in sans {
            params
                .subject_alt_names
                .push(rcgen::SanType::URI((*san).try_into().unwrap()));
        }
        let key = rcgen::KeyPair::generate().unwrap();
        params.self_signed(&key).unwrap().der().to_vec()
    }

    #[test]
    fn a_peer_has_exactly_one_role() {
        assert_eq!(
            peer_role(&leaf(&[PEER_ROLE_ROUTER])),
            Some(PeerRole::Router)
        );
        assert_eq!(
            peer_role(&leaf(&[PEER_ROLE_SERVER])),
            Some(PeerRole::Server)
        );
        assert_eq!(peer_role(&leaf(&[])), None);
        assert_eq!(
            peer_role(&leaf(&[PEER_ROLE_ROUTER, PEER_ROLE_SERVER])),
            None
        );
        assert_eq!(peer_role(&leaf(&["urn:intent:peer:other"])), None);
        assert_eq!(peer_role(b"not a certificate"), None);
    }

    #[test]
    fn bad_pem_is_refused_without_quoting_keys() {
        let key = "-----BEGIN PRIVATE KEY-----\nc2VjcmV0\n-----END PRIVATE KEY-----\n";
        let error = internal_tls_config("", key, "").unwrap_err();
        assert!(!error.contains("c2VjcmV0"), "{error}");
        assert!(internal_tls_config("garbage", "garbage", "garbage").is_err());
    }
}
