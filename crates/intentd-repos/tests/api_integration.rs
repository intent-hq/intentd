//! Integration tests for `intentd-repos` internal HTTP/2 mTLS listener,
//! peer-role verification, health/metrics, cross-tenant 404, size/quota
//! refusals, stale fence refusals, busy concurrency limits, and streaming.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use hyper::header::{HeaderName, HeaderValue, CONTENT_TYPE};
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use intent_object_store::TenantId;
use intentd_repos::api::{
    serve_internal_h2, BoxAsyncRead, BoxAsyncWrite, EnsureApiRequest, EnsureApiResponse,
    FetchApiRequest, FetchApiResponse, ImportBundleApiRequest, ImportBundleApiResponse,
    PushToForgeApiRequest, PushToForgeApiResponse, ReceivePackHeader, RefEntry, RefExpectationDto,
    ReposApiState, ReposBackend, SecretToken, UpdateRefsRequest, UploadPackHeader,
    RECEIVE_PACK_HEADER, UPLOAD_PACK_HEADER,
};
use intentd_repos::config::{LimitsConfig, ReposConfig};
use intentd_repos::error::{ApiError, QuotaLimitKind};
use intentd_repos::health::{serve_health, ReadyProbe};
use intentd_repos::metrics::ReposMetrics;
use intentd_repos::tls::{
    repos_tls_config, ring_crypto_provider, PEER_ROLE_REPOS, PEER_ROLE_SERVER,
};
use intentd_test_support::{test_timeout, PausePoint};
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

#[expect(
    clippy::struct_field_names,
    reason = "every field holds a PEM-encoded cert or key for clarity"
)]
struct TestPki {
    ca_pem: String,
    repos_cert_pem: String,
    repos_key_pem: String,
    server_cert_pem: String,
    server_key_pem: String,
    router_cert_pem: String,
    router_key_pem: String,
    dual_role_cert_pem: String,
    dual_role_key_pem: String,
    unlabelled_cert_pem: String,
    unlabelled_key_pem: String,
    other_ca_client_cert_pem: String,
    other_ca_client_key_pem: String,
}

fn generate_pki() -> TestPki {
    let mut ca_params = rcgen::CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = rcgen::Issuer::new(ca_params, ca_key);

    let sign_leaf = |dns: &[&str], uris: &[&str], iss: &rcgen::Issuer<'_, rcgen::KeyPair>| {
        let mut p =
            rcgen::CertificateParams::new(dns.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>())
                .unwrap();
        for u in uris {
            p.subject_alt_names
                .push(rcgen::SanType::URI((*u).try_into().unwrap()));
        }
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = p.signed_by(&key, iss).unwrap();
        (cert.pem(), key.serialize_pem())
    };

    let (repos_cert_pem, repos_key_pem) = sign_leaf(&["localhost"], &[PEER_ROLE_REPOS], &issuer);
    let (server_cert_pem, server_key_pem) = sign_leaf(&["server"], &[PEER_ROLE_SERVER], &issuer);
    let (router_cert_pem, router_key_pem) =
        sign_leaf(&["router"], &["urn:intent:peer:router"], &issuer);
    let (dual_role_cert_pem, dual_role_key_pem) = sign_leaf(
        &["dual"],
        &[PEER_ROLE_SERVER, "urn:intent:peer:router"],
        &issuer,
    );
    let (unlabelled_cert_pem, unlabelled_key_pem) = sign_leaf(&["plain"], &[], &issuer);

    // Separate untrusted CA.
    let mut other_ca_params = rcgen::CertificateParams::new(Vec::new()).unwrap();
    other_ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let other_ca_key = rcgen::KeyPair::generate().unwrap();
    let _other_ca = other_ca_params.self_signed(&other_ca_key).unwrap();
    let other_issuer = rcgen::Issuer::new(other_ca_params, other_ca_key);
    let (other_ca_client_cert_pem, other_ca_client_key_pem) =
        sign_leaf(&["rogue"], &[PEER_ROLE_SERVER], &other_issuer);

    TestPki {
        ca_pem: ca_cert.pem(),
        repos_cert_pem,
        repos_key_pem,
        server_cert_pem,
        server_key_pem,
        router_cert_pem,
        router_key_pem,
        dual_role_cert_pem,
        dual_role_key_pem,
        unlabelled_cert_pem,
        unlabelled_key_pem,
        other_ca_client_cert_pem,
        other_ca_client_key_pem,
    }
}

fn client_tls_config(ca_pem: &str, cert_pem: &str, key_pem: &str) -> Arc<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    for c in CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
        roots.add(c.unwrap()).unwrap();
    }
    let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_pem.as_bytes())
        .collect::<Result<_, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(key_pem.as_bytes()).unwrap();
    let mut cfg = rustls::ClientConfig::builder_with_provider(Arc::new(ring_crypto_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_client_auth_cert(chain, key)
        .unwrap();
    cfg.alpn_protocols = vec![b"h2".to_vec()];
    Arc::new(cfg)
}

async fn connect_h2(
    addr: std::net::SocketAddr,
    tls_cfg: Arc<rustls::ClientConfig>,
) -> Result<hyper::client::conn::http2::SendRequest<Full<Bytes>>, String> {
    let tcp = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("tcp connect: {e}"))?;
    let connector = tokio_rustls::TlsConnector::from(tls_cfg);
    let server_name = ServerName::try_from("localhost").unwrap();
    let tls = connector
        .connect(server_name, tcp)
        .await
        .map_err(|e| format!("tls handshake: {e}"))?;
    let (sender, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tls))
            .await
            .map_err(|e| format!("h2 handshake: {e}"))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(sender)
}

#[derive(Default)]
struct FakeRepo {
    owner_tenant: String,
    refs: BTreeMap<String, String>,
    bytes: i64,
}

struct FakeBackend {
    repos: Mutex<HashMap<String, FakeRepo>>,
    tenant_epoch: Mutex<HashMap<String, i64>>,
    max_repos_per_tenant: u64,
    max_bytes_per_tenant: u64,
    ready: AtomicBool,
    fetch_pause: Mutex<Option<Arc<PausePoint>>>,
}

impl FakeBackend {
    fn new(max_repos_per_tenant: u64, max_bytes_per_tenant: u64) -> Self {
        Self {
            repos: Mutex::new(HashMap::new()),
            tenant_epoch: Mutex::new(HashMap::new()),
            max_repos_per_tenant,
            max_bytes_per_tenant,
            ready: AtomicBool::new(true),
            fetch_pause: Mutex::new(None),
        }
    }

    fn set_epoch(&self, tenant: &str, epoch: i64) {
        self.tenant_epoch
            .lock()
            .unwrap()
            .insert(tenant.to_owned(), epoch);
    }

    fn check_fence(&self, tenant: &str, epoch: i64) -> Result<(), ApiError> {
        let current = self
            .tenant_epoch
            .lock()
            .unwrap()
            .get(tenant)
            .copied()
            .unwrap_or(1);
        if epoch != current {
            return Err(ApiError::Fenced(format!(
                "stale epoch {epoch}, current {current}"
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl ReposBackend for FakeBackend {
    async fn ensure(
        &self,
        tenant: &TenantId,
        req: EnsureApiRequest,
    ) -> Result<EnsureApiResponse, ApiError> {
        self.check_fence(tenant.as_str(), req.tenant_lease_epoch)?;
        let mut repos = self.repos.lock().unwrap();
        let tenant_count = repos
            .values()
            .filter(|r| r.owner_tenant == tenant.as_str())
            .count() as u64;
        if tenant_count >= self.max_repos_per_tenant {
            return Err(ApiError::RepositoryQuota {
                limit: QuotaLimitKind::Count,
                current: tenant_count,
                max: self.max_repos_per_tenant,
            });
        }
        let tenant_bytes: u64 = repos
            .values()
            .filter(|r| r.owner_tenant == tenant.as_str())
            .map(|r| u64::try_from(r.bytes).unwrap_or(0))
            .sum();
        let add_bytes = req.reported_size_bytes.unwrap_or(1024);
        if tenant_bytes.saturating_add(add_bytes) > self.max_bytes_per_tenant {
            return Err(ApiError::RepositoryQuota {
                limit: QuotaLimitKind::Bytes,
                current: tenant_bytes,
                max: self.max_bytes_per_tenant,
            });
        }
        let repo_id = format!("repo-{}", repos.len() + 1);
        repos.insert(
            repo_id.clone(),
            FakeRepo {
                owner_tenant: tenant.as_str().to_owned(),
                refs: BTreeMap::from([(
                    "refs/heads/main".to_owned(),
                    "1111111111111111111111111111111111111111".to_owned(),
                )]),
                bytes: i64::try_from(add_bytes).unwrap_or(1024),
            },
        );
        Ok(EnsureApiResponse {
            repo_id,
            default_branch: Some("main".into()),
            bytes: i64::try_from(add_bytes).unwrap_or(1024),
            created: true,
        })
    }

    async fn import_bundle(
        &self,
        tenant: &TenantId,
        req: ImportBundleApiRequest,
        bundle_path: &Path,
    ) -> Result<ImportBundleApiResponse, ApiError> {
        self.check_fence(tenant.as_str(), req.tenant_lease_epoch)?;
        let bundle_len = std::fs::metadata(bundle_path)
            .map_err(|e| ApiError::Internal(format!("stat bundle: {e}")))?
            .len();
        let mut repos = self.repos.lock().unwrap();
        let repo_id = format!("repo-{}", repos.len() + 1);
        let mut refs = BTreeMap::from([
            (
                format!("refs/heads/{}", req.workspace_branch),
                req.workspace_head_sha.clone(),
            ),
            (
                format!("refs/intent/ws/{}/home/head", req.workspace_id),
                req.workspace_head_sha.clone(),
            ),
        ]);
        if let Some(wip) = req.workspace_wip_commit_sha {
            refs.insert(format!("refs/intent/ws/{}/home/wip", req.workspace_id), wip);
        }
        let refs_updated = refs.len();
        repos.insert(
            repo_id.clone(),
            FakeRepo {
                owner_tenant: tenant.as_str().to_owned(),
                refs,
                bytes: i64::try_from(bundle_len).unwrap_or(0),
            },
        );
        Ok(ImportBundleApiResponse {
            repo_id,
            default_branch: req.default_branch.or(Some(req.workspace_branch)),
            bytes: i64::try_from(bundle_len).unwrap_or(0),
            created: true,
            refs_updated,
            head_sha: req.workspace_head_sha,
        })
    }

    async fn fetch(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        req: FetchApiRequest,
    ) -> Result<FetchApiResponse, ApiError> {
        self.verify_repo_access(tenant, repo_id).await?;
        self.check_fence(tenant.as_str(), req.tenant_lease_epoch)?;
        let pause = self.fetch_pause.lock().unwrap().clone();
        if let Some(pause) = pause {
            pause.pause().await;
        }
        Ok(FetchApiResponse {
            coalesced: false,
            pack_sha: Some("abcdef".into()),
            refs_updated: 1,
        })
    }

    async fn verify_repo_access(&self, tenant: &TenantId, repo_id: &str) -> Result<(), ApiError> {
        let repos = self.repos.lock().unwrap();
        match repos.get(repo_id) {
            Some(r) if r.owner_tenant == tenant.as_str() => Ok(()),
            _ => Err(ApiError::NotFound(format!(
                "repository {repo_id} not found"
            ))),
        }
    }

    async fn upload_pack(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        _req: UploadPackHeader,
        mut stdin: BoxAsyncRead,
        mut stdout: BoxAsyncWrite,
    ) -> Result<(), ApiError> {
        self.verify_repo_access(tenant, repo_id).await?;
        let mut buf = Vec::new();
        stdin.read_to_end(&mut buf).await.unwrap();
        stdout.write_all(b"UPLOAD:").await.unwrap();
        stdout.write_all(&buf).await.unwrap();
        stdout.shutdown().await.unwrap();
        Ok(())
    }

    async fn receive_pack(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        req: ReceivePackHeader,
        mut stdin: BoxAsyncRead,
        mut stdout: BoxAsyncWrite,
    ) -> Result<(), ApiError> {
        self.verify_repo_access(tenant, repo_id).await?;
        self.check_fence(tenant.as_str(), req.tenant_lease_epoch)?;
        let mut buf = Vec::new();
        stdin.read_to_end(&mut buf).await.unwrap();
        stdout.write_all(b"RECEIVE:").await.unwrap();
        stdout.write_all(&buf).await.unwrap();
        stdout.shutdown().await.unwrap();
        Ok(())
    }

    async fn list_refs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<RefEntry>, ApiError> {
        let repos = self.repos.lock().unwrap();
        let Some(repo) = repos
            .get(repo_id)
            .filter(|r| r.owner_tenant == tenant.as_str())
        else {
            return Err(ApiError::NotFound(format!(
                "repository {repo_id} not found"
            )));
        };
        Ok(repo
            .refs
            .iter()
            .filter(|(k, _)| prefix.is_none_or(|p| k.starts_with(p)))
            .map(|(k, v)| RefEntry {
                name: k.clone(),
                target: v.clone(),
            })
            .collect())
    }

    async fn update_refs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        req: UpdateRefsRequest,
    ) -> Result<(), ApiError> {
        self.check_fence(tenant.as_str(), req.tenant_lease_epoch)?;
        let mut repos = self.repos.lock().unwrap();
        let Some(repo) = repos
            .get_mut(repo_id)
            .filter(|r| r.owner_tenant == tenant.as_str())
        else {
            return Err(ApiError::NotFound(format!(
                "repository {repo_id} not found"
            )));
        };
        for u in &req.updates {
            let actual = repo.refs.get(&u.name).cloned();
            let ok = match &u.expected {
                RefExpectationDto::Absent => actual.is_none(),
                RefExpectationDto::Exact(v) => actual.as_deref() == Some(v.as_str()),
                RefExpectationDto::Any => true,
            };
            if !ok {
                return Err(ApiError::RefConflict {
                    name: u.name.clone(),
                    expected: match &u.expected {
                        RefExpectationDto::Exact(v) => Some(v.clone()),
                        RefExpectationDto::Absent | RefExpectationDto::Any => None,
                    },
                    actual,
                });
            }
        }
        for u in req.updates {
            match u.new_target {
                Some(t) => {
                    repo.refs.insert(u.name, t);
                }
                None => {
                    repo.refs.remove(&u.name);
                }
            }
        }
        Ok(())
    }

    async fn push_to_forge(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        req: PushToForgeApiRequest,
    ) -> Result<PushToForgeApiResponse, ApiError> {
        self.verify_repo_access(tenant, repo_id).await?;
        Ok(PushToForgeApiResponse {
            commit_oid: "2222222222222222222222222222222222222222".into(),
            branch: req.branch,
        })
    }

    async fn delete_refs_by_prefix(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: &str,
        tenant_lease_epoch: i64,
    ) -> Result<u64, ApiError> {
        self.check_fence(tenant.as_str(), tenant_lease_epoch)?;
        let mut repos = self.repos.lock().unwrap();
        let Some(repo) = repos
            .get_mut(repo_id)
            .filter(|r| r.owner_tenant == tenant.as_str())
        else {
            return Err(ApiError::NotFound(format!(
                "repository {repo_id} not found"
            )));
        };
        let before = repo.refs.len();
        repo.refs.retain(|k, _| !k.starts_with(prefix));
        Ok((before - repo.refs.len()) as u64)
    }

    async fn ready(&self) -> Result<(), ApiError> {
        if self.ready.load(Ordering::Relaxed) {
            Ok(())
        } else {
            Err(ApiError::RepositoryUnavailable("db down".into()))
        }
    }
}

async fn send_json(
    client: &mut hyper::client::conn::http2::SendRequest<Full<Bytes>>,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let bytes = body
        .map(|v| Bytes::from(serde_json::to_vec(&v).unwrap()))
        .unwrap_or_default();
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(bytes))
        .unwrap();
    let resp = client.send_request(req).await.unwrap();
    let status = resp.status();
    let raw = resp.into_body().collect().await.unwrap().to_bytes();
    let val: Value = serde_json::from_slice(&raw)
        .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&raw) }));
    (status, val)
}

#[test]
fn repos_tls_config_requires_repos_role_on_server_cert() {
    let pki = generate_pki();
    // Valid server cert carrying urn:intent:peer:repos succeeds.
    repos_tls_config(&pki.repos_cert_pem, &pki.repos_key_pem, &pki.ca_pem)
        .expect("valid repos cert");
    // Server cert carrying urn:intent:peer:server instead of repos is refused.
    assert!(repos_tls_config(&pki.server_cert_pem, &pki.server_key_pem, &pki.ca_pem).is_err());
    // Unlabelled server cert is refused.
    assert!(repos_tls_config(
        &pki.unlabelled_cert_pem,
        &pki.unlabelled_key_pem,
        &pki.ca_pem
    )
    .is_err());
}

#[test]
fn secret_token_debug_is_redacted() {
    let token = SecretToken::new("ghp_super_secret_token_value");
    let rendered = format!("{token:?}");
    assert_eq!(rendered, "<redacted>");
    assert!(!rendered.contains("ghp_super_secret_token_value"));
}

#[test]
fn config_parses_helm_env_and_sts_role() {
    let env: HashMap<&str, &str> = HashMap::from([
        ("INTENTD_POSTGRES_URL", "postgres://user:pass@localhost/db"),
        ("INTENTD_REPOS_LISTEN", "127.0.0.1:8444"),
        ("INTENTD_REPOS_HEALTH_LISTEN", "127.0.0.1:8081"),
        ("INTENTD_REPOS_TLS_CERT", "/etc/intentd/mtls/tls.crt"),
        ("INTENTD_REPOS_TLS_KEY", "/etc/intentd/mtls/tls.key"),
        ("INTENTD_REPOS_TLS_CA", "/etc/intentd/mtls/ca.crt"),
        ("INTENTD_REPOS_CACHE_DIR", "/var/cache/intentd-repos"),
        ("INTENTD_REPOS_S3_BUCKET", "intent-staging-objects"),
        ("INTENTD_REPOS_S3_REGION", "us-east-2"),
        (
            "INTENTD_REPOS_TENANT_ROLE_ARN",
            "arn:aws:iam::123456789012:role/repos-tenant",
        ),
        (
            "INTENTD_REPOS_KMS_KEY_ARN",
            "arn:aws:kms:us-east-2:123456789012:key/test",
        ),
    ]);
    let cfg = ReposConfig::from_env(|k| env.get(k).map(|v| (*v).to_owned())).unwrap();
    assert_eq!(cfg.listen.port(), 8444);
    assert_eq!(cfg.health_listen.port(), 8081);
    let dbg = format!("{cfg:?}");
    assert!(
        !dbg.contains("user:pass"),
        "postgres_url must be redacted in Debug"
    );
    match &cfg.storage {
        intentd_repos::config::StorageConfig::S3 {
            config,
            kms_key_arn,
        } => {
            assert_eq!(config.bucket, "intent-staging-objects");
            assert_eq!(config.region.as_deref(), Some("us-east-2"));
            let role = config.tenant_role.as_ref().expect("STS tenant role");
            assert_eq!(role.role_arn, "arn:aws:iam::123456789012:role/repos-tenant");
            assert_eq!(role.session_name_prefix, "intentd-repos");
            assert_eq!(
                kms_key_arn.as_deref(),
                Some("arn:aws:kms:us-east-2:123456789012:key/test")
            );
        }
        intentd_repos::config::StorageConfig::Fs { .. } => {
            panic!("expected S3 storage config, got Fs")
        }
    }
}

#[tokio::test]
async fn wrong_peer_role_is_refused_and_server_role_succeeds() {
    let pki = generate_pki();
    let tls = repos_tls_config(&pki.repos_cert_pem, &pki.repos_key_pem, &pki.ca_pem).unwrap();
    let backend = Arc::new(FakeBackend::new(100, 1024 * 1024));
    let metrics = Arc::new(ReposMetrics::new());
    let state = Arc::new(ReposApiState::new(
        backend,
        LimitsConfig::default(),
        Arc::clone(&metrics),
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let server_task = tokio::spawn(serve_internal_h2(listener, tls, state, async move {
        let _ = stop_rx.wait_for(|v| *v).await;
    }));

    // Router cert, repos cert, dual-role cert, unlabelled cert, and rogue-CA cert MUST all fail.
    for (label, cert, key) in [
        ("router", &pki.router_cert_pem, &pki.router_key_pem),
        ("repos", &pki.repos_cert_pem, &pki.repos_key_pem),
        ("dual-role", &pki.dual_role_cert_pem, &pki.dual_role_key_pem),
        (
            "unlabelled",
            &pki.unlabelled_cert_pem,
            &pki.unlabelled_key_pem,
        ),
        (
            "untrusted-ca",
            &pki.other_ca_client_cert_pem,
            &pki.other_ca_client_key_pem,
        ),
    ] {
        let cfg = client_tls_config(&pki.ca_pem, cert, key);
        // Under TLS 1.3 the client may finish handshake and receive the server's
        // certificate_required/bad_certificate alert on the first read/HTTP2 frame.
        let outcome = tokio::time::timeout(test_timeout(Duration::from_secs(5)), async {
            match connect_h2(addr, cfg).await {
                Err(_) => false,
                Ok(mut sender) => {
                    let req = Request::builder()
                        .method(Method::GET)
                        .uri("/v1/tenants/tenant-a/repos/r1/refs")
                        .body(Full::new(Bytes::new()))
                        .unwrap();
                    sender.send_request(req).await.is_ok()
                }
            }
        })
        .await
        .expect("handshake/request did not hang");
        assert!(!outcome, "client with {label} cert must be refused");
    }

    // Server cert (`urn:intent:peer:server`) succeeds over HTTP/2.
    let server_cfg = client_tls_config(&pki.ca_pem, &pki.server_cert_pem, &pki.server_key_pem);
    let mut client = connect_h2(addr, server_cfg)
        .await
        .expect("server peer must connect over HTTP/2");
    let (status, _) = send_json(
        &mut client,
        Method::GET,
        "/v1/tenants/tenant-a/repos/missing/refs",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        metrics.tls_handshakes_rejected.load(Ordering::Relaxed) >= 5,
        "rejected handshakes must be counted in metrics"
    );

    stop_tx.send_replace(true);
    let _ = server_task.await;
}

#[tokio::test]
async fn cross_tenant_404_size_quota_fence_and_streaming() {
    let pki = generate_pki();
    let tls = repos_tls_config(&pki.repos_cert_pem, &pki.repos_key_pem, &pki.ca_pem).unwrap();
    let backend = Arc::new(FakeBackend::new(2, 10_000));
    backend.set_epoch("tenant-a", 7);
    backend.set_epoch("tenant-b", 3);

    let limits = LimitsConfig {
        max_repo_bytes: 5_000,
        max_tenant_bytes: 10_000,
        max_repos_per_tenant: 2,
        ..LimitsConfig::default()
    };
    let metrics = Arc::new(ReposMetrics::new());
    let state = Arc::new(ReposApiState::new(
        Arc::clone(&backend) as Arc<dyn ReposBackend>,
        limits,
        Arc::clone(&metrics),
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let server_task = tokio::spawn(serve_internal_h2(listener, tls, state, async move {
        let _ = stop_rx.wait_for(|v| *v).await;
    }));

    let client_cfg = client_tls_config(&pki.ca_pem, &pki.server_cert_pem, &pki.server_key_pem);
    let mut client = connect_h2(addr, client_cfg).await.unwrap();

    // 1. Disallowed clone URL -> cloud-managed (403).
    for bad_url in [
        "http://github.com/org/repo.git",
        "https://user:pass@github.com/org/repo.git",
        "https://github.com:8444/org/repo.git",
        "https://127.0.0.1/org/repo.git",
        "https://[::ffff:127.0.0.1]/org/repo.git",
        "https://169.254.169.254/latest/meta-data",
        "https://gitlab.com/org/repo.git",
    ] {
        let (st, body) = send_json(
            &mut client,
            Method::POST,
            "/v1/tenants/tenant-a/repos:ensure",
            Some(json!({
                "provider": "github",
                "host": "github.com",
                "owner": "org",
                "name": "repo",
                "hubKey": "gh:org/repo",
                "remoteUrl": bad_url,
                "tenantLeaseEpoch": 7
            })),
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN, "bad URL {bad_url}");
        assert_eq!(body["data"]["code"], "cloud-managed");
    }

    // 2. Repository size > max_repo_bytes -> repository-too-large (413).
    let (st, body) = send_json(
        &mut client,
        Method::POST,
        "/v1/tenants/tenant-a/repos:ensure",
        Some(json!({
            "provider": "github",
            "host": "github.com",
            "owner": "org",
            "name": "huge",
            "hubKey": "gh:org/huge",
            "remoteUrl": "https://github.com/org/huge.git",
            "reportedSizeBytes": 9_999,
            "tenantLeaseEpoch": 7
        })),
    )
    .await;
    assert_eq!(st, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(body["data"]["code"], "repository-too-large");
    assert_eq!(body["data"]["sizeBytes"], 9_999);
    assert_eq!(body["data"]["limitBytes"], 5_000);

    // 3. Ensure valid repo for tenant-a.
    let (st, ensured) = send_json(
        &mut client,
        Method::POST,
        "/v1/tenants/tenant-a/repos:ensure",
        Some(json!({
            "provider": "github",
            "host": "github.com",
            "owner": "org",
            "name": "app",
            "hubKey": "gh:org/app",
            "remoteUrl": "https://github.com/org/app.git",
            "reportedSizeBytes": 4_000,
            "tenantLeaseEpoch": 7
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let repo_id = ensured["repoId"].as_str().unwrap().to_owned();

    // 4. Cross-tenant access to tenant-a's repo MUST return 404 on every endpoint.
    let (st, _) = send_json(
        &mut client,
        Method::GET,
        &format!("/v1/tenants/tenant-b/repos/{repo_id}/refs"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, _) = send_json(
        &mut client,
        Method::POST,
        &format!("/v1/tenants/tenant-b/repos/{repo_id}/refs:update"),
        Some(json!({ "tenantLeaseEpoch": 3, "updates": [] })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, _) = send_json(
        &mut client,
        Method::POST,
        &format!("/v1/tenants/tenant-b/repos/{repo_id}:fetch"),
        Some(json!({ "refspecs": [], "tenantLeaseEpoch": 3 })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, _) = send_json(
        &mut client,
        Method::POST,
        &format!("/v1/tenants/tenant-b/repos/{repo_id}:pushToForge"),
        Some(json!({
            "branch": "feat",
            "fromRefOrCommit": "refs/heads/main",
            "expectedRemoteHead": { "kind": "any" }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, _) = send_json(
        &mut client,
        Method::DELETE,
        &format!(
            "/v1/tenants/tenant-b/repos/{repo_id}/refs?prefix=refs/intent/&tenantLeaseEpoch=3"
        ),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Cross-tenant streaming uploadPack returns 404 before streaming.
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("/v1/tenants/tenant-b/repos/{repo_id}:uploadPack"))
        .header(
            HeaderName::from_static(UPLOAD_PACK_HEADER),
            HeaderValue::from_static(r#"{"visiblePrefixes":["refs/heads/"]}"#),
        )
        .body(Full::new(Bytes::from_static(b"hello")))
        .unwrap();
    let resp = client.send_request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // 5. Stale fence refused (409 fenced) on refs:update and DELETE refs.
    let (st, body) = send_json(
        &mut client,
        Method::POST,
        &format!("/v1/tenants/tenant-a/repos/{repo_id}/refs:update"),
        Some(json!({
            "tenantLeaseEpoch": 6,
            "updates": [{
                "name": "refs/intent/ws/w1/home/head",
                "expected": { "kind": "absent" },
                "new": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    assert_eq!(body["data"]["code"], "fenced");

    let (st, body) = send_json(
        &mut client,
        Method::DELETE,
        &format!(
            "/v1/tenants/tenant-a/repos/{repo_id}/refs?prefix=refs/intent/&tenantLeaseEpoch=6"
        ),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    assert_eq!(body["data"]["code"], "fenced");

    // 6. Valid fence ref update, list, delete.
    let (st, _) = send_json(
        &mut client,
        Method::POST,
        &format!("/v1/tenants/tenant-a/repos/{repo_id}/refs:update"),
        Some(json!({
            "tenantLeaseEpoch": 7,
            "updates": [{
                "name": "refs/intent/ws/w1/home/head",
                "expected": { "kind": "absent" },
                "new": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, refs_body) = send_json(
        &mut client,
        Method::GET,
        &format!("/v1/tenants/tenant-a/repos/{repo_id}/refs?prefix=refs/intent/ws/w1/"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(refs_body["refs"].as_array().unwrap().len(), 1);

    let (st, del_body) = send_json(
        &mut client,
        Method::DELETE,
        &format!(
            "/v1/tenants/tenant-a/repos/{repo_id}/refs?prefix=refs/intent/ws/w1/&tenantLeaseEpoch=7"
        ),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(del_body["deleted"], 1);

    // 7. Quota refusal: add a 2nd repo (succeeds), 3rd repo hits count quota (403 repository-quota).
    let (st, _) = send_json(
        &mut client,
        Method::POST,
        "/v1/tenants/tenant-a/repos:ensure",
        Some(json!({
            "provider": "github",
            "host": "github.com",
            "owner": "org",
            "name": "app2",
            "hubKey": "gh:org/app2",
            "remoteUrl": "https://github.com/org/app2.git",
            "reportedSizeBytes": 4_000,
            "tenantLeaseEpoch": 7
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, body) = send_json(
        &mut client,
        Method::POST,
        "/v1/tenants/tenant-a/repos:ensure",
        Some(json!({
            "provider": "github",
            "host": "github.com",
            "owner": "org",
            "name": "app3",
            "hubKey": "gh:org/app3",
            "remoteUrl": "https://github.com/org/app3.git",
            "reportedSizeBytes": 1_000,
            "tenantLeaseEpoch": 7
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(body["data"]["code"], "repository-quota");
    assert_eq!(body["data"]["limit"], "count");

    // 8. HTTP/2 streaming uploadPack & receivePack round-trip.
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("/v1/tenants/tenant-a/repos/{repo_id}:uploadPack"))
        .header(
            HeaderName::from_static(UPLOAD_PACK_HEADER),
            HeaderValue::from_static(r#"{"visiblePrefixes":["refs/heads/"]}"#),
        )
        .body(Full::new(Bytes::from_static(b"git-upload-payload")))
        .unwrap();
    let resp = client.send_request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"UPLOAD:git-upload-payload");

    let recv_header = serde_json::to_string(&ReceivePackHeader {
        tenant_lease_epoch: 7,
        policy: intentd_repos::api::ReceiveRefPolicyDto {
            prefix: "refs/intent/ws/w1/home/".into(),
            allow: intentd_repos::api::ReceiveRefAllowDto::Standard,
            pin_rewritten: true,
            max_receive_bytes: 1024 * 1024,
        },
    })
    .unwrap();
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("/v1/tenants/tenant-a/repos/{repo_id}:receivePack"))
        .header(
            HeaderName::from_static(RECEIVE_PACK_HEADER),
            HeaderValue::from_str(&recv_header).unwrap(),
        )
        .body(Full::new(Bytes::from_static(b"git-receive-payload")))
        .unwrap();
    let resp = client.send_request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"RECEIVE:git-receive-payload");

    // 9. Invalid receivePack policy prefix is rejected with 400 JSON before streaming.
    let bad_prefix_header = serde_json::to_string(&ReceivePackHeader {
        tenant_lease_epoch: 7,
        policy: intentd_repos::api::ReceiveRefPolicyDto {
            prefix: "refs/heads/".into(),
            allow: intentd_repos::api::ReceiveRefAllowDto::Standard,
            pin_rewritten: false,
            max_receive_bytes: 1024 * 1024,
        },
    })
    .unwrap();
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("/v1/tenants/tenant-a/repos/{repo_id}:receivePack"))
        .header(
            HeaderName::from_static(RECEIVE_PACK_HEADER),
            HeaderValue::from_str(&bad_prefix_header).unwrap(),
        )
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = client.send_request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // 10. Streaming backend error (stale fence in receivePack) resets the HTTP/2 stream
    //     rather than delivering a silent 200 OK EOF.
    let stale_recv_header = serde_json::to_string(&ReceivePackHeader {
        tenant_lease_epoch: 6,
        policy: intentd_repos::api::ReceiveRefPolicyDto {
            prefix: "refs/intent/ws/w1/home/".into(),
            allow: intentd_repos::api::ReceiveRefAllowDto::Standard,
            pin_rewritten: false,
            max_receive_bytes: 1024 * 1024,
        },
    })
    .unwrap();
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("/v1/tenants/tenant-a/repos/{repo_id}:receivePack"))
        .header(
            HeaderName::from_static(RECEIVE_PACK_HEADER),
            HeaderValue::from_str(&stale_recv_header).unwrap(),
        )
        .body(Full::new(Bytes::from_static(b"payload")))
        .unwrap();
    let resp = client.send_request(req).await.unwrap();
    let collect_res = resp.into_body().collect().await;
    assert!(
        collect_res.is_err(),
        "failed streaming receivePack must abort the HTTP/2 stream, not return clean EOF"
    );

    stop_tx.send_replace(true);
    let _ = server_task.await;
}

#[tokio::test]
async fn busy_limit_refuses_excess_concurrent_ops_per_tenant() {
    let pki = generate_pki();
    let tls = repos_tls_config(&pki.repos_cert_pem, &pki.repos_key_pem, &pki.ca_pem).unwrap();
    let backend = Arc::new(FakeBackend::new(100, 1024 * 1024));
    backend.set_epoch("tenant-a", 1);
    backend.set_epoch("tenant-b", 1);

    let limits = LimitsConfig {
        max_concurrent_per_tenant: 1,
        busy_wait: Duration::from_millis(80),
        ..LimitsConfig::default()
    };
    let metrics = Arc::new(ReposMetrics::new());
    let state = Arc::new(ReposApiState::new(
        Arc::clone(&backend) as Arc<dyn ReposBackend>,
        limits,
        Arc::clone(&metrics),
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let server_task = tokio::spawn(serve_internal_h2(listener, tls, state, async move {
        let _ = stop_rx.wait_for(|v| *v).await;
    }));

    let client_cfg = client_tls_config(&pki.ca_pem, &pki.server_cert_pem, &pki.server_key_pem);
    let mut client = connect_h2(addr, client_cfg).await.unwrap();

    // Create one repo for tenant-a and one for tenant-b.
    let (_, a_repo) = send_json(
        &mut client,
        Method::POST,
        "/v1/tenants/tenant-a/repos:ensure",
        Some(json!({
            "provider": "github",
            "host": "github.com",
            "owner": "org",
            "name": "a",
            "hubKey": "gh:org/a",
            "remoteUrl": "https://github.com/org/a.git",
            "tenantLeaseEpoch": 1
        })),
    )
    .await;
    let a_id = a_repo["repoId"].as_str().unwrap().to_owned();

    let (_, b_repo) = send_json(
        &mut client,
        Method::POST,
        "/v1/tenants/tenant-b/repos:ensure",
        Some(json!({
            "provider": "github",
            "host": "github.com",
            "owner": "org",
            "name": "b",
            "hubKey": "gh:org/b",
            "remoteUrl": "https://github.com/org/b.git",
            "tenantLeaseEpoch": 1
        })),
    )
    .await;
    let b_id = b_repo["repoId"].as_str().unwrap().to_owned();

    // Pause tenant-a's first fetch so it holds the single concurrency slot.
    let pause = PausePoint::new("busy-fetch");
    *backend.fetch_pause.lock().unwrap() = Some(Arc::clone(&pause));

    let mut c1 = client.clone();
    let a_id_clone = a_id.clone();
    let mut first_fetch = tokio::spawn(async move {
        send_json(
            &mut c1,
            Method::POST,
            &format!("/v1/tenants/tenant-a/repos/{a_id_clone}:fetch"),
            Some(json!({ "refspecs": [], "tenantLeaseEpoch": 1 })),
        )
        .await
    });

    pause.reached(&mut first_fetch).await;

    // Second concurrent fetch for tenant-a must fail with 429 repository-busy.
    let (st, body) = send_json(
        &mut client,
        Method::POST,
        &format!("/v1/tenants/tenant-a/repos/{a_id}:fetch"),
        Some(json!({ "refspecs": [], "tenantLeaseEpoch": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(body["data"]["code"], "repository-busy");
    assert_eq!(body["data"]["retryable"], true);
    assert_eq!(body["data"]["limit"], 1);
    assert!(metrics.busy_rejections.load(Ordering::Relaxed) >= 1);

    // Unpause for tenant-b check: clear pause and verify tenant-b isn't blocked by tenant-a.
    *backend.fetch_pause.lock().unwrap() = None;
    let (st_b, _) = send_json(
        &mut client,
        Method::POST,
        &format!("/v1/tenants/tenant-b/repos/{b_id}:fetch"),
        Some(json!({ "refspecs": [], "tenantLeaseEpoch": 1 })),
    )
    .await;
    assert_eq!(st_b, StatusCode::OK);

    // Release tenant-a's first fetch and verify it finishes cleanly.
    pause.release();
    let (st_first, _) = first_fetch.await.unwrap();
    assert_eq!(st_first, StatusCode::OK);

    stop_tx.send_replace(true);
    let _ = server_task.await;
}

#[tokio::test]
async fn health_ready_and_metrics_endpoints() {
    let backend = Arc::new(FakeBackend::new(100, 1024 * 1024));
    let metrics = Arc::new(ReposMetrics::new());
    metrics.record_status(200);
    metrics.record_busy();

    let ready_backend = Arc::clone(&backend);
    let ready: ReadyProbe = Arc::new(move || {
        let b = Arc::clone(&ready_backend);
        Box::pin(async move { b.ready().await.is_ok() })
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(serve_health(
        listener,
        ready,
        Arc::clone(&metrics),
        async move {
            let _ = stop_rx.wait_for(|v| *v).await;
        },
    ));

    let get = |path: &'static str| async move {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let req = Request::builder()
            .method(Method::GET)
            .uri(path)
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = sender.send_request(req).await.unwrap();
        let status = resp.status();
        let body = String::from_utf8(
            resp.into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        (status, body)
    };

    assert_eq!(get("/health").await.0, StatusCode::OK);
    assert_eq!(get("/ready").await.0, StatusCode::OK);

    backend.ready.store(false, Ordering::Relaxed);
    assert_eq!(get("/ready").await.0, StatusCode::SERVICE_UNAVAILABLE);

    let (st, prom) = get("/metrics").await;
    assert_eq!(st, StatusCode::OK);
    assert!(prom.contains("intentd_repos_requests_total{class=\"2xx\"} 1"));
    assert!(prom.contains("intentd_repos_busy_rejections_total 1"));

    stop_tx.send_replace(true);
    let _ = task.await;
}

async fn send_framed_import_bundle(
    client: &mut hyper::client::conn::http2::SendRequest<Full<Bytes>>,
    tenant: &str,
    body: Bytes,
) -> (StatusCode, Value) {
    let uri = format!("https://localhost/v1/tenants/{tenant}/repos:importBundle");
    let req = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header(
            CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        )
        .body(Full::new(body))
        .unwrap();
    let resp = client.send_request(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let val: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

#[tokio::test]
async fn import_bundle_endpoint_parses_framing_enforces_size_limit_and_fencing() {
    let pki = generate_pki();
    let tls = repos_tls_config(&pki.repos_cert_pem, &pki.repos_key_pem, &pki.ca_pem).unwrap();
    let backend = Arc::new(FakeBackend::new(100, 1024 * 1024));
    let limits = LimitsConfig {
        max_repo_bytes: 64,
        ..LimitsConfig::default()
    };
    let state = Arc::new(ReposApiState::new(
        Arc::clone(&backend) as Arc<dyn ReposBackend>,
        limits,
        Arc::new(ReposMetrics::new()),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let server_task = tokio::spawn(serve_internal_h2(listener, tls, state, async move {
        let _ = stop_rx.wait_for(|v| *v).await;
    }));

    let client_cfg = client_tls_config(&pki.ca_pem, &pki.server_cert_pem, &pki.server_key_pem);
    let mut client = connect_h2(addr, client_cfg).await.unwrap();

    let build_framed = |meta: &Value, bundle_bytes: &[u8]| -> Bytes {
        let meta_bytes = serde_json::to_vec(meta).unwrap();
        let len = u32::try_from(meta_bytes.len()).unwrap().to_be_bytes();
        let mut out = Vec::with_capacity(4 + meta_bytes.len() + bundle_bytes.len());
        out.extend_from_slice(&len);
        out.extend_from_slice(&meta_bytes);
        out.extend_from_slice(bundle_bytes);
        Bytes::from(out)
    };

    let meta = json!({
        "provider": "github",
        "host": "github.com",
        "owner": "acme",
        "name": "demo",
        "hubKey": "github.com/acme/demo",
        "remoteUrl": "https://github.com/acme/demo.git",
        "defaultBranch": "main",
        "workspaceId": "ws-1",
        "workspaceBranch": "feat/demo",
        "workspaceHeadSha": "1111111111111111111111111111111111111111",
        "tenantLeaseEpoch": 1,
    });

    // Happy path: framed metadata + bundle payload succeeds and writes refs.
    let (st, resp) =
        send_framed_import_bundle(&mut client, "tenant-a", build_framed(&meta, b"bundle-data"))
            .await;
    assert_eq!(st, StatusCode::OK, "expected 200, got {resp}");
    assert_eq!(resp["created"], true);
    assert_eq!(resp["bytes"], 11);
    assert_eq!(resp["headSha"], "1111111111111111111111111111111111111111");

    // Payload larger than max_repo_bytes (64) is rejected with 413 repository-too-large.
    let oversized = vec![b'x'; 65];
    let (st, resp) =
        send_framed_import_bundle(&mut client, "tenant-a", build_framed(&meta, &oversized)).await;
    assert_eq!(
        st,
        StatusCode::PAYLOAD_TOO_LARGE,
        "expected 413, got {resp}"
    );
    assert_eq!(resp["error"], "repository-too-large");

    // Stale lease epoch is rejected with 409 fenced.
    backend.set_epoch("tenant-a", 2);
    let (st, resp) =
        send_framed_import_bundle(&mut client, "tenant-a", build_framed(&meta, b"ok")).await;
    assert_eq!(st, StatusCode::CONFLICT, "expected 409, got {resp}");
    assert_eq!(resp["error"], "fenced");

    // Empty bundle body is rejected with 400 invalid-input.
    let (st, resp) =
        send_framed_import_bundle(&mut client, "tenant-a", build_framed(&meta, b"")).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "expected 400, got {resp}");
    assert_eq!(resp["error"], "invalid-input");

    // Disallowed forge host (not in allowed_forge_hosts) is rejected with 403 cloud-managed.
    let mut bad_host = meta.clone();
    bad_host["remoteUrl"] = json!("https://evil.example/acme/demo.git");
    let (st, resp) =
        send_framed_import_bundle(&mut client, "tenant-a", build_framed(&bad_host, b"ok")).await;
    assert_eq!(st, StatusCode::FORBIDDEN, "expected 403, got {resp}");
    assert_eq!(resp["error"], "cloud-managed");

    // Embedded credentials in remoteUrl are rejected with 403 cloud-managed.
    let mut cred_url = meta.clone();
    cred_url["remoteUrl"] = json!("https://user:secret@github.com/acme/demo.git");
    let (st, resp) =
        send_framed_import_bundle(&mut client, "tenant-a", build_framed(&cred_url, b"ok")).await;
    assert_eq!(st, StatusCode::FORBIDDEN, "expected 403, got {resp}");
    assert_eq!(resp["error"], "cloud-managed");

    // Local-only transfer (empty remoteUrl) is allowed through URL validation.
    let mut local_only = meta.clone();
    local_only["remoteUrl"] = json!("");
    local_only["tenantLeaseEpoch"] = json!(2);
    let (st, resp) =
        send_framed_import_bundle(&mut client, "tenant-a", build_framed(&local_only, b"ok")).await;
    assert_eq!(st, StatusCode::OK, "expected 200, got {resp}");

    stop_tx.send_replace(true);
    let _ = server_task.await;
}
