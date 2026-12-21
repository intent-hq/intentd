//! End-to-end Postgres integration test for `intentd-repos`: drives the real
//! HTTP/2 mTLS listener backed by [`EngineBackend<PostgresRefStore>`] and
//! [`RepoEngine`] against a live Postgres database.

#![cfg(feature = "postgres")]

use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use hyper::header::CONTENT_TYPE;
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use intent_object_store::FsObjectStore;
use intent_repo_engine::{EngineConfig, PostgresRefStore, RepoEngine};
use intent_store::postgres::{
    connect_with, migrate, PoolSettings, PostgresOptions, RepositoryStore, TenantId as PgTenantId,
};
use intent_store::{OrchestratorOnly, Store};
use intentd_repos::api::{serve_internal_h2, ReposApiState, ReposBackend};
use intentd_repos::backend::{BackendReadyCheck, EngineBackend};
use intentd_repos::config::LimitsConfig;
use intentd_repos::error::ApiError;
use intentd_repos::health::{serve_health, ReadyProbe};
use intentd_repos::metrics::ReposMetrics;
use intentd_repos::tls::{
    repos_tls_config, ring_crypto_provider, PEER_ROLE_REPOS, PEER_ROLE_SERVER,
};
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};

#[track_caller]
fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn create_bare_repo_with_commit(root: &Path) -> (std::path::PathBuf, String) {
    let bare = root.join("origin.git");
    std::fs::create_dir_all(&bare).unwrap();
    git(&bare, &["init", "--bare", "--initial-branch=main"]);

    let work = root.join("work");
    std::fs::create_dir_all(&work).unwrap();
    git(&work, &["init", "--initial-branch=main"]);
    std::fs::write(work.join("README.md"), "hello intentd-repos\n").unwrap();
    git(&work, &["add", "README.md"]);
    git(&work, &["commit", "-m", "initial"]);
    let sha = git(&work, &["rev-parse", "HEAD"]);
    git(
        &work,
        &[
            "remote",
            "add",
            "origin",
            bare.to_str().expect("utf-8 path"),
        ],
    );
    git(&work, &["push", "origin", "main"]);
    (bare, sha)
}

fn generate_mtls_certs() -> (String, String, String, String, String) {
    let mut ca_params = rcgen::CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = rcgen::Issuer::new(ca_params, ca_key);

    let mut repos_p = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    repos_p
        .subject_alt_names
        .push(rcgen::SanType::URI(PEER_ROLE_REPOS.try_into().unwrap()));
    let repos_key = rcgen::KeyPair::generate().unwrap();
    let repos_cert = repos_p.signed_by(&repos_key, &issuer).unwrap();

    let mut srv_p = rcgen::CertificateParams::new(vec!["server".to_owned()]).unwrap();
    srv_p
        .subject_alt_names
        .push(rcgen::SanType::URI(PEER_ROLE_SERVER.try_into().unwrap()));
    let srv_key = rcgen::KeyPair::generate().unwrap();
    let srv_cert = srv_p.signed_by(&srv_key, &issuer).unwrap();

    (
        ca_cert.pem(),
        repos_cert.pem(),
        repos_key.serialize_pem(),
        srv_cert.pem(),
        srv_key.serialize_pem(),
    )
}

async fn connect_h2_client(
    addr: std::net::SocketAddr,
    ca_pem: &str,
    cert_pem: &str,
    key_pem: &str,
) -> hyper::client::conn::http2::SendRequest<Full<Bytes>> {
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

    let tcp = TcpStream::connect(addr).await.unwrap();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(cfg));
    let tls = connector
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    let (sender, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tls))
            .await
            .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    sender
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

#[tokio::test]
async fn intentd_repos_e2e_against_real_postgres() {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").is_err(),
            "INTENT_STORE_REQUIRE_PG is set but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping intentd_repos postgres_e2e: INTENT_STORE_TEST_PG_URL not set");
        return;
    };

    let pool = connect_with(&url, PoolSettings::new(8))
        .await
        .expect("connect to test Postgres");
    migrate(&pool).await.expect("migrate Postgres schema");

    let tenant_a = format!("t-repos-a-{}", uuid::Uuid::new_v4().simple());
    let tenant_b = format!("t-repos-b-{}", uuid::Uuid::new_v4().simple());
    let pg_tenant_a = PgTenantId::new(&tenant_a).unwrap();

    // Acquire a real tenant lease for tenant_a.
    let (_store_a, epoch_a) = {
        let (store, lease) = Store::open_postgres_owned(
            pool.clone(),
            pg_tenant_a,
            PostgresOptions::default(),
            "repos-e2e-holder",
            Duration::from_secs(60),
            OrchestratorOnly::for_tests(),
        )
        .await
        .expect("open owned tenant store");
        (store, lease.epoch)
    };

    let tmp = tempfile::tempdir().unwrap();
    let (bare_repo, head_sha) = create_bare_repo_with_commit(tmp.path());
    let cache_dir = tmp.path().join("cache");
    let obj_dir = tmp.path().join("objects");
    std::fs::create_dir_all(&cache_dir).unwrap();
    std::fs::create_dir_all(&obj_dir).unwrap();

    let repo_store = RepositoryStore::new(pool.clone());
    let ping_store = repo_store.clone();
    let ready_check: BackendReadyCheck = Arc::new(move || {
        let s = ping_store.clone();
        Box::pin(async move {
            s.ping()
                .await
                .map_err(|e| ApiError::RepositoryUnavailable(e.to_string()))
        })
    });

    let mut engine_cfg = EngineConfig::new(cache_dir, tmp.path().join("unused-pre-receive"));
    engine_cfg.allow_file_protocol_for_tests = true;
    let engine =
        Arc::new(RepoEngine::new(Arc::new(PostgresRefStore::new(repo_store)), engine_cfg).unwrap());
    let object_store = Arc::new(FsObjectStore::new(obj_dir));
    let backend: Arc<dyn ReposBackend> = Arc::new(EngineBackend::new(
        engine,
        object_store,
        LimitsConfig::default(),
        Some(ready_check),
    ));

    let metrics = Arc::new(ReposMetrics::new());
    let mut state = ReposApiState::new(
        Arc::clone(&backend),
        LimitsConfig::default(),
        Arc::clone(&metrics),
    );
    state.allow_file_urls_for_tests = true;
    let state = Arc::new(state);

    let (ca_pem, repos_cert, repos_key, srv_cert, srv_key) = generate_mtls_certs();
    let tls = repos_tls_config(&repos_cert, &repos_key, &ca_pem).unwrap();

    let api_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api_addr = api_listener.local_addr().unwrap();
    let health_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let health_addr = health_listener.local_addr().unwrap();

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let mut rx1 = stop_rx.clone();
    let api_task = tokio::spawn(serve_internal_h2(api_listener, tls, state, async move {
        let _ = rx1.wait_for(|v| *v).await;
    }));
    let ready_backend = Arc::clone(&backend);
    let ready: ReadyProbe = Arc::new(move || {
        let b = Arc::clone(&ready_backend);
        Box::pin(async move { b.ready().await.is_ok() })
    });
    let mut rx2 = stop_rx;
    let health_task = tokio::spawn(serve_health(health_listener, ready, metrics, async move {
        let _ = rx2.wait_for(|v| *v).await;
    }));

    // 1. /ready returns 200 against real Postgres.
    let tcp = TcpStream::connect(health_addr).await.unwrap();
    let (mut h1, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let resp = h1
        .send_request(
            Request::builder()
                .method(Method::GET)
                .uri("/ready")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // 2. Ensure repo for tenant_a over HTTP/2 mTLS.
    let mut client = connect_h2_client(api_addr, &ca_pem, &srv_cert, &srv_key).await;
    let remote_url = format!("file://{}", bare_repo.display());
    let (st, ensured) = send_json(
        &mut client,
        Method::POST,
        &format!("/v1/tenants/{tenant_a}/repos:ensure"),
        Some(json!({
            "provider": "github",
            "host": "github.com",
            "owner": "org",
            "name": "e2e",
            "hubKey": "gh:org/e2e",
            "remoteUrl": remote_url,
            "tenantLeaseEpoch": epoch_a
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "ensure failed: {ensured}");
    let repo_id = ensured["repoId"].as_str().unwrap().to_owned();
    assert_eq!(ensured["created"], true);

    // 3. List refs for tenant_a sees refs/heads/main == head_sha; tenant_b gets 404.
    let (st, refs_body) = send_json(
        &mut client,
        Method::GET,
        &format!("/v1/tenants/{tenant_a}/repos/{repo_id}/refs?prefix=refs/heads/"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let refs = refs_body["refs"].as_array().unwrap();
    assert!(
        refs.iter()
            .any(|r| r["name"] == "refs/heads/main" && r["target"] == head_sha),
        "expected refs/heads/main={head_sha}, got {refs:?}"
    );

    let (st_cross, _) = send_json(
        &mut client,
        Method::GET,
        &format!("/v1/tenants/{tenant_b}/repos/{repo_id}/refs"),
        None,
    )
    .await;
    assert_eq!(st_cross, StatusCode::NOT_FOUND);

    let (st_cross_del, _) = send_json(
        &mut client,
        Method::DELETE,
        &format!(
            "/v1/tenants/{tenant_b}/repos/{repo_id}/refs?prefix=refs/intent/&tenantLeaseEpoch=1"
        ),
        None,
    )
    .await;
    assert_eq!(st_cross_del, StatusCode::NOT_FOUND);

    // 4. Stale fence refused (409 fenced) against real Postgres lease row.
    let (st_stale, stale_body) = send_json(
        &mut client,
        Method::POST,
        &format!("/v1/tenants/{tenant_a}/repos/{repo_id}/refs:update"),
        Some(json!({
            "tenantLeaseEpoch": epoch_a - 1,
            "updates": [{
                "name": "refs/intent/ws/w1/home/head",
                "expected": { "kind": "absent" },
                "new": head_sha
            }]
        })),
    )
    .await;
    assert_eq!(st_stale, StatusCode::CONFLICT);
    assert_eq!(stale_body["data"]["code"], "fenced");

    // 5. Valid fence creates ref, then DELETE by prefix removes it.
    let (st_ok, _) = send_json(
        &mut client,
        Method::POST,
        &format!("/v1/tenants/{tenant_a}/repos/{repo_id}/refs:update"),
        Some(json!({
            "tenantLeaseEpoch": epoch_a,
            "updates": [{
                "name": "refs/intent/ws/w1/home/head",
                "expected": { "kind": "absent" },
                "new": head_sha
            }]
        })),
    )
    .await;
    assert_eq!(st_ok, StatusCode::OK);

    let (st_del_stale, del_stale_body) = send_json(
        &mut client,
        Method::DELETE,
        &format!(
            "/v1/tenants/{tenant_a}/repos/{repo_id}/refs?prefix=refs/intent/ws/w1/&tenantLeaseEpoch={}",
            epoch_a - 1
        ),
        None,
    )
    .await;
    assert_eq!(st_del_stale, StatusCode::CONFLICT);
    assert_eq!(del_stale_body["data"]["code"], "fenced");

    let (st_del, del_body) = send_json(
        &mut client,
        Method::DELETE,
        &format!(
            "/v1/tenants/{tenant_a}/repos/{repo_id}/refs?prefix=refs/intent/ws/w1/&tenantLeaseEpoch={epoch_a}"
        ),
        None,
    )
    .await;
    assert_eq!(st_del, StatusCode::OK);
    assert_eq!(del_body["deleted"], 1);

    stop_tx.send_replace(true);
    let _ = tokio::join!(api_task, health_task);
}
