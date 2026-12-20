//! The internal listener (A0 §2 "Internal endpoints"): mTLS with the
//! cluster CA, and a peer role from the client certificate's role SAN
//! (`urn:intent:peer:router` / `urn:intent:peer:server`). Needs
//! `--features postgres` and Postgres (see common).

#![cfg(feature = "postgres")]

mod common;

use std::sync::Arc;

use common::{profile, sign_in, wait_for_lock_waiters, Harness};
use intent_accounts::internal::{internal_tls_config, serve_internal};
use intent_accounts::{Provider, TokenGrant};
use intent_cloud_auth::TenantRole;
use intentd_test_support::mtls::{generate_mtls_bundle, MtlsBundle};
use intentd_test_support::test_timeout;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

/// The internal listener on a loopback port, stopped on drop.
struct Internal {
    port: u16,
    bundle: MtlsBundle,
    _stop: tokio::sync::oneshot::Sender<()>,
}

async fn internal(h: &Harness) -> Internal {
    let bundle = generate_mtls_bundle();
    let tls = internal_tls_config(&bundle.server_cert, &bundle.server_key, &bundle.ca).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(serve_internal(
        listener,
        tls,
        Arc::clone(&h.service),
        async move {
            let _ = stopped.await;
        },
    ));
    Internal {
        port,
        bundle,
        _stop: stop,
    }
}

/// A client config trusting `ca`, presenting `cert`/`key` when given.
fn client(ca: &str, identity: Option<(&str, &str)>) -> Arc<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(ca.as_bytes()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let provider = Arc::new(intent_accounts::internal::ring_crypto_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    let config = match identity {
        Some((cert, key)) => builder
            .with_client_auth_cert(
                CertificateDer::pem_slice_iter(cert.as_bytes())
                    .map(Result::unwrap)
                    .collect(),
                PrivateKeyDer::from_pem_slice(key.as_bytes()).unwrap(),
            )
            .unwrap(),
        None => builder.with_no_client_auth(),
    };
    Arc::new(config)
}

/// `GET path` over TLS with `config`: the status code and body, or the I/O
/// error of a refused handshake or request.
async fn get(
    port: u16,
    config: Arc<rustls::ClientConfig>,
    path: &str,
) -> std::io::Result<(u16, serde_json::Value)> {
    send(
        port,
        config,
        &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
    )
    .await
}

/// A TLS connection to the internal listener.
async fn connect(
    port: u16,
    config: Arc<rustls::ClientConfig>,
) -> std::io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
    let tcp = TcpStream::connect(("127.0.0.1", port)).await?;
    let name = ServerName::try_from("localhost").unwrap();
    tokio_rustls::TlsConnector::from(config)
        .connect(name, tcp)
        .await
}

/// Sends `raw` on a new connection and reads the answer to the end.
async fn send(
    port: u16,
    config: Arc<rustls::ClientConfig>,
    raw: &str,
) -> std::io::Result<(u16, serde_json::Value)> {
    let request = async {
        let mut tls = connect(port, config).await?;
        tls.write_all(raw.as_bytes()).await?;
        let mut raw = Vec::new();
        tls.read_to_end(&mut raw).await?;
        let text = String::from_utf8_lossy(&raw).into_owned();
        let status: u16 = text
            .get(9..12)
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| std::io::Error::other(format!("no status line: {text:?}")))?;
        let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
        Ok((
            status,
            serde_json::from_str(body).unwrap_or(serde_json::Value::Null),
        ))
    };
    tokio::time::timeout(test_timeout(std::time::Duration::from_secs(10)), request)
        .await
        .expect("the internal listener answered or refused")
}

async fn user(h: &Harness, code: &str) -> TokenGrant {
    h.github
        .add(code, profile(code, &format!("{code}@example.com")));
    sign_in(h, Provider::Github, code).await
}

#[tokio::test]
async fn routers_and_servers_read_revocations_and_keys() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let alice = user(&h, "alice").await;
    let bob = user(&h, "bob").await;
    h.service.disable_user(&alice.user.id).await.unwrap();
    h.service.disable_user(&bob.user.id).await.unwrap();
    let i = internal(&h).await;
    let b = &i.bundle;
    for (who, cert, key) in [
        ("router", &b.client_cert, &b.client_key),
        ("server", &b.server_cert, &b.server_key),
    ] {
        let config = client(&b.ca, Some((cert, key)));
        let (status, all) = get(
            i.port,
            Arc::clone(&config),
            "/internal/v1/revocations?after=0",
        )
        .await
        .unwrap();
        assert_eq!(status, 200, "{who}: {all}");
        let ids: Vec<i64> = all["revocations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect();
        assert_eq!(ids.len(), 2, "{who}: {all}");
        assert_eq!(all["revocations"][0]["user"], alice.user.id.as_str());
        let after = format!("/internal/v1/revocations?after={}", ids[0]);
        let (_, later) = get(i.port, Arc::clone(&config), &after).await.unwrap();
        assert_eq!(later["revocations"].as_array().unwrap().len(), 1, "{who}");
        let (status, _) = get(
            i.port,
            Arc::clone(&config),
            "/internal/v1/revocations?after=x",
        )
        .await
        .unwrap();
        assert_eq!(status, 400, "{who}: a bad cursor");
        let (status, jwks) = get(i.port, config, "/internal/v1/jwks").await.unwrap();
        assert_eq!(status, 200, "{who}");
        assert!(
            !jwks["keys"].as_array().unwrap().is_empty(),
            "{who}: {jwks}"
        );
    }
}

/// The shared client the router and server use (`intent-cloud-auth`'s
/// `client` feature) reads the same endpoints over mTLS, and gets nothing
/// without a client certificate.
#[tokio::test]
async fn the_shared_internal_client_reads_revocations_and_keys() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let alice = user(&h, "alice").await;
    h.service.disable_user(&alice.user.id).await.unwrap();
    let i = internal(&h).await;
    let b = &i.bundle;
    let base = format!("https://localhost:{}", i.port);
    let with_cert = (*client(&b.ca, Some((&b.client_cert, &b.client_key)))).clone();
    let accounts = intent_cloud_auth::InternalAccountsClient::new(&base, with_cert).unwrap();
    let revocations = accounts.revocations_after(0, 1000).await.unwrap();
    assert_eq!(revocations.len(), 1);
    assert_eq!(revocations[0].user.as_deref(), Some(alice.user.id.as_str()));
    assert!(revocations[0].tenant.is_none() && revocations[0].sid.is_none());
    assert!(accounts
        .revocations_after(revocations[0].id, 1000)
        .await
        .unwrap()
        .is_empty());
    let keys = accounts.jwks().await.unwrap();
    assert!(!keys.keys.is_empty());
    // The router's role may not read members: a status error, no body.
    let err = accounts
        .get_json::<serde_json::Value>("/internal/v1/tenants/t1/members")
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            intent_cloud_auth::ClientError::Status { status: 403, .. }
        ),
        "{err}"
    );

    let anonymous = (*client(&b.ca, None)).clone();
    let refused = intent_cloud_auth::InternalAccountsClient::new(&base, anonymous)
        .unwrap()
        .revocations_after(0, 1000)
        .await
        .unwrap_err();
    assert!(
        matches!(refused, intent_cloud_auth::ClientError::Request { .. }),
        "{refused}"
    );
}

#[tokio::test]
async fn only_servers_read_tenant_members() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let owner = user(&h, "owner").await;
    let member = user(&h, "member").await;
    let gone = user(&h, "gone").await;
    let org = h
        .service
        .create_org(&owner.access_token, "Acme")
        .await
        .unwrap();
    for u in [&member, &gone] {
        sqlx::query(
            "INSERT INTO org_member (org_id, user_id, role, added_at) \
             VALUES ($1, $2, 'member', now())",
        )
        .bind(&org.id)
        .bind(&u.user.id)
        .execute(&h.pool)
        .await
        .unwrap();
    }
    let tenant = h
        .service
        .create_tenant(&owner.access_token, &org.id, "Main")
        .await
        .unwrap();
    assert!(h.service.mark_tenant_provisioned(&tenant.id).await.unwrap());
    for u in [&member, &gone] {
        h.service
            .set_tenant_member(
                &owner.access_token,
                &tenant.id,
                &u.user.id,
                TenantRole::Member,
            )
            .await
            .unwrap();
    }
    // A disabled account can open nothing, so the server drops it.
    h.service.disable_user(&gone.user.id).await.unwrap();
    let i = internal(&h).await;
    let b = &i.bundle;
    let path = format!("/internal/v1/tenants/{}/members", tenant.id);

    let router = client(&b.ca, Some((&b.client_cert, &b.client_key)));
    let (status, _) = get(i.port, router, &path).await.unwrap();
    assert_eq!(status, 403, "a router does not reconcile members");

    let server = client(&b.ca, Some((&b.server_cert, &b.server_key)));
    let (status, body) = get(i.port, Arc::clone(&server), &path).await.unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["tenant"]["id"], tenant.id.as_str());
    assert_eq!(body["tenant"]["status"], "active");
    assert!(body["tenant"]["generation"].as_i64().unwrap() > 0);
    let members: Vec<(String, String)> = body["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            (
                m["user"].as_str().unwrap().to_owned(),
                m["role"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let mut expected = vec![
        (owner.user.id.clone(), "admin".to_owned()),
        (member.user.id.clone(), "member".to_owned()),
    ];
    expected.sort();
    assert_eq!(
        members, expected,
        "by user id, without the disabled account"
    );
    let (status, _) = get(
        i.port,
        server,
        "/internal/v1/tenants/tnosuchtenant1/members",
    )
    .await
    .unwrap();
    assert_eq!(status, 404);
}

#[tokio::test]
async fn peers_without_a_role_or_from_another_ca_are_refused() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let i = internal(&h).await;
    let b = &i.bundle;
    let path = "/internal/v1/revocations?after=0";
    let no_role = client(&b.ca, Some((&b.unlabelled_cert, &b.unlabelled_key)));
    let no_cert = client(&b.ca, None);
    let other = generate_mtls_bundle();
    let other_ca = client(&b.ca, Some((&other.client_cert, &other.client_key)));
    for (who, config) in [
        ("no role", no_role),
        ("no certificate", no_cert),
        ("another CA", other_ca),
    ] {
        let answer = get(i.port, config, path).await;
        assert!(answer.is_err(), "{who}: {answer:?}");
    }
    // The public paths are not served here.
    let router = client(&b.ca, Some((&b.client_cert, &b.client_key)));
    let (status, _) = get(i.port, router, "/v1/me").await.unwrap();
    assert_eq!(status, 404);
}

#[tokio::test]
async fn disabling_a_member_moves_the_tenant_generation_on() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let owner = user(&h, "owner").await;
    let member = user(&h, "member").await;
    let org = h
        .service
        .create_org(&owner.access_token, "Acme")
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO org_member (org_id, user_id, role, added_at) VALUES ($1, $2, 'member', now())",
    )
    .bind(&org.id)
    .bind(&member.user.id)
    .execute(&h.pool)
    .await
    .unwrap();
    let tenant = h
        .service
        .create_tenant(&owner.access_token, &org.id, "Main")
        .await
        .unwrap();
    assert!(h.service.mark_tenant_provisioned(&tenant.id).await.unwrap());
    h.service
        .set_tenant_member(
            &owner.access_token,
            &tenant.id,
            &member.user.id,
            TenantRole::Member,
        )
        .await
        .unwrap();
    let before = h
        .service
        .internal_tenant_members(&tenant.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before.members.len(), 2);
    h.service.disable_user(&member.user.id).await.unwrap();
    let after = h
        .service
        .internal_tenant_members(&tenant.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.members.len(), 1);
    // A server applies a list only when its generation is newer, so the
    // shorter list must come with a newer generation.
    assert!(
        after.tenant.generation > before.tenant.generation,
        "{} then {}",
        before.tenant.generation,
        after.tenant.generation
    );
}

#[tokio::test]
async fn request_bodies_are_refused() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let i = internal(&h).await;
    let b = &i.bundle;
    let router = client(&b.ca, Some((&b.client_cert, &b.client_key)));
    let (status, _) = send(
        i.port,
        router,
        "GET /internal/v1/jwks HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Length: 5\r\n\r\nhello",
    )
    .await
    .unwrap();
    assert_eq!(status, 413, "these endpoints take no body");
}

#[tokio::test]
async fn shutdown_closes_open_connections_before_serve_returns() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let bundle = generate_mtls_bundle();
    let tls = internal_tls_config(&bundle.server_cert, &bundle.server_key, &bundle.ca).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(serve_internal(
        listener,
        tls,
        Arc::clone(&h.service),
        async move {
            let _ = stopped.await;
        },
    ));
    let router = client(&bundle.ca, Some((&bundle.client_cert, &bundle.client_key)));
    // A keep-alive connection that has answered one request and is idle.
    let mut open = connect(port, router).await.unwrap();
    open.write_all(b"GET /internal/v1/jwks HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut seen = Vec::new();
    let mut buf = [0_u8; 4096];
    while !String::from_utf8_lossy(&seen).contains("\"keys\"") {
        let n = open.read(&mut buf).await.unwrap();
        assert_ne!(n, 0, "closed before answering");
        seen.extend_from_slice(&buf[..n]);
    }
    stop.send(()).unwrap();
    tokio::time::timeout(test_timeout(std::time::Duration::from_secs(5)), serving)
        .await
        .expect("serve_internal returned")
        .unwrap();
    // serve_internal waits for its connections, so this one is closed now.
    let closed = tokio::time::timeout(
        test_timeout(std::time::Duration::from_secs(1)),
        open.read(&mut buf),
    )
    .await
    .expect("the idle connection was closed by the time serve_internal returned");
    assert!(matches!(closed, Ok(0) | Err(_)), "{closed:?}");
}

#[tokio::test]
async fn shutdown_finishes_a_request_in_flight() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let owner = user(&h, "owner").await;
    let org = h
        .service
        .create_org(&owner.access_token, "Acme")
        .await
        .unwrap();
    let tenant = h
        .service
        .create_tenant(&owner.access_token, &org.id, "Main")
        .await
        .unwrap();
    let bundle = generate_mtls_bundle();
    let tls = internal_tls_config(&bundle.server_cert, &bundle.server_key, &bundle.ca).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut serving = tokio::spawn(serve_internal(
        listener,
        tls,
        Arc::clone(&h.service),
        async move {
            let _ = stopped.await;
        },
    ));
    // Hold the tenant row, so the members read blocks mid-request.
    let mut hold = h.pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM tenant WHERE id = $1 FOR UPDATE")
        .bind(&tenant.id)
        .execute(&mut *hold)
        .await
        .unwrap();
    let server = client(&bundle.ca, Some((&bundle.server_cert, &bundle.server_key)));
    let path = format!("/internal/v1/tenants/{}/members", tenant.id);
    let request = tokio::spawn(async move { get(port, server, &path).await });
    wait_for_lock_waiters(&h.pool, 1).await;
    stop.send(()).unwrap();
    // serve_internal waits for the request; give a listener that does not
    // a moment to return before letting the request finish.
    tokio::select! {
        _ = &mut serving => panic!("serve_internal returned with a request in flight"),
        // timing-guard: an absence check; a correct listener never ends it early.
        () = tokio::time::sleep(std::time::Duration::from_millis(300)) => {}
    }
    hold.commit().await.unwrap();
    let (status, body) = request.await.unwrap().unwrap();
    assert_eq!(status, 200, "{body}");
    tokio::time::timeout(test_timeout(std::time::Duration::from_secs(5)), serving)
        .await
        .expect("serve_internal returned once the request finished")
        .unwrap();
}
