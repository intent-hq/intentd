//! Tests for per-tenant STS `AssumeRole` session tagging (`tenant=<id>`) and
//! credential caching in [`S3ObjectStore`].

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use intent_object_store::{
    ObjectKind, ObjectStore, ObjectStoreError, PutBody, PutOptions, S3ObjectStore,
    S3ObjectStoreConfig, StaticCredentials, TenantId, TenantRoleConfig, TenantStore,
};
use tokio::net::TcpListener;

#[derive(Debug, Clone)]
struct RecordedStsCall {
    body: String,
}

struct FakeStsServer {
    endpoint_url: String,
    calls: Arc<Mutex<Vec<RecordedStsCall>>>,
    fail_mode: Arc<Mutex<bool>>,
    expiration_secs_from_now: Arc<Mutex<i64>>,
    _shutdown: tokio::sync::oneshot::Sender<()>,
}

impl FakeStsServer {
    async fn start(access_key: String, secret_key: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake STS");
        let addr = listener.local_addr().unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let fail_mode = Arc::new(Mutex::new(false));
        let expiration_secs_from_now = Arc::new(Mutex::new(3600_i64));
        let (tx, mut rx) = tokio::sync::oneshot::channel();

        let calls_bg = Arc::clone(&calls);
        let fail_bg = Arc::clone(&fail_mode);
        let exp_bg = Arc::clone(&expiration_secs_from_now);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        let calls = Arc::clone(&calls_bg);
                        let fail = Arc::clone(&fail_bg);
                        let exp = Arc::clone(&exp_bg);
                        let ak = access_key.clone();
                        let sk = secret_key.clone();
                        tokio::spawn(async move {
                            let io = TokioIo::new(stream);
                            let _ = hyper::server::conn::http1::Builder::new()
                                .serve_connection(
                                    io,
                                    service_fn(move |req: Request<Incoming>| {
                                        let calls = Arc::clone(&calls);
                                        let fail = Arc::clone(&fail);
                                        let exp = Arc::clone(&exp);
                                        let ak = ak.clone();
                                        let sk = sk.clone();
                                        async move {
                                            let body_bytes = req
                                                .into_body()
                                                .collect()
                                                .await
                                                .unwrap()
                                                .to_bytes();
                                            let body = String::from_utf8_lossy(&body_bytes).into_owned();
                                            calls.lock().unwrap().push(RecordedStsCall { body });

                                            if *fail.lock().unwrap() {
                                                let xml = "<ErrorResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><Error><Type>Sender</Type><Code>AccessDenied</Code><Message>denied by test</Message></Error><RequestId>req-1</RequestId></ErrorResponse>";
                                                return Ok::<_, std::convert::Infallible>(
                                                    Response::builder()
                                                        .status(StatusCode::FORBIDDEN)
                                                        .header("content-type", "text/xml")
                                                        .body(Full::new(Bytes::from(xml)))
                                                        .unwrap(),
                                                );
                                            }

                                            let secs = *exp.lock().unwrap();
                                            let exp_time = format_iso8601_utc_offset(secs);
                                            let xml = format!(
                                                "<AssumeRoleResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">\
                                                 <AssumeRoleResult>\
                                                 <Credentials>\
                                                 <AccessKeyId>{ak}</AccessKeyId>\
                                                 <SecretAccessKey>{sk}</SecretAccessKey>\
                                                 <SessionToken>fake-session-token</SessionToken>\
                                                 <Expiration>{exp_time}</Expiration>\
                                                 </Credentials>\
                                                 <AssumedRoleUser>\
                                                 <AssumedRoleId>AROAEXAMPLE:session</AssumedRoleId>\
                                                 <Arn>arn:aws:sts::123456789012:assumed-role/repos-tenant/session</Arn>\
                                                 </AssumedRoleUser>\
                                                 </AssumeRoleResult>\
                                                 <ResponseMetadata><RequestId>req-ok</RequestId></ResponseMetadata>\
                                                 </AssumeRoleResponse>"
                                            );
                                            Ok(Response::builder()
                                                .status(StatusCode::OK)
                                                .header("content-type", "text/xml")
                                                .body(Full::new(Bytes::from(xml)))
                                                .unwrap())
                                        }
                                    }),
                                )
                                .await;
                        });
                    }
                }
            }
        });

        Self {
            endpoint_url: format!("http://{addr}"),
            calls,
            fail_mode,
            expiration_secs_from_now,
            _shutdown: tx,
        }
    }

    fn calls(&self) -> Vec<RecordedStsCall> {
        self.calls.lock().unwrap().clone()
    }

    fn set_fail(&self, fail: bool) {
        *self.fail_mode.lock().unwrap() = fail;
    }

    fn set_expiration_secs(&self, secs: i64) {
        *self.expiration_secs_from_now.lock().unwrap() = secs;
    }
}

fn format_iso8601_utc_offset(offset_secs: i64) -> String {
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        .cast_signed()
        + offset_secs;
    let days = now_secs.div_euclid(86_400);
    let secs_of_day = now_secs.rem_euclid(86_400);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;

    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}Z")
}

#[tokio::test]
async fn sts_assume_role_tags_tenant_caches_and_refreshes() {
    let fake_sts = FakeStsServer::start("AKIAEXAMPLE".into(), "secret-example".into()).await;
    let mut cfg = S3ObjectStoreConfig::new("test-bucket");
    cfg.region = Some("us-east-2".to_owned());
    cfg.endpoint_url = Some("http://127.0.0.1:1".to_owned());
    cfg.force_path_style = true;
    cfg.static_credentials = Some(StaticCredentials {
        access_key_id: "base-key".into(),
        secret_access_key: "base-secret".into(),
        session_token: None,
    });
    let mut role = TenantRoleConfig::new("arn:aws:iam::123456789012:role/repos-tenant")
        .with_session_name_prefix("intentd-server");
    role.session_duration = Duration::from_secs(7200);
    role.refresh_margin = Duration::from_secs(60);
    role.sts_endpoint_url = Some(fake_sts.endpoint_url.clone());
    cfg.tenant_role = Some(role);

    let backend: Arc<dyn ObjectStore> =
        Arc::new(S3ObjectStore::new(cfg).await.expect("build S3ObjectStore"));
    let t1 = TenantStore::new(Arc::clone(&backend), TenantId::new("tenant-one").unwrap());
    let t2 = TenantStore::new(Arc::clone(&backend), TenantId::new("tenant-two").unwrap());
    let k1 = t1.key(ObjectKind::Attachments, &["a.bin"]).unwrap();
    let k2 = t2.key(ObjectKind::Attachments, &["a.bin"]).unwrap();

    // First call for tenant-one triggers STS AssumeRole.
    let _ = t1.head(&k1).await;
    let calls = fake_sts.calls();
    assert_eq!(calls.len(), 1);
    let body = &calls[0].body;
    assert!(body.contains("Action=AssumeRole"), "body: {body}");
    assert!(
        body.contains("RoleSessionName=intentd-server-tenant-one"),
        "body: {body}"
    );
    assert!(
        body.contains("RoleArn=arn%3Aaws%3Aiam%3A%3A123456789012%3Arole%2Frepos-tenant"),
        "body: {body}"
    );
    assert!(body.contains("Tags.member.1.Key=tenant"), "body: {body}");
    assert!(
        body.contains("Tags.member.1.Value=tenant-one"),
        "body: {body}"
    );
    assert!(body.contains("DurationSeconds=3600"), "body: {body}");

    // Second call for tenant-one hits cache.
    let _ = t1.head(&k1).await;
    assert_eq!(fake_sts.calls().len(), 1);

    // Call for tenant-two assumes separate session with tenant-two tag.
    // Fire 8 concurrent calls on cold tenant-two to verify single-flight deduplication.
    let mut futs = Vec::new();
    for _ in 0..8 {
        futs.push(t2.head(&k2));
    }
    let _ = futures_util::future::join_all(futs).await;
    let calls = fake_sts.calls();
    assert_eq!(
        calls.len(),
        2,
        "concurrent cold requests for tenant-two must share one STS AssumeRole call"
    );
    assert!(calls[1].body.contains("Tags.member.1.Value=tenant-two"));

    // Short expiration inside refresh_margin forces refresh on next call.
    fake_sts.set_expiration_secs(10);
    let t3 = TenantStore::new(Arc::clone(&backend), TenantId::new("tenant-three").unwrap());
    let k3 = t3.key(ObjectKind::Attachments, &["a.bin"]).unwrap();
    let _ = t3.head(&k3).await;
    assert_eq!(fake_sts.calls().len(), 3);
    let _ = t3.head(&k3).await;
    assert_eq!(fake_sts.calls().len(), 4);

    // STS failure maps to ObjectStoreError::Sts.
    fake_sts.set_fail(true);
    let t_err = TenantStore::new(backend, TenantId::new("tenant-fail").unwrap());
    let k_err = t_err.key(ObjectKind::Attachments, &["a.bin"]).unwrap();
    let err = t_err
        .put(
            &k_err,
            PutBody::from_bytes(Bytes::from_static(b"data")),
            PutOptions::default(),
        )
        .await
        .expect_err("STS failure should error");
    assert!(
        matches!(err, ObjectStoreError::Sts { ref tenant, .. } if tenant == "tenant-fail"),
        "expected ObjectStoreError::Sts, got {err:?}"
    );
}

#[test]
fn static_credentials_debug_redacts_secrets() {
    let creds = StaticCredentials {
        access_key_id: "AKIA123".into(),
        secret_access_key: "super-secret-value".into(),
        session_token: Some("session-secret-token".into()),
    };
    let rendered = format!("{creds:?}");
    assert!(rendered.contains("AKIA123"), "rendered: {rendered}");
    assert!(
        !rendered.contains("super-secret-value"),
        "secret_access_key leaked in Debug: {rendered}"
    );
    assert!(
        !rendered.contains("session-secret-token"),
        "session_token leaked in Debug: {rendered}"
    );
}
