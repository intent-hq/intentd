//! The GitHub and Google clients against a local fake of each provider's
//! token and profile endpoints. No live provider is ever called.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use http_body_util::{BodyExt as _, Full};
use hyper::body::Bytes;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use intent_accounts::{
    AccountError, GithubClient, GithubEndpoints, GoogleClient, GoogleEndpoints, OAuthApp,
    ProviderClient,
};
use url::Url;

type Seen = Arc<Mutex<Vec<(String, HashMap<String, String>, Option<String>)>>>;

/// Serves canned answers; records each request's path, form and
/// `Authorization` header.
async fn fake_provider() -> (Url, Seen) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let seen: Seen = Arc::default();
    let record = Arc::clone(&seen);
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let record = Arc::clone(&record);
            tokio::spawn(async move {
                let service = hyper::service::service_fn(
                    move |request: Request<hyper::body::Incoming>| {
                        let record = Arc::clone(&record);
                        async move {
                            let path = request.uri().path().to_owned();
                            let auth = request
                                .headers()
                                .get("authorization")
                                .map(|v| v.to_str().unwrap().to_owned());
                            let body = request.into_body().collect().await.unwrap().to_bytes();
                            let form: HashMap<String, String> =
                                url::form_urlencoded::parse(&body).into_owned().collect();
                            let good = form.get("code").map(String::as_str) == Some("good");
                            record
                                .lock()
                                .unwrap()
                                .push((path.clone(), form, auth.clone()));
                            let bearer = |t: &str| auth.as_deref() == Some(&format!("Bearer {t}"));
                            let (status, body) = match path.as_str() {
                                "/gh/token" if good => {
                                    (200, r#"{"access_token":"gh-tok","token_type":"bearer"}"#)
                                }
                                "/gh/token" => (200, r#"{"error":"bad_verification_code"}"#),
                                "/gh/api/user" if bearer("gh-tok") => (
                                    200,
                                    r#"{"id":4242,"login":"ada","name":"Ada Lovelace","avatar_url":"https://avatars.example/ada"}"#,
                                ),
                                "/gh/api/user/emails" if bearer("gh-tok") => (
                                    200,
                                    r#"[{"email":"old@example.com","primary":false,"verified":true},
                                    {"email":"ada@example.com","primary":true,"verified":true}]"#,
                                ),
                                "/go/token" if good => {
                                    (200, r#"{"access_token":"go-tok","id_token":"x"}"#)
                                }
                                "/go/token" => (400, r#"{"error":"invalid_grant"}"#),
                                "/go/userinfo" if bearer("go-tok") => (
                                    200,
                                    r#"{"sub":"1170","email":"ada@gmail.com","email_verified":true,"name":"Ada","picture":"https://p.example/a"}"#,
                                ),
                                _ => (401, r#"{"message":"Bad credentials"}"#),
                            };
                            let mut response =
                                Response::new(Full::new(Bytes::from_static(body.as_bytes())));
                            *response.status_mut() = StatusCode::from_u16(status).unwrap();
                            Ok::<_, Infallible>(response)
                        }
                    },
                );
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    (base, seen)
}

fn app() -> OAuthApp {
    OAuthApp {
        client_id: "cid".into(),
        client_secret: "csecret".into(),
    }
}

#[tokio::test]
async fn github_reads_id_login_and_primary_verified_email() {
    let (base, seen) = fake_provider().await;
    let client = GithubClient::new(
        app(),
        GithubEndpoints {
            authorize: base.join("gh/authorize").unwrap(),
            token: base.join("gh/token").unwrap(),
            api: base.join("gh/api/").unwrap(),
        },
    )
    .unwrap();
    let profile = client
        .exchange(
            "good",
            "https://accounts.test/v1/auth/github/callback",
            "verifier-1",
        )
        .await
        .unwrap();
    assert_eq!(profile.subject, "4242");
    assert_eq!(profile.login.as_deref(), Some("ada"));
    assert_eq!(profile.email.as_deref(), Some("ada@example.com"));
    assert!(profile.email_verified);
    assert_eq!(profile.display_name.as_deref(), Some("Ada Lovelace"));
    let seen = seen.lock().unwrap();
    let (_, form, _) = seen.iter().find(|(p, _, _)| p == "/gh/token").unwrap();
    assert_eq!(form["client_secret"], "csecret");
    assert_eq!(form["code_verifier"], "verifier-1");
    assert_eq!(
        form["redirect_uri"],
        "https://accounts.test/v1/auth/github/callback"
    );
}

#[tokio::test]
async fn github_bad_code_is_a_provider_error() {
    let (base, _) = fake_provider().await;
    let client = GithubClient::new(
        app(),
        GithubEndpoints {
            authorize: base.join("gh/authorize").unwrap(),
            token: base.join("gh/token").unwrap(),
            api: base.join("gh/api/").unwrap(),
        },
    )
    .unwrap();
    let error = client.exchange("bad", "https://cb", "v").await.unwrap_err();
    assert!(
        matches!(&error, AccountError::Provider(m) if m.contains("bad_verification_code")),
        "{error:?}"
    );
}

#[tokio::test]
async fn google_reads_sub_and_verified_email() {
    let (base, seen) = fake_provider().await;
    let client = GoogleClient::new(
        app(),
        GoogleEndpoints {
            authorize: base.join("go/authorize").unwrap(),
            token: base.join("go/token").unwrap(),
            userinfo: base.join("go/userinfo").unwrap(),
        },
    )
    .unwrap();
    let profile = client
        .exchange(
            "good",
            "https://accounts.test/v1/auth/google/callback",
            "v2",
        )
        .await
        .unwrap();
    assert_eq!(profile.subject, "1170");
    assert_eq!(profile.email.as_deref(), Some("ada@gmail.com"));
    assert!(profile.email_verified);
    assert_eq!(profile.login, None);
    assert_eq!(profile.avatar_url.as_deref(), Some("https://p.example/a"));
    assert!(seen
        .lock()
        .unwrap()
        .iter()
        .any(|(p, f, _)| p == "/go/token" && f["grant_type"] == "authorization_code"));
    let error = client.exchange("bad", "https://cb", "v").await.unwrap_err();
    assert!(
        matches!(&error, AccountError::Provider(m) if m.contains("invalid_grant")),
        "{error:?}"
    );
}
