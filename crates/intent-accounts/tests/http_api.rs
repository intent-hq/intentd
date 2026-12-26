//! The account API over HTTP: routing, status codes, headers. Needs
//! `--features postgres` and Postgres (see common).

#![cfg(feature = "postgres")]

mod common;

use std::sync::Arc;

use common::{new_verifier, profile, Harness, CLIENT_REDIRECT, CLIENT_STATE};
use intent_accounts::{pkce, Provider};
use intentd_test_support::{test_timeout, PausePoint};
use reqwest::{redirect::Policy, StatusCode};
use serde_json::{json, Value};
use url::Url;

struct Api {
    base: Url,
    http: reqwest::Client,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    server: tokio::task::JoinHandle<()>,
}

async fn api(h: &Harness) -> Api {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let service = Arc::clone(&h.service);
    let server = tokio::spawn(intent_accounts::http::serve(listener, service, async {
        let _ = stopped.await;
    }));
    #[expect(
        clippy::disallowed_methods,
        reason = "integration test client targeting loopback account API server"
    )]
    let http = reqwest::Client::builder()
        .redirect(Policy::none())
        .build()
        .unwrap();
    Api {
        base,
        http,
        stop: Some(stop),
        server,
    }
}

#[track_caller]
fn location(response: &reqwest::Response) -> Url {
    assert_eq!(response.status(), StatusCode::FOUND);
    Url::parse(response.headers()["location"].to_str().unwrap()).unwrap()
}

fn param(url: &Url, name: &str) -> Option<String> {
    url.query_pairs()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.into_owned())
}

/// Browser leg plus token exchange over HTTP; returns the token answer.
async fn sign_in(api: &Api, provider: &str, provider_code: &str) -> Value {
    let verifier = new_verifier();
    let mut start = api.base.join(&format!("v1/auth/{provider}/start")).unwrap();
    start
        .query_pairs_mut()
        .append_pair("code_challenge", &pkce::challenge(&verifier))
        .append_pair("code_challenge_method", "S256")
        .append_pair("state", CLIENT_STATE)
        .append_pair("redirect_uri", CLIENT_REDIRECT);
    let to_provider = location(&api.http.get(start).send().await.unwrap());
    let mut callback = api
        .base
        .join(&format!("v1/auth/{provider}/callback"))
        .unwrap();
    callback
        .query_pairs_mut()
        .append_pair("state", &param(&to_provider, "state").unwrap())
        .append_pair("code", provider_code);
    let to_client = location(&api.http.get(callback).send().await.unwrap());
    assert!(to_client.as_str().starts_with(CLIENT_REDIRECT));
    assert_eq!(param(&to_client, "state").as_deref(), Some(CLIENT_STATE));
    let response = api
        .http
        .post(api.base.join("v1/auth/token").unwrap())
        .json(&json!({ "code": param(&to_client, "code").unwrap(), "code_verifier": verifier }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "no-store");
    response.json().await.unwrap()
}

#[tokio::test]
async fn sign_in_refresh_me_and_logout_over_http() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let api = api(&h).await;
    let grant = sign_in(&api, "github", "gh-ada").await;
    let token = grant["refresh_token"].as_str().unwrap().to_owned();
    assert!(token.starts_with("irt_"));
    let access = grant["access_token"].as_str().unwrap().to_owned();
    assert!(grant["access_token_expires_at"].is_string());
    assert_eq!(grant["token_type"], "Bearer");
    assert_eq!(grant["user"]["identities"][0]["provider"], "github");

    let me = api
        .http
        .get(api.base.join("v1/me").unwrap())
        .bearer_auth(&access)
        .send()
        .await
        .unwrap();
    assert_eq!(me.status(), StatusCode::OK);
    let me: Value = me.json().await.unwrap();
    assert_eq!(me["id"], grant["user"]["id"]);

    let anonymous = api
        .http
        .get(api.base.join("v1/me").unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(anonymous.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(anonymous.headers()["www-authenticate"], "Bearer");
    let body: Value = anonymous.json().await.unwrap();
    assert_eq!(body["error"], "invalid_token");

    let refreshed = api
        .http
        .post(api.base.join("v1/session/refresh").unwrap())
        .json(&json!({ "refresh_token": token }))
        .send()
        .await
        .unwrap();
    assert_eq!(refreshed.status(), StatusCode::OK);
    let refreshed: Value = refreshed.json().await.unwrap();
    assert_eq!(refreshed["session_id"], grant["session_id"]);
    let reused = api
        .http
        .post(api.base.join("v1/session/refresh").unwrap())
        .json(&json!({ "refresh_token": token }))
        .send()
        .await
        .unwrap();
    assert_eq!(reused.status(), StatusCode::BAD_REQUEST);
    let reused: Value = reused.json().await.unwrap();
    assert_eq!(reused["error"], "refresh_reused");

    let again = sign_in(&api, "github", "gh-ada").await;
    let token = again["access_token"].as_str().unwrap();
    let logout = api
        .http
        .post(api.base.join("v1/session/logout").unwrap())
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    assert_eq!(logout.status(), StatusCode::NO_CONTENT);
    let me = api
        .http
        .get(api.base.join("v1/me").unwrap())
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    assert_eq!(me.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn link_endpoint_and_error_routes() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let api = api(&h).await;
    let grant = sign_in(&api, "github", "gh-ada").await;
    let token = grant["access_token"].as_str().unwrap();

    let verifier = new_verifier();
    let link = api
        .http
        .post(api.base.join("v1/me/identities/google/link").unwrap())
        .bearer_auth(token)
        .json(&json!({
            "code_challenge": pkce::challenge(&verifier),
            "state": "s",
            "redirect_uri": CLIENT_REDIRECT,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(link.status(), StatusCode::OK);
    let link: Value = link.json().await.unwrap();
    assert!(link["authorize_url"]
        .as_str()
        .unwrap()
        .starts_with("https://provider.invalid/authorize"));

    let unlink_last = api
        .http
        .delete(api.base.join("v1/me/identities/github").unwrap())
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    assert_eq!(unlink_last.status(), StatusCode::BAD_REQUEST);

    // A callback for no live sign-in: a page, not a redirect.
    let stale = api
        .http
        .get(
            api.base
                .join("v1/auth/github/callback?state=nope&code=x")
                .unwrap(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status(), StatusCode::BAD_REQUEST);
    assert!(stale
        .text()
        .await
        .unwrap()
        .contains("Start signing in again"));

    let bad_provider = api
        .http
        .get(api.base.join("v1/auth/gitlab/start").unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(bad_provider.status(), StatusCode::BAD_REQUEST);
    let missing = api
        .http
        .get(api.base.join("v1/nothing").unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    let bad_json = api
        .http
        .post(api.base.join("v1/auth/token").unwrap())
        .body("{")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_json.status(), StatusCode::BAD_REQUEST);
    let health = api
        .http
        .get(api.base.join("healthz").unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);
    let _ = Provider::ALL;
}

#[tokio::test]
async fn methods_paths_headers_and_body_limits() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let api = api(&h).await;
    let url = |path: &str| api.base.join(path).unwrap();

    // A known path with the wrong method: 405 naming the allowed ones.
    let wrong = api
        .http
        .get(url("v1/session/refresh"))
        .send()
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(wrong.headers()["allow"], "POST");
    assert_eq!(wrong.headers()["cache-control"], "no-store");
    // Health probes: HEAD works; readiness pings the database.
    let head = api.http.head(url("healthz")).send().await.unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    let ready = api.http.get(url("readyz")).send().await.unwrap();
    assert_eq!(ready.status(), StatusCode::OK);
    // Paths match strictly.
    let doubled = api
        .http
        .get(format!("{}/v1/me", api.base.as_str().trim_end_matches('/')).replace("/v1", "//v1"))
        .send()
        .await
        .unwrap();
    assert_eq!(doubled.status(), StatusCode::NOT_FOUND);
    // The unknown-provider message does not echo the request.
    let unknown = api
        .http
        .get(url("v1/auth/<script>evil/start"))
        .send()
        .await
        .unwrap();
    assert_eq!(unknown.status(), StatusCode::BAD_REQUEST);
    let body: Value = unknown.json().await.unwrap();
    assert_eq!(body["error_description"], "unknown provider");

    // JSON endpoints want JSON.
    let form = api
        .http
        .post(url("v1/session/refresh"))
        .body(r#"{"refresh_token":"irt_x"}"#)
        .header("content-type", "text/plain")
        .send()
        .await
        .unwrap();
    assert_eq!(form.status(), StatusCode::BAD_REQUEST);
    // A body over 64 KiB is refused before it reaches the service.
    let huge = format!(r#"{{"refresh_token":"{}"}}"#, "x".repeat(64 * 1024));
    let too_big = api
        .http
        .post(url("v1/session/refresh"))
        .header("content-type", "application/json")
        .body(huge)
        .send()
        .await
        .unwrap();
    assert_eq!(too_big.status(), StatusCode::BAD_REQUEST);
    let body: Value = too_big.json().await.unwrap();
    assert_eq!(body["error"], "invalid_request");

    // 401: a rejected token is named in the challenge; a missing one is not.
    let rejected = api
        .http
        .get(url("v1/me"))
        .bearer_auth("irt_nope")
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        rejected.headers()["www-authenticate"],
        r#"Bearer error="invalid_token""#
    );
}

#[tokio::test]
async fn callback_without_a_sign_in_is_400_and_a_database_outage_is_500() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let api = api(&h).await;
    let callback = api
        .base
        .join("v1/auth/github/callback?state=nope&code=c")
        .unwrap();
    let stale = api.http.get(callback.clone()).send().await.unwrap();
    assert_eq!(stale.status(), StatusCode::BAD_REQUEST);
    assert!(stale.text().await.unwrap().contains("expired"));

    h.pool.close().await;
    let down = api.http.get(callback).send().await.unwrap();
    assert_eq!(down.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(!down.text().await.unwrap().contains("expired"));
    let ready = api
        .http
        .get(api.base.join("readyz").unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn shutdown_lets_a_request_in_flight_finish() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let pause = PausePoint::new("provider code exchange");
    h.github.pause_exchanges(Arc::clone(&pause));
    let mut api = api(&h).await;

    let verifier = new_verifier();
    let mut start = api.base.join("v1/auth/github/start").unwrap();
    start
        .query_pairs_mut()
        .append_pair("code_challenge", &pkce::challenge(&verifier))
        .append_pair("code_challenge_method", "S256")
        .append_pair("state", CLIENT_STATE)
        .append_pair("redirect_uri", CLIENT_REDIRECT);
    let to_provider = location(&api.http.get(start).send().await.unwrap());
    let mut callback = api.base.join("v1/auth/github/callback").unwrap();
    callback
        .query_pairs_mut()
        .append_pair("state", &param(&to_provider, "state").unwrap())
        .append_pair("code", "gh-ada");
    let http = api.http.clone();
    let mut in_flight = tokio::spawn(async move { http.get(callback).send().await });
    pause.reached(&mut in_flight).await;

    // Shut down while the callback is inside the provider exchange: the
    // listener closes, but serve must not return (and let main exit) while
    // the request is still in flight.
    let _ = api.stop.take().unwrap().send(());
    let addr = api.base.socket_addrs(|| None).unwrap()[0];
    tokio::time::timeout(test_timeout(std::time::Duration::from_secs(10)), async {
        loop {
            tokio::select! {
                biased;
                _ = &mut api.server => panic!("serve returned with a request in flight"),
                connected = tokio::net::TcpStream::connect(addr) => {
                    if connected.is_err() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            }
        }
    })
    .await
    .expect("the listener closes on shutdown");
    assert!(
        !api.server.is_finished(),
        "serve returned with a request in flight"
    );
    pause.release();
    let response =
        tokio::time::timeout(test_timeout(std::time::Duration::from_secs(10)), in_flight)
            .await
            .expect("the request in flight finishes")
            .unwrap()
            .expect("it gets an answer, not a dropped connection");
    let to_client = location(&response);
    assert!(param(&to_client, "code").is_some(), "{to_client}");
    tokio::time::timeout(
        test_timeout(std::time::Duration::from_secs(10)),
        &mut api.server,
    )
    .await
    .expect("serve returns once the connection is done")
    .unwrap();
}

#[tokio::test]
async fn serving_requires_a_migrated_database() {
    let Some(h) = Harness::new().await else {
        return;
    };
    intent_accounts::check_migrated(&h.pool)
        .await
        .expect("the harness database is migrated");
    sqlx::query("DELETE FROM _sqlx_migrations")
        .execute(&h.pool)
        .await
        .unwrap();
    let error = intent_accounts::check_migrated(&h.pool)
        .await
        .expect_err("an unmigrated database is refused");
    assert!(
        error.to_string().contains("intentd-accounts migrate"),
        "{error}"
    );
}

#[tokio::test]
async fn refresh_token_is_refused_as_a_bearer() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let api = api(&h).await;
    let grant = sign_in(&api, "github", "gh-ada").await;
    let refresh = grant["refresh_token"].as_str().unwrap();
    let request = |method: reqwest::Method, path: &str| {
        api.http
            .request(method, api.base.join(path).unwrap())
            .bearer_auth(refresh)
    };
    // Every bearer endpoint refuses the refresh token, and none of them
    // rotates or ends the session.
    for response in [
        request(reqwest::Method::GET, "v1/me").send().await.unwrap(),
        request(reqwest::Method::POST, "v1/session/logout")
            .send()
            .await
            .unwrap(),
        request(reqwest::Method::DELETE, "v1/me/identities/github")
            .send()
            .await
            .unwrap(),
        request(reqwest::Method::POST, "v1/me/identities/google/link")
            .json(&json!({
                "code_challenge": pkce::challenge(&new_verifier()),
                "state": "s",
                "redirect_uri": CLIENT_REDIRECT,
            }))
            .send()
            .await
            .unwrap(),
    ] {
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            response.headers()["www-authenticate"],
            r#"Bearer error="invalid_token""#
        );
    }
    let refreshed = api
        .http
        .post(api.base.join("v1/session/refresh").unwrap())
        .json(&json!({ "refresh_token": refresh }))
        .send()
        .await
        .unwrap();
    assert_eq!(refreshed.status(), StatusCode::OK, "the session is intact");
}

#[tokio::test]
async fn jwks_endpoint_publishes_the_signing_key() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let api = api(&h).await;
    let response = api
        .http
        .get(api.base.join(".well-known/jwks.json").unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "public, max-age=300");
    let jwks: intent_cloud_auth::Jwks = response.json().await.unwrap();
    let keys = intent_cloud_auth::KeySet::from_jwks(&jwks).unwrap();
    assert_eq!(keys.len(), 1);
    for key in &jwks.keys {
        assert!(
            serde_json::to_value(key).unwrap().get("d").is_none(),
            "no private part"
        );
    }
    // The access token from a sign-in verifies against it.
    let grant = sign_in(&api, "github", "gh-ada").await;
    let access = grant["access_token"].as_str().unwrap();
    let now = h.clock_now().timestamp();
    let claims =
        intent_cloud_auth::verify_account(access, &keys, intent_cloud_auth::DEFAULT_ISSUER, now)
            .unwrap();
    assert_eq!(claims.sub, grant["user"]["id"].as_str().unwrap());
    assert_eq!(claims.sid, grant["session_id"].as_str().unwrap());
    assert!(claims.exp - claims.iat <= 15 * 60);
    let post = api
        .http
        .post(api.base.join(".well-known/jwks.json").unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(post.status(), StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn org_and_tenant_lists_are_wrapped_and_the_mint_matches_the_contract() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let api = api(&h).await;
    let grant = sign_in(&api, "github", "gh-ada").await;
    let token = grant["access_token"].as_str().unwrap().to_owned();
    let call = |method, path: String, body| authed(&api, &token, method, path, body);
    let org = call(
        reqwest::Method::POST,
        "v1/orgs".into(),
        Some(json!({ "name": "Acme" })),
    )
    .await;
    let org_id = org["id"].as_str().unwrap().to_owned();
    let tenant = call(
        reqwest::Method::POST,
        "v1/tenants".into(),
        Some(json!({ "org_id": org_id, "name": "Main" })),
    )
    .await;
    let tenant_id = tenant["id"].as_str().unwrap().to_owned();
    sqlx::query("UPDATE tenant SET status = 'active' WHERE id = $1")
        .bind(&tenant_id)
        .execute(&h.pool)
        .await
        .unwrap();

    // Lists come wrapped in an object (docs/protocol/cloud-accounts.md).
    let orgs = call(reqwest::Method::GET, "v1/orgs".into(), None).await;
    assert_eq!(orgs["orgs"][0]["id"], org_id.as_str());
    assert_eq!(orgs["orgs"][0]["role"], "owner");
    let members = call(
        reqwest::Method::GET,
        format!("v1/orgs/{org_id}/members"),
        None,
    )
    .await;
    assert_eq!(members["members"][0]["role"], "owner");
    let tenants = call(reqwest::Method::GET, "v1/tenants".into(), None).await;
    assert_eq!(tenants["tenants"][0]["id"], tenant_id.as_str());
    assert_eq!(tenants["tenants"][0]["role"], "admin");
    let tenant_members = call(
        reqwest::Method::GET,
        format!("v1/tenants/{tenant_id}/members"),
        None,
    )
    .await;
    assert!(tenant_members["members"].is_array(), "{tenant_members}");

    let minted = call(
        reqwest::Method::POST,
        format!("v1/tenants/{tenant_id}/token"),
        None,
    )
    .await;
    assert!(minted["access_token"].is_string(), "{minted}");
    assert!(minted["expires_at"].is_string(), "{minted}");
    let mut fields: Vec<&str> = minted["tenant"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    fields.sort_unstable();
    assert_eq!(fields, ["host", "id", "name", "org_id", "role", "status"]);
}

/// Suspend and resume over HTTP, as docs/protocol/cloud-accounts.md
/// ("Suspending and resuming a tenant") documents them.
#[tokio::test]
async fn suspend_and_resume_over_http_match_the_contract() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    h.github.add("gh-bo", profile("1002", "bo@example.com"));
    let api = api(&h).await;
    let ada = sign_in(&api, "github", "gh-ada").await["access_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let bo = sign_in(&api, "github", "gh-bo").await["access_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let org = authed(
        &api,
        &ada,
        reqwest::Method::POST,
        "v1/orgs".into(),
        Some(json!({ "name": "Acme" })),
    )
    .await;
    let tenant = authed(
        &api,
        &ada,
        reqwest::Method::POST,
        "v1/tenants".into(),
        Some(json!({ "org_id": org["id"], "name": "Main" })),
    )
    .await;
    let tenant_id = tenant["id"].as_str().unwrap().to_owned();
    assert!(h.service.mark_tenant_provisioned(&tenant_id).await.unwrap());
    let send = |token: &str, method: reqwest::Method, path: String| {
        api.http
            .request(method, api.base.join(&path).unwrap())
            .bearer_auth(token)
            .send()
    };
    let resume = format!("v1/tenants/{tenant_id}/resume");
    let mint = format!("v1/tenants/{tenant_id}/token");

    let suspended = send(
        &ada,
        reqwest::Method::DELETE,
        format!("v1/tenants/{tenant_id}"),
    )
    .await
    .unwrap();
    assert_eq!(suspended.status(), StatusCode::NO_CONTENT);
    let refused = send(&ada, reqwest::Method::POST, mint.clone())
        .await
        .unwrap();
    assert_eq!(refused.status(), StatusCode::CONFLICT);

    // Someone outside the org: 403, and the tenant stays suspended.
    let outsider = send(&bo, reqwest::Method::POST, resume.clone())
        .await
        .unwrap();
    assert_eq!(outsider.status(), StatusCode::FORBIDDEN);
    let body: Value = outsider.json().await.unwrap();
    assert_eq!(body["error"], "forbidden");

    // Twice: the second finds it open and changes nothing.
    for _ in 0..2 {
        let resumed = send(&ada, reqwest::Method::POST, resume.clone())
            .await
            .unwrap();
        assert_eq!(resumed.status(), StatusCode::NO_CONTENT);
        assert!(resumed.bytes().await.unwrap().is_empty());
    }
    let minted = authed(&api, &ada, reqwest::Method::POST, mint, None).await;
    assert_eq!(minted["tenant"]["status"], "active");

    let wrong = send(&ada, reqwest::Method::GET, resume.clone())
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(wrong.headers()["allow"], "POST");

    sqlx::query("UPDATE tenant SET status = 'deleted' WHERE id = $1")
        .bind(&tenant_id)
        .execute(&h.pool)
        .await
        .unwrap();
    let deleted = send(&ada, reqwest::Method::POST, resume).await.unwrap();
    assert_eq!(deleted.status(), StatusCode::CONFLICT);
    let body: Value = deleted.json().await.unwrap();
    assert_eq!(body["error"], "tenant_deleted");
    assert!(body["error_description"].is_string(), "{body}");
}

/// One bearer call that must answer `200`, as JSON.
async fn authed(
    api: &Api,
    token: &str,
    method: reqwest::Method,
    path: String,
    body: Option<Value>,
) -> Value {
    let mut request = api
        .http
        .request(method, api.base.join(&path).unwrap())
        .bearer_auth(token);
    if let Some(body) = body {
        request = request.json(&body);
    }
    let response = request.send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK, "{path}");
    response.json().await.unwrap()
}

#[tokio::test]
async fn org_invites_over_http_match_the_contract() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    h.github.add("gh-bob", profile("1002", "bob@example.com"));
    h.github.add("gh-cy", profile("1003", "cy@example.com"));
    let api = api(&h).await;
    let ada = sign_in(&api, "github", "gh-ada").await["access_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let bob = sign_in(&api, "github", "gh-bob").await["access_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let cy = sign_in(&api, "github", "gh-cy").await["access_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let org = authed(
        &api,
        &ada,
        reqwest::Method::POST,
        "v1/orgs".into(),
        Some(json!({ "name": "Acme" })),
    )
    .await;
    let org_id = org["id"].as_str().unwrap().to_owned();
    let tenant = authed(
        &api,
        &ada,
        reqwest::Method::POST,
        "v1/tenants".into(),
        Some(json!({ "org_id": org_id, "name": "Main" })),
    )
    .await;
    let tenant_id = tenant["id"].as_str().unwrap().to_owned();

    let created = authed(
        &api,
        &ada,
        reqwest::Method::POST,
        format!("v1/orgs/{org_id}/invites"),
        Some(json!({
            "role": "member",
            "tenants": [{ "tenant_id": tenant_id, "role": "member" }],
            "expires_in_days": 3,
        })),
    )
    .await;
    let code = created["code"].as_str().unwrap().to_owned();
    assert!(code.starts_with("iinv_"), "{created}");
    let mut fields: Vec<&str> = created["invite"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    fields.sort_unstable();
    assert_eq!(
        fields,
        [
            "created_at",
            "created_by",
            "expires_at",
            "id",
            "org_id",
            "role",
            "tenants"
        ]
    );
    let listed = authed(
        &api,
        &ada,
        reqwest::Method::GET,
        format!("v1/orgs/{org_id}/invites"),
        None,
    )
    .await;
    assert_eq!(listed["invites"][0]["id"], created["invite"]["id"]);
    assert!(!listed.to_string().contains(&code));

    // The code goes in the body; a non-member cannot list.
    let accepted = authed(
        &api,
        &bob,
        reqwest::Method::POST,
        "v1/invites/accept".into(),
        Some(json!({ "code": code })),
    )
    .await;
    assert_eq!(accepted["org"]["id"], org_id.as_str());
    assert_eq!(accepted["org"]["role"], "member");
    assert_eq!(accepted["tenants"][0]["id"], tenant_id.as_str());
    assert_eq!(accepted["tenants"][0]["role"], "member");

    let send = |token: &str, method: reqwest::Method, path: String, body: Option<Value>| {
        let mut request = api
            .http
            .request(method, api.base.join(&path).unwrap())
            .bearer_auth(token);
        if let Some(body) = body {
            request = request.json(&body);
        }
        request.send()
    };
    let again = send(
        &cy,
        reqwest::Method::POST,
        "v1/invites/accept".into(),
        Some(json!({ "code": code })),
    )
    .await
    .unwrap();
    assert_eq!(again.status(), StatusCode::BAD_REQUEST);
    let body: Value = again.json().await.unwrap();
    assert_eq!(body["error"], "invite_invalid");

    let admin_code = authed(
        &api,
        &ada,
        reqwest::Method::POST,
        format!("v1/orgs/{org_id}/invites"),
        Some(json!({ "role": "admin" })),
    )
    .await["code"]
        .as_str()
        .unwrap()
        .to_owned();
    let member_again = send(
        &bob,
        reqwest::Method::POST,
        "v1/invites/accept".into(),
        Some(json!({ "code": admin_code })),
    )
    .await
    .unwrap();
    assert_eq!(member_again.status(), StatusCode::CONFLICT);
    let body: Value = member_again.json().await.unwrap();
    assert_eq!(body["error"], "already_member");
    let not_manager = send(
        &bob,
        reqwest::Method::GET,
        format!("v1/orgs/{org_id}/invites"),
        None,
    )
    .await
    .unwrap();
    assert_eq!(not_manager.status(), StatusCode::FORBIDDEN);

    // Revoke: 204, then 404; the code then fails.
    let pending = authed(
        &api,
        &ada,
        reqwest::Method::GET,
        format!("v1/orgs/{org_id}/invites"),
        None,
    )
    .await;
    let invite_id = pending["invites"][0]["id"].as_str().unwrap().to_owned();
    for expected in [StatusCode::NO_CONTENT, StatusCode::NOT_FOUND] {
        let revoked = send(
            &ada,
            reqwest::Method::DELETE,
            format!("v1/orgs/{org_id}/invites/{invite_id}"),
            None,
        )
        .await
        .unwrap();
        assert_eq!(revoked.status(), expected);
    }
    let revoked_code = send(
        &cy,
        reqwest::Method::POST,
        "v1/invites/accept".into(),
        Some(json!({ "code": admin_code })),
    )
    .await
    .unwrap();
    assert_eq!(revoked_code.status(), StatusCode::BAD_REQUEST);

    // Methods: a code never travels in a URL, and wrong methods are 405.
    for (method, path, allow) in [
        (reqwest::Method::GET, "v1/invites/accept".to_owned(), "POST"),
        (
            reqwest::Method::PUT,
            format!("v1/orgs/{org_id}/invites"),
            "GET, POST",
        ),
        (
            reqwest::Method::GET,
            format!("v1/orgs/{org_id}/invites/{invite_id}"),
            "DELETE",
        ),
    ] {
        let wrong = send(&ada, method, path.clone(), None).await.unwrap();
        assert_eq!(wrong.status(), StatusCode::METHOD_NOT_ALLOWED, "{path}");
        assert_eq!(wrong.headers()["allow"], allow, "{path}");
    }
    let in_url = send(
        &cy,
        reqwest::Method::POST,
        format!("v1/invites/{code}/accept"),
        None,
    )
    .await
    .unwrap();
    assert_eq!(in_url.status(), StatusCode::NOT_FOUND);
    // Unknown fields in a create are refused, not ignored.
    let typo = send(
        &ada,
        reqwest::Method::POST,
        format!("v1/orgs/{org_id}/invites"),
        Some(json!({ "role": "member", "expires_days": 3 })),
    )
    .await
    .unwrap();
    assert_eq!(typo.status(), StatusCode::BAD_REQUEST);
}
