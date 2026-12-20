//! The account API over HTTP: routing, status codes, headers. Needs
//! `--features postgres` and Postgres (see common).

#![cfg(feature = "postgres")]

mod common;

use std::sync::Arc;

use common::{new_verifier, profile, Harness, CLIENT_REDIRECT, CLIENT_STATE};
use intent_accounts::{pkce, Provider};
use reqwest::{redirect::Policy, StatusCode};
use serde_json::{json, Value};
use url::Url;

struct Api {
    base: Url,
    http: reqwest::Client,
    _stop: tokio::sync::oneshot::Sender<()>,
}

async fn api(h: &Harness) -> Api {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let service = Arc::clone(&h.service);
    tokio::spawn(intent_accounts::http::serve(listener, service, async {
        let _ = stopped.await;
    }));
    Api {
        base,
        http: reqwest::Client::builder()
            .redirect(Policy::none())
            .build()
            .unwrap(),
        _stop: stop,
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
    assert_eq!(grant["user"]["identities"][0]["provider"], "github");

    let me = api
        .http
        .get(api.base.join("v1/me").unwrap())
        .bearer_auth(&token)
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
    let token = again["refresh_token"].as_str().unwrap();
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
    let token = grant["refresh_token"].as_str().unwrap();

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
