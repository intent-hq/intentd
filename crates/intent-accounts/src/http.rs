//! The account API over HTTP (JSON). TLS ends at the load balancer in
//! front of it.
//!
//! | Method and path | Body / query | Answer |
//! |---|---|---|
//! | `GET /v1/auth/{provider}/start` | `code_challenge`, `code_challenge_method=S256`, `state`, `redirect_uri`, `device_name` | `302` to the provider |
//! | `GET /v1/auth/{provider}/callback` | from the provider | `302` to the client's `redirect_uri` with `code` and `state`, or `error` (and `existing_provider` for `link_required`) and `state` |
//! | `POST /v1/auth/token` | `{code, code_verifier}` | sign-in: `{refresh_token, session_id, refresh_expires_at, user}`; link: `{linked: true, user}` |
//! | `POST /v1/session/refresh` | `{refresh_token}` | as the token sign-in answer, with a new refresh token |
//! | `POST /v1/session/logout` | bearer | `204` |
//! | `GET /v1/me` | bearer | the user |
//! | `POST /v1/me/identities/{provider}/link` | bearer; the start parameters as JSON | `{authorize_url}` |
//! | `DELETE /v1/me/identities/{provider}` | bearer | the user |
//! | `GET /healthz` | | `200` |
//!
//! "Bearer" is `Authorization: Bearer <refresh token>`. Errors are
//! `{"error": <code>, "error_description": <text>}` with the status of
//! [`AccountError::status`]. Every answer carries `Cache-Control: no-store`.

use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;

use http_body_util::{BodyExt as _, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::header::{
    HeaderValue, AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE, LOCATION, WWW_AUTHENTICATE,
};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use serde_json::json;
use tokio::net::TcpListener;

use crate::error::AccountError;
use crate::service::{AccountService, CallbackParams, Exchange, StartRequest, TokenGrant};
use crate::Provider;

/// Largest request body accepted.
const MAX_BODY: usize = 64 * 1024;

type Body = Full<Bytes>;

/// Serves the API on `listener` until `shutdown` resolves. Connections
/// already open finish their current request.
pub async fn serve(
    listener: TcpListener,
    service: Arc<AccountService>,
    shutdown: impl Future<Output = ()>,
) {
    tokio::pin!(shutdown);
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            () = &mut shutdown => return,
        };
        let (stream, _) = match accepted {
            Ok(conn) => conn,
            Err(error) => {
                tracing::warn!(%error, "accept failed");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            }
        };
        let service = Arc::clone(&service);
        tokio::spawn(async move {
            let handler = hyper::service::service_fn(move |request| {
                let service = Arc::clone(&service);
                async move { Ok::<_, Infallible>(handle(&service, request).await) }
            });
            if let Err(error) = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), handler)
                .await
            {
                tracing::debug!(%error, "connection ended");
            }
        });
    }
}

/// Answers one request.
pub async fn handle(service: &AccountService, request: Request<Incoming>) -> Response<Body> {
    let (parts, body) = request.into_parts();
    let path = parts.uri.path().to_owned();
    let query = parts.uri.query().unwrap_or_default().to_owned();
    let segments: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    let bearer = bearer(&parts.headers);
    let method = parts.method;

    let result = match (method.clone(), segments.as_slice()) {
        (Method::GET, ["healthz"]) => Ok(text(StatusCode::OK, "ok")),
        (Method::GET, ["v1", "auth", provider, "start"]) => match parse_provider(provider) {
            Ok(provider) => start(service, provider, &query).await,
            Err(error) => Err(error),
        },
        (Method::GET, ["v1", "auth", provider, "callback"]) => match parse_provider(provider) {
            Ok(provider) => Ok(callback(service, provider, &query).await),
            Err(error) => Err(error),
        },
        (Method::POST, ["v1", "auth", "token"]) => token(service, body).await,
        (Method::POST, ["v1", "session", "refresh"]) => refresh(service, body).await,
        (Method::POST, ["v1", "session", "logout"]) => match bearer {
            Some(token) => service
                .logout(&token)
                .await
                .map(|()| empty(StatusCode::NO_CONTENT)),
            None => Err(AccountError::InvalidToken),
        },
        (Method::GET, ["v1", "me"]) => match bearer {
            Some(token) => service.me(&token).await.map(|user| ok_json(&user)),
            None => Err(AccountError::InvalidToken),
        },
        (Method::POST, ["v1", "me", "identities", provider, "link"]) => {
            link(service, bearer, provider, body).await
        }
        (Method::DELETE, ["v1", "me", "identities", provider]) => {
            match (bearer, parse_provider(provider)) {
                (None, _) => Err(AccountError::InvalidToken),
                (_, Err(error)) => Err(error),
                (Some(token), Ok(provider)) => service
                    .unlink(&token, provider)
                    .await
                    .map(|user| ok_json(&user)),
            }
        }
        _ => Ok(not_found(&method, &segments)),
    };
    let mut response = result.unwrap_or_else(|error| error_response(&error));
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn bearer(headers: &hyper::HeaderMap) -> Option<String> {
    let value = headers.get(AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    let token = token.trim();
    (scheme.eq_ignore_ascii_case("bearer") && !token.is_empty()).then(|| token.to_owned())
}

fn parse_provider(name: &str) -> Result<Provider, AccountError> {
    Provider::parse(name)
        .ok_or_else(|| AccountError::InvalidRequest(format!("unknown provider {name:?}")))
}

fn query_value(query: &str, name: &str) -> Option<String> {
    url::form_urlencoded::parse(query.as_bytes())
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.into_owned())
}

async fn start(
    service: &AccountService,
    provider: Provider,
    query: &str,
) -> Result<Response<Body>, AccountError> {
    let request = StartRequest {
        code_challenge: query_value(query, "code_challenge").unwrap_or_default(),
        code_challenge_method: query_value(query, "code_challenge_method"),
        state: query_value(query, "state").unwrap_or_default(),
        redirect_uri: query_value(query, "redirect_uri").unwrap_or_default(),
        device_name: query_value(query, "device_name"),
    };
    let url = service.start_sign_in(provider, request).await?;
    Ok(redirect(&url))
}

async fn callback(service: &AccountService, provider: Provider, query: &str) -> Response<Body> {
    let params = CallbackParams {
        state: query_value(query, "state"),
        code: query_value(query, "code"),
        error: query_value(query, "error"),
    };
    match service.callback(provider, params).await {
        Ok(url) => redirect(&url),
        // No client to send the browser back to: say so in the browser.
        Err(error) => {
            tracing::info!(%error, "sign-in callback without a live sign-in");
            text(
                StatusCode::BAD_REQUEST,
                "This sign-in link has expired or was already used. Start signing in again from the Intent app.",
            )
        }
    }
}

async fn read_json<T: for<'de> Deserialize<'de>>(body: Incoming) -> Result<T, AccountError> {
    let bytes = Limited::new(body, MAX_BODY)
        .collect()
        .await
        .map_err(|_| AccountError::InvalidRequest("request body too large or unreadable".into()))?
        .to_bytes();
    serde_json::from_slice(&bytes)
        .map_err(|e| AccountError::InvalidRequest(format!("invalid JSON body: {e}")))
}

#[derive(Deserialize)]
struct TokenBody {
    code: String,
    code_verifier: String,
}

#[derive(Deserialize)]
struct RefreshBody {
    refresh_token: String,
}

fn grant_json(grant: &TokenGrant) -> Response<Body> {
    ok_json(grant)
}

async fn token(service: &AccountService, body: Incoming) -> Result<Response<Body>, AccountError> {
    let body: TokenBody = read_json(body).await?;
    match service
        .exchange_code(&body.code, &body.code_verifier)
        .await?
    {
        Exchange::SignedIn(grant) => Ok(grant_json(&grant)),
        Exchange::Linked(user) => Ok(ok_json(&json!({ "linked": true, "user": user }))),
    }
}

async fn refresh(service: &AccountService, body: Incoming) -> Result<Response<Body>, AccountError> {
    let body: RefreshBody = read_json(body).await?;
    service
        .refresh(&body.refresh_token)
        .await
        .map(|grant| grant_json(&grant))
}

async fn link(
    service: &AccountService,
    bearer: Option<String>,
    provider: &str,
    body: Incoming,
) -> Result<Response<Body>, AccountError> {
    let token = bearer.ok_or(AccountError::InvalidToken)?;
    let provider = parse_provider(provider)?;
    let request: StartRequest = read_json(body).await?;
    let url = service.start_link(&token, provider, request).await?;
    Ok(ok_json(&json!({ "authorize_url": url })))
}

fn ok_json(value: &impl serde::Serialize) -> Response<Body> {
    json_response(StatusCode::OK, value)
}

fn json_response(status: StatusCode, value: &impl serde::Serialize) -> Response<Body> {
    let body = serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec());
    let mut response = Response::new(Full::new(Bytes::from(body)));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

fn text(status: StatusCode, message: &'static str) -> Response<Body> {
    let mut response = Response::new(Full::new(Bytes::from_static(message.as_bytes())));
    *response.status_mut() = status;
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

fn empty(status: StatusCode) -> Response<Body> {
    let mut response = Response::new(Full::new(Bytes::new()));
    *response.status_mut() = status;
    response
}

fn redirect(url: &str) -> Response<Body> {
    let mut response = empty(StatusCode::FOUND);
    match HeaderValue::from_str(url) {
        Ok(value) => {
            response.headers_mut().insert(LOCATION, value);
            response
        }
        Err(_) => error_response(&AccountError::Internal("unencodable redirect".into())),
    }
}

fn not_found(method: &Method, segments: &[&str]) -> Response<Body> {
    tracing::debug!(%method, path = segments.join("/"), "no route");
    json_response(
        StatusCode::NOT_FOUND,
        &json!({ "error": "not_found", "error_description": "no such endpoint" }),
    )
}

fn error_response(error: &AccountError) -> Response<Body> {
    if let AccountError::Internal(detail) = error {
        tracing::error!(%detail, "account API internal error");
    }
    let status = StatusCode::from_u16(error.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut response = json_response(
        status,
        &json!({ "error": error.code(), "error_description": error.public_message() }),
    );
    if status == StatusCode::UNAUTHORIZED {
        response
            .headers_mut()
            .insert(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    }
    response
}
