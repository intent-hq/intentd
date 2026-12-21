//! The account API over HTTP (JSON). TLS ends at the load balancer in
//! front of it, which also owns per-client rate limits.
//!
//! | Method and path | Body / query | Answer |
//! |---|---|---|
//! | `GET /v1/auth/{provider}/start` | `code_challenge`, `code_challenge_method=S256`, `state`, `redirect_uri`, `device_name` | `302` to the provider |
//! | `GET /v1/auth/{provider}/callback` | from the provider | `302` to the client's `redirect_uri` with `code` and `state`, or `error` (and `existing_provider` for `link_required`) and `state` |
//! | `POST /v1/auth/token` | `{code, code_verifier}` | sign-in: `{refresh_token, access_token, access_token_expires_at, token_type, session_id, refresh_expires_at, user}`; link: `{linked: true, user}` |
//! | `POST /v1/session/refresh` | `{refresh_token}` | as the token sign-in answer, with a new refresh token |
//! | `POST /v1/session/logout` | bearer | `204` |
//! | `GET /v1/orgs` | bearer | `{orgs: [org]}`: the caller's orgs with their `role` |
//! | `POST /v1/orgs` | bearer; `{name}` | the new org (caller is `owner`) |
//! | `GET /v1/orgs/{org}/members` | bearer (member) | `{members: [{user_id, display_name, avatar_url, role}]}` |
//! | `PUT /v1/orgs/{org}/members/{user}` | bearer (owner/admin); `{role}` | `204`; changes an existing member's role |
//! | `DELETE /v1/orgs/{org}/members/{user}` | bearer (owner/admin, or self) | `204` |
//! | `GET /v1/orgs/{org}/invites` | bearer (owner/admin) | `{invites: [invite]}`: pending ones |
//! | `POST /v1/orgs/{org}/invites` | bearer (owner/admin); `{role, tenants?, expires_in_days?}` | `{code, invite}`; the code is shown only here |
//! | `DELETE /v1/orgs/{org}/invites/{invite}` | bearer (owner/admin) | `204`; revokes a pending invite |
//! | `POST /v1/invites/accept` | bearer; `{code}` | `{org, tenants}`: the org joined and its tenants the caller can open |
//! | `GET /v1/tenants` | bearer | `{tenants: [tenant]}`, each `{id, org_id, name, status, host, role}` |
//! | `POST /v1/tenants` | bearer (org owner/admin); `{org_id, name}` | the new tenant (`provisioning`) |
//! | `PATCH /v1/tenants/{tenant}` | bearer (tenant admin); `{name}` | the tenant |
//! | `DELETE /v1/tenants/{tenant}` | bearer (org owner/admin) | `204`; suspends it |
//! | `POST /v1/tenants/{tenant}/resume` | bearer (org owner/admin) | `204`; resumes a suspended tenant (no change when it is not suspended; `409 tenant_deleted` when deleted) |
//! | `GET /v1/tenants/{tenant}/members` | bearer (member) | `{members: [{user_id, display_name, avatar_url, role, via_org}]}` |
//! | `PUT /v1/tenants/{tenant}/members/{user}` | bearer (tenant admin); `{role}` | `204`; the user must be in the org |
//! | `DELETE /v1/tenants/{tenant}/members/{user}` | bearer (tenant admin, or self) | `204` |
//! | `POST /v1/tenants/{tenant}/token` | bearer (member) | `{access_token, expires_at, tenant}` |
//! | `GET /.well-known/jwks.json` | | the published signing keys (`{keys}`) |
//! | `GET /v1/me` | bearer | the user |
//! | `POST /v1/me/identities/{provider}/link` | bearer; the start parameters as JSON | `{authorize_url}` |
//! | `DELETE /v1/me/identities/{provider}` | bearer | the user |
//! | `GET`/`HEAD /healthz` | | `200` while the process runs |
//! | `GET`/`HEAD /readyz` | | `200` when the account database answers, else `503` |
//!
//! "Bearer" is `Authorization: Bearer <account access token>` (the
//! `access_token` of the last sign-in or refresh). A refresh token is
//! refused there: it goes only to `/v1/session/refresh`. JSON bodies need
//! `Content-Type: application/json` and at most 64 KiB. Errors are
//! `{"error": <code>, "error_description": <text>}` with the status of
//! [`AccountError::status`]; a known path with another method is `405`
//! with `Allow`. Every answer but the JWKS (`public, max-age=300`) carries
//! `Cache-Control: no-store`.
//!
//! [`serve`] bounds slow clients (header and body read timeouts, a cap on
//! open connections), keeps idle connections open longer than the load
//! balancer in front does (see [`ConnLimits`]) and, on shutdown, lets requests in flight finish: a
//! refresh dropped after its rotation committed would make the client's
//! retry look like token reuse and end its session.

use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::{BodyExt as _, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::header::{
    HeaderMap, HeaderValue, ALLOW, AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE, LOCATION,
    WWW_AUTHENTICATE,
};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use hyper_util::server::graceful::GracefulShutdown;
use serde::Deserialize;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use crate::conn_watch::{ConnWatch, Watched};
use crate::error::AccountError;
use crate::invites::NewInvite;
use crate::orgs::OrgRole;
use crate::service::{AccountService, CallbackParams, Exchange, StartRequest, TokenGrant};
pub use crate::ConnLimits;
use crate::Provider;
use intent_cloud_auth::TenantRole;

/// Largest request body accepted.
const MAX_BODY: usize = 64 * 1024;
/// Most connections open at once; further accepts wait for a free slot.
const MAX_CONNECTIONS: usize = 1024;
/// A request's body must arrive within this.
const BODY_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// On shutdown, how long requests in flight get to finish.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(20);

type Body = Full<Bytes>;

/// [`serve_with`] the default [`ConnLimits`].
pub async fn serve(
    listener: TcpListener,
    service: Arc<AccountService>,
    shutdown: impl Future<Output = ()>,
) {
    serve_with(listener, service, ConnLimits::default(), shutdown).await;
}

/// Serves the API on `listener` until `shutdown` resolves, then stops
/// accepting, lets each open connection finish its current request (up to
/// [`SHUTDOWN_GRACE`]), and returns. Connections close on the `limits`
/// deadlines.
pub async fn serve_with(
    listener: TcpListener,
    service: Arc<AccountService>,
    limits: ConnLimits,
    shutdown: impl Future<Output = ()>,
) {
    let graceful = GracefulShutdown::new();
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    tokio::pin!(shutdown);
    loop {
        let permit = tokio::select! {
            permit = Arc::clone(&slots).acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => break,
            },
            () = &mut shutdown => break,
        };
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            () = &mut shutdown => break,
        };
        let (stream, _) = match accepted {
            Ok(conn) => conn,
            Err(error) => {
                tracing::warn!(%error, "accept failed");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let watch = ConnWatch::new(limits);
        let service = Arc::clone(&service);
        let on_request = Arc::clone(&watch);
        let handler = hyper::service::service_fn(move |request| {
            let service = Arc::clone(&service);
            let watch = Arc::clone(&on_request);
            async move {
                watch.request_started();
                let response = handle(&service, request).await;
                watch.request_finished();
                Ok::<_, Infallible>(response)
            }
        });
        // hyper's header-read timer also runs while the connection is idle,
        // so it is off; `watch` keeps both deadlines (see `conn_watch`).
        let mut builder = hyper::server::conn::http1::Builder::new();
        builder.header_read_timeout(None);
        let io = TokioIo::new(Watched::new(stream, Arc::clone(&watch)));
        let connection = graceful.watch(builder.serve_connection(io, handler));
        tokio::spawn(async move {
            let _permit = permit;
            tokio::select! {
                ended = connection => if let Err(error) = ended {
                    tracing::debug!(%error, "connection ended");
                },
                () = watch.expired() => tracing::debug!("connection timed out"),
            }
        });
    }
    drop(listener);
    tokio::select! {
        () = graceful.shutdown() => tracing::info!("connections drained"),
        () = tokio::time::sleep(SHUTDOWN_GRACE) => {
            tracing::warn!("shutdown grace over; dropping connections still open");
        }
    }
}

/// Answers one request.
pub async fn handle(service: &AccountService, request: Request<Incoming>) -> Response<Body> {
    let (parts, body) = request.into_parts();
    let path = parts.uri.path().to_owned();
    let query = parts.uri.query().unwrap_or_default().to_owned();
    // Exactly one leading slash: `//v1/me` is not `/v1/me`.
    let segments: Vec<&str> = path.strip_prefix('/').unwrap_or("").split('/').collect();
    let bearer = bearer(&parts.headers);
    let headers = parts.headers;
    let method = parts.method;

    let result = match (&method, segments.as_slice()) {
        (&Method::GET | &Method::HEAD, ["healthz"]) => Ok(text(StatusCode::OK, "ok")),
        (&Method::GET | &Method::HEAD, ["readyz"]) => match service.ready().await {
            Ok(()) => Ok(text(StatusCode::OK, "ok")),
            Err(error) => {
                tracing::debug!(%error, "not ready");
                Ok(text(StatusCode::SERVICE_UNAVAILABLE, "not ready"))
            }
        },
        (&Method::GET | &Method::HEAD, [".well-known", "jwks.json"]) => {
            service.jwks().await.map(|jwks| {
                let mut response = ok_json(&jwks);
                response.headers_mut().insert(
                    CACHE_CONTROL,
                    HeaderValue::from_static("public, max-age=300"),
                );
                response
            })
        }
        (&Method::GET, ["v1", "auth", provider, "start"]) => match parse_provider(provider) {
            Ok(provider) => start(service, provider, &query).await,
            Err(error) => Err(error),
        },
        (&Method::GET, ["v1", "auth", provider, "callback"]) => match parse_provider(provider) {
            Ok(provider) => Ok(callback(service, provider, &query).await),
            Err(error) => Err(error),
        },
        (&Method::POST, ["v1", "auth", "token"]) => token(service, &headers, body).await,
        (&Method::POST, ["v1", "session", "refresh"]) => refresh(service, &headers, body).await,
        (&Method::POST, ["v1", "session", "logout"]) => match &bearer {
            Some(token) => service
                .logout(token)
                .await
                .map(|()| empty(StatusCode::NO_CONTENT)),
            None => Err(AccountError::InvalidToken),
        },
        (&Method::GET, ["v1", "me"]) => match &bearer {
            Some(token) => service.me(token).await.map(|user| ok_json(&user)),
            None => Err(AccountError::InvalidToken),
        },
        (&Method::POST, ["v1", "me", "identities", provider, "link"]) => {
            link(service, bearer.as_deref(), provider, &headers, body).await
        }
        (&Method::DELETE, ["v1", "me", "identities", provider]) => {
            match (&bearer, parse_provider(provider)) {
                (None, _) => Err(AccountError::InvalidToken),
                (_, Err(error)) => Err(error),
                (Some(token), Ok(provider)) => service
                    .unlink(token, provider)
                    .await
                    .map(|user| ok_json(&user)),
            }
        }
        (_, ["v1", "orgs" | "tenants" | "invites", ..]) if allowed_methods(&segments).is_some() => {
            match &bearer {
                Some(token) => orgs_route(service, token, &method, &segments, &headers, body).await,
                None => Err(AccountError::InvalidToken),
            }
        }
        _ => Ok(match allowed_methods(&segments) {
            Some(allowed) => method_not_allowed(allowed),
            None => not_found(&method, &segments),
        }),
    };
    let mut response = result.unwrap_or_else(|error| error_response(&error));
    if response.status() == StatusCode::UNAUTHORIZED {
        // RFC 6750 §3: name the error only when a token was presented.
        let challenge = if bearer.is_some() {
            r#"Bearer error="invalid_token""#
        } else {
            "Bearer"
        };
        response
            .headers_mut()
            .insert(WWW_AUTHENTICATE, HeaderValue::from_static(challenge));
    }
    if !response.headers().contains_key(CACHE_CONTROL) {
        response
            .headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    response
}

/// The methods a known path answers, for a `405`.
fn allowed_methods(segments: &[&str]) -> Option<&'static str> {
    match segments {
        ["healthz" | "readyz"] | [".well-known", "jwks.json"] => Some("GET, HEAD"),
        ["v1", "auth", _, "start" | "callback"]
        | ["v1", "me"]
        | ["v1", "orgs" | "tenants", _, "members"] => Some("GET"),
        ["v1", "auth", "token"]
        | ["v1", "session", "refresh" | "logout"]
        | ["v1", "me", "identities", _, "link"]
        | ["v1", "tenants", _, "token" | "resume"]
        | ["v1", "invites", "accept"] => Some("POST"),
        ["v1", "me", "identities", _] | ["v1", "orgs", _, "invites", _] => Some("DELETE"),
        ["v1", "orgs" | "tenants"] | ["v1", "orgs", _, "invites"] => Some("GET, POST"),
        ["v1", "orgs" | "tenants", _, "members", _] => Some("PUT, DELETE"),
        ["v1", "tenants", _] => Some("PATCH, DELETE"),
        _ => None,
    }
}

fn bearer(headers: &HeaderMap) -> Option<String> {
    let value = headers.get(AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    let token = token.trim();
    (scheme.eq_ignore_ascii_case("bearer") && !token.is_empty()).then(|| token.to_owned())
}

fn parse_provider(name: &str) -> Result<Provider, AccountError> {
    Provider::parse(name).ok_or_else(|| AccountError::InvalidRequest("unknown provider".into()))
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
    // No client to send the browser back to: say why in the browser.
    match service.callback(provider, params).await {
        Ok(url) => redirect(&url),
        Err(AccountError::InvalidRequest(reason)) => {
            tracing::info!(%reason, "sign-in callback without a live sign-in");
            text(
                StatusCode::BAD_REQUEST,
                "This sign-in link has expired or was already used. Start signing in again from the Intent app.",
            )
        }
        Err(error) => {
            tracing::error!(%error, provider = provider.as_str(), "sign-in callback failed");
            text(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Signing in failed on our side. Try again from the Intent app in a moment.",
            )
        }
    }
}

async fn read_json<T: for<'de> Deserialize<'de>>(
    headers: &HeaderMap,
    body: Incoming,
) -> Result<T, AccountError> {
    let json = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("application/json"));
    if !json {
        return Err(AccountError::InvalidRequest(
            "Content-Type must be application/json".into(),
        ));
    }
    let bytes = tokio::time::timeout(BODY_READ_TIMEOUT, Limited::new(body, MAX_BODY).collect())
        .await
        .map_err(|_| AccountError::InvalidRequest("request body took too long".into()))?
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

async fn token(
    service: &AccountService,
    headers: &HeaderMap,
    body: Incoming,
) -> Result<Response<Body>, AccountError> {
    let body: TokenBody = read_json(headers, body).await?;
    match service
        .exchange_code(&body.code, &body.code_verifier)
        .await?
    {
        Exchange::SignedIn(grant) => Ok(grant_json(&grant)),
        Exchange::Linked(user) => Ok(ok_json(&json!({ "linked": true, "user": user }))),
    }
}

async fn refresh(
    service: &AccountService,
    headers: &HeaderMap,
    body: Incoming,
) -> Result<Response<Body>, AccountError> {
    let body: RefreshBody = read_json(headers, body).await?;
    service
        .refresh(&body.refresh_token)
        .await
        .map(|grant| grant_json(&grant))
}

async fn link(
    service: &AccountService,
    bearer: Option<&str>,
    provider: &str,
    headers: &HeaderMap,
    body: Incoming,
) -> Result<Response<Body>, AccountError> {
    let token = bearer.ok_or(AccountError::InvalidToken)?;
    let provider = parse_provider(provider)?;
    let request: StartRequest = read_json(headers, body).await?;
    let url = service.start_link(token, provider, request).await?;
    Ok(ok_json(&json!({ "authorize_url": url })))
}

#[derive(Deserialize)]
struct NameBody {
    name: String,
}

#[derive(Deserialize)]
struct NewTenantBody {
    org_id: String,
    name: String,
}

#[derive(Deserialize)]
struct CodeBody {
    code: String,
}

#[derive(Deserialize)]
struct RoleBody<R> {
    role: R,
}

/// The org and tenant endpoints; `segments` matched [`allowed_methods`].
async fn orgs_route(
    service: &AccountService,
    token: &str,
    method: &Method,
    segments: &[&str],
    headers: &HeaderMap,
    body: Incoming,
) -> Result<Response<Body>, AccountError> {
    let done = || empty(StatusCode::NO_CONTENT);
    match (method, segments) {
        (&Method::GET, ["v1", "orgs"]) => service
            .list_orgs(token)
            .await
            .map(|v| ok_json(&json!({ "orgs": v }))),
        (&Method::POST, ["v1", "orgs"]) => {
            let body: NameBody = read_json(headers, body).await?;
            service
                .create_org(token, &body.name)
                .await
                .map(|v| ok_json(&v))
        }
        (&Method::GET, ["v1", "orgs", org, "members"]) => service
            .org_members(token, org)
            .await
            .map(|v| ok_json(&json!({ "members": v }))),
        (&Method::PUT, ["v1", "orgs", org, "members", user]) => {
            let body: RoleBody<OrgRole> = read_json(headers, body).await?;
            service
                .set_org_role(token, org, user, body.role)
                .await
                .map(|()| done())
        }
        (&Method::DELETE, ["v1", "orgs", org, "members", user]) => service
            .remove_org_member(token, org, user)
            .await
            .map(|()| done()),
        (&Method::GET, ["v1", "orgs", org, "invites"]) => service
            .list_invites(token, org)
            .await
            .map(|v| ok_json(&json!({ "invites": v }))),
        (&Method::POST, ["v1", "orgs", org, "invites"]) => {
            let body: NewInvite = read_json(headers, body).await?;
            service
                .create_invite(token, org, body)
                .await
                .map(|v| ok_json(&v))
        }
        (&Method::DELETE, ["v1", "orgs", org, "invites", invite]) => service
            .revoke_invite(token, org, invite)
            .await
            .map(|()| done()),
        (&Method::POST, ["v1", "invites", "accept"]) => {
            let body: CodeBody = read_json(headers, body).await?;
            service
                .accept_invite(token, &body.code)
                .await
                .map(|v| ok_json(&v))
        }
        (&Method::GET, ["v1", "tenants"]) => service
            .list_tenants(token)
            .await
            .map(|v| ok_json(&json!({ "tenants": v }))),
        (&Method::POST, ["v1", "tenants"]) => {
            let body: NewTenantBody = read_json(headers, body).await?;
            service
                .create_tenant(token, &body.org_id, &body.name)
                .await
                .map(|v| ok_json(&v))
        }
        (&Method::PATCH, ["v1", "tenants", tenant]) => {
            let body: NameBody = read_json(headers, body).await?;
            service
                .rename_tenant(token, tenant, &body.name)
                .await
                .map(|v| ok_json(&v))
        }
        (&Method::DELETE, ["v1", "tenants", tenant]) => {
            service.suspend_tenant(token, tenant).await.map(|()| done())
        }
        (&Method::POST, ["v1", "tenants", tenant, "resume"]) => {
            service.resume_tenant(token, tenant).await.map(|()| done())
        }
        (&Method::GET, ["v1", "tenants", tenant, "members"]) => service
            .tenant_members(token, tenant)
            .await
            .map(|v| ok_json(&json!({ "members": v }))),
        (&Method::PUT, ["v1", "tenants", tenant, "members", user]) => {
            let body: RoleBody<TenantRole> = read_json(headers, body).await?;
            service
                .set_tenant_member(token, tenant, user, body.role)
                .await
                .map(|()| done())
        }
        (&Method::DELETE, ["v1", "tenants", tenant, "members", user]) => service
            .remove_tenant_member(token, tenant, user)
            .await
            .map(|()| done()),
        (&Method::POST, ["v1", "tenants", tenant, "token"]) => service
            .mint_tenant_token(token, tenant)
            .await
            .map(|v| ok_json(&v)),
        _ => Ok(method_not_allowed(
            allowed_methods(segments).unwrap_or("GET"),
        )),
    }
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

fn method_not_allowed(allowed: &'static str) -> Response<Body> {
    let mut response = json_response(
        StatusCode::METHOD_NOT_ALLOWED,
        &json!({ "error": "method_not_allowed", "error_description": "method not allowed here" }),
    );
    response
        .headers_mut()
        .insert(ALLOW, HeaderValue::from_static(allowed));
    response
}

fn error_response(error: &AccountError) -> Response<Body> {
    if let AccountError::Internal(detail) = error {
        tracing::error!(%detail, "account API internal error");
    }
    let status = StatusCode::from_u16(error.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    json_response(
        status,
        &json!({ "error": error.code(), "error_description": error.public_message() }),
    )
}
