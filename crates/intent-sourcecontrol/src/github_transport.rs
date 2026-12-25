//! Octocrab's standard transport stack with accounting immediately above the
//! socket client, below retry/redirect. The pool/timeouts/auth policy are shared;
//! only the cheap buffered facade captures a task's attribution on each call.
use crate::{
    error::{Error, Result},
    github::{CONNECT_TIMEOUT, READ_WRITE_TIMEOUT},
    traffic::{self, Operation},
};
use http::{HeaderValue, Uri};
use http_body_util::BodyExt;
use hyper_rustls::MaybeHttpsStream;
use hyper_util::{
    client::legacy::{
        connect::{
            proxy::{SocksV4, SocksV5, Tunnel},
            HttpConnector,
        },
        Client,
    },
    client::proxy::matcher::Matcher,
    rt::{TokioExecutor, TokioIo},
};
use octocrab::{
    service::middleware::{
        auth_header::AuthHeaderLayer, base_uri::BaseUriLayer, extra_headers::ExtraHeadersLayer,
        retry::RetryConfig,
    },
    OctoBody,
};
use std::{future::Future, pin::Pin, sync::Arc, task::Poll};
use tower::{Layer, Service, ServiceExt};

type Pool =
    Client<hyper_timeout::TimeoutConnector<hyper_rustls::HttpsConnector<ProxyConnector>>, OctoBody>;

type BoxError = Box<dyn std::error::Error + Send + Sync>;
type ProxyStream = MaybeHttpsStream<TokioIo<tokio::net::TcpStream>>;

/// TCP connector that honors the standard proxy env (`HTTPS_PROXY`,
/// `HTTP_PROXY`, `ALL_PROXY`, `NO_PROXY`, read when the transport is built)
/// like reqwest and `git` do. A proxied host gets an HTTP `CONNECT` tunnel
/// (over TLS to an `https://` proxy) or a SOCKS handshake, so TLS to GitHub
/// and the bearer token stay end to end.
#[derive(Clone)]
struct ProxyConnector {
    direct: HttpConnector,
    to_proxy: hyper_rustls::HttpsConnector<HttpConnector>,
    proxies: Arc<Matcher>,
    egress_policy: intent_core::EgressPolicy,
}

impl Service<Uri> for ProxyConnector {
    type Response = ProxyStream;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = std::result::Result<ProxyStream, BoxError>> + Send>>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<std::result::Result<(), BoxError>> {
        if self.egress_policy.is_restricted() {
            return Poll::Ready(Ok(()));
        }
        self.direct.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, dst: Uri) -> Self::Future {
        if self.egress_policy.is_restricted() {
            let policy = self.egress_policy.clone();
            return Box::pin(async move {
                // Restricted orchestrator / cloud policy: never consult ambient
                // proxy env vars, resolve DNS once, validate every IP against
                // EgressPolicy (including redirect hops), and dial the validated
                // SocketAddr list directly so DNS rebinding cannot occur.
                let addrs = crate::egress_http::resolve_and_check_uri(&dst, &policy)
                    .await
                    .map_err(|msg| -> BoxError { std::io::Error::other(msg).into() })?;
                let stream = tokio::net::TcpStream::connect(&addrs[..]).await?;
                let _ = stream.set_nodelay(true);
                Ok::<_, BoxError>(MaybeHttpsStream::Http(TokioIo::new(stream)))
            });
        }
        let Some(proxy) = self.proxies.intercept(&dst) else {
            let connecting = self.direct.call(dst);
            return Box::pin(async move {
                Ok::<_, BoxError>(MaybeHttpsStream::Http(connecting.await?))
            });
        };
        // The tunnels default a portless target to 443; keep plain HTTP on 80.
        let dst = match (dst.scheme_str(), dst.port(), dst.host()) {
            (Some("http"), None, Some(host)) => format!("http://{host}:80").parse().unwrap_or(dst),
            _ => dst,
        };
        let proxy_uri = || proxy.uri().clone();
        match proxy.uri().scheme_str() {
            Some("http" | "https") => {
                let mut tunnel = Tunnel::new(proxy_uri(), self.to_proxy.clone());
                if let Some(auth) = proxy.basic_auth() {
                    tunnel = tunnel.with_auth(auth.clone());
                }
                let connecting = tunnel.call(dst);
                Box::pin(async move { Ok::<_, BoxError>(connecting.await?) })
            }
            Some(scheme @ ("socks5" | "socks5h")) => {
                let mut socks =
                    SocksV5::new(proxy_uri(), self.direct.clone()).local_dns(scheme == "socks5");
                if let Some((user, pass)) = proxy.raw_auth() {
                    socks = socks.with_auth(user.to_owned(), pass.to_owned());
                }
                let connecting = socks.call(dst);
                Box::pin(
                    async move { Ok::<_, BoxError>(MaybeHttpsStream::Http(connecting.await?)) },
                )
            }
            Some(scheme @ ("socks4" | "socks4a")) => {
                let connecting = SocksV4::new(proxy_uri(), self.direct.clone())
                    .local_dns(scheme == "socks4")
                    .call(dst);
                Box::pin(
                    async move { Ok::<_, BoxError>(MaybeHttpsStream::Http(connecting.await?)) },
                )
            }
            other => {
                let error = format!("unsupported proxy scheme {other:?}");
                Box::pin(async move { Err(error.into()) })
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum AttemptError {
    #[error(transparent)]
    Transport(#[from] hyper_util::client::legacy::Error),
    #[error("background forge request budget exhausted")]
    Denied,
}

/// Delegate all real responses/errors to Octocrab's unchanged policy. A local
/// admission refusal is not a failed transport attempt and must not be retried.
#[derive(Clone)]
struct AdmittedRetry {
    policy: RetryConfig,
    admission: Option<crate::request_budget::Admission>,
}

/// A retry admitted while its previous response is still available. Consumed
/// by the counted service; deliberately not copied by `clone_request`.
#[derive(Clone)]
struct AdmittedAttempt;

impl<B> tower::retry::Policy<http::Request<OctoBody>, http::Response<B>, AttemptError>
    for AdmittedRetry
{
    type Future = <RetryConfig as tower::retry::Policy<
        http::Request<OctoBody>,
        http::Response<B>,
        hyper_util::client::legacy::Error,
    >>::Future;

    fn retry(
        &mut self,
        req: &mut http::Request<OctoBody>,
        result: &mut std::result::Result<http::Response<B>, AttemptError>,
    ) -> Option<Self::Future> {
        let mut transport = match std::mem::replace(result, Err(AttemptError::Denied)) {
            Ok(response) => Ok(response),
            Err(AttemptError::Transport(error)) => Err(error),
            Err(AttemptError::Denied) => return None,
        };
        let retry = self.policy.retry(req, &mut transport);
        *result = transport.map_err(AttemptError::Transport);
        if retry.is_some() {
            if let Some(admit) = &self.admission {
                // Refuse before Tower discards the response for the next
                // attempt, preserving quota status/body for normal decoding.
                if !admit() {
                    return None;
                }
                req.extensions_mut().insert(AdmittedAttempt);
            }
        }
        retry
    }

    fn clone_request(&mut self, req: &http::Request<OctoBody>) -> Option<http::Request<OctoBody>> {
        <RetryConfig as tower::retry::Policy<
            _,
            http::Response<B>,
            hyper_util::client::legacy::Error,
        >>::clone_request(&mut self.policy, req)
    }
}

/// The socket pool every GitHub client shares: TLS over the proxy-aware
/// connector, with connect/read/write timeouts.
fn proxied_pool(
    connect_timeout: std::time::Duration,
    read_write_timeout: std::time::Duration,
    proxies: Matcher,
    egress_policy: intent_core::EgressPolicy,
) -> Result<Pool> {
    let mut direct = HttpConnector::new();
    direct.enforce_http(false);
    let tls = || {
        hyper_rustls::HttpsConnectorBuilder::new()
            .with_native_roots()
            .map_err(|_| Error::Config("cannot load TLS roots".into()))
            .map(|builder| builder.https_or_http().enable_http1())
    };
    let connector = tls()?.wrap_connector(ProxyConnector {
        direct: direct.clone(),
        to_proxy: tls()?.wrap_connector(direct),
        proxies: Arc::new(proxies),
        egress_policy,
    });
    let mut connector = hyper_timeout::TimeoutConnector::new(connector);
    connector.set_connect_timeout(Some(connect_timeout));
    connector.set_read_timeout(Some(read_write_timeout));
    connector.set_write_timeout(Some(read_write_timeout));
    Ok(Client::builder(TokioExecutor::new()).build(connector))
}

/// The unauthenticated device-flow login client for `base` (github.com in
/// production): the shared proxy-aware pool, `Accept: application/json` as
/// octocrab's `authenticate_as_device` requires, and octocrab's default
/// retries and redirect following.
pub(crate) fn login_client_with_egress(
    base: &str,
    egress_policy: intent_core::EgressPolicy,
) -> Result<octocrab::Octocrab> {
    login_client_with(
        base,
        CONNECT_TIMEOUT,
        READ_WRITE_TIMEOUT,
        Matcher::from_env(),
        egress_policy,
    )
}

fn login_client_with(
    base: &str,
    connect_timeout: std::time::Duration,
    read_write_timeout: std::time::Duration,
    proxies: Matcher,
    egress_policy: intent_core::EgressPolicy,
) -> Result<octocrab::Octocrab> {
    let base: Uri = base
        .parse()
        .map_err(|e| Error::Config(format!("invalid github login base uri: {e}")))?;
    let pool = proxied_pool(connect_timeout, read_write_timeout, proxies, egress_policy)?;
    let retry = tower::retry::Retry::new(RetryConfig::Simple(3), pool);
    let redirects = redirect_layer().layer(retry);
    let headers = ExtraHeadersLayer::new(Arc::new(vec![
        (
            http::header::USER_AGENT,
            HeaderValue::from_static("octocrab"),
        ),
        (
            http::header::ACCEPT,
            HeaderValue::from_static("application/json"),
        ),
    ]))
    .layer(redirects);
    let service = BaseUriLayer::new(base).layer(headers);
    octocrab::OctocrabBuilder::new_empty()
        .with_service(service.map_err(|e| -> BoxError { Box::new(e) }))
        .with_auth(octocrab::AuthState::None)
        .build()
        .map_err(|e| Error::Config(format!("github login client: {e}")))
}

pub(crate) struct Transport {
    pool: Pool,
    base: Uri,
    auth: Option<HeaderValue>,
}

impl Transport {
    #[cfg(test)]
    pub fn new(token: Option<&str>, base: Option<&str>) -> Result<Self> {
        Self::new_with_egress(token, base, intent_core::EgressPolicy::Unrestricted)
    }

    pub fn new_with_egress(
        token: Option<&str>,
        base: Option<&str>,
        egress_policy: intent_core::EgressPolicy,
    ) -> Result<Self> {
        Self::with_timeouts(
            token,
            base,
            CONNECT_TIMEOUT,
            READ_WRITE_TIMEOUT,
            Matcher::from_env(),
            egress_policy,
        )
    }

    fn with_timeouts(
        token: Option<&str>,
        base: Option<&str>,
        connect_timeout: std::time::Duration,
        read_write_timeout: std::time::Duration,
        proxies: Matcher,
        egress_policy: intent_core::EgressPolicy,
    ) -> Result<Self> {
        let base: Uri = base
            .unwrap_or("https://api.github.com")
            .parse()
            .map_err(|_| Error::Config("invalid github apiBaseUrl".into()))?;
        let auth = token
            .map(|t| HeaderValue::from_str(&format!("Bearer {t}")))
            .transpose()
            .map_err(|_| Error::Config("invalid github credential header".into()))?;
        Ok(Self {
            pool: proxied_pool(connect_timeout, read_write_timeout, proxies, egress_policy)?,
            base,
            auth,
        })
    }

    pub fn client(
        &self,
        quota_probe: bool,
        operation_override: Option<Operation>,
    ) -> octocrab::Octocrab {
        self.client_with_retry_policy(quota_probe, operation_override, !quota_probe)
    }

    /// Optional ancestry reads get one attempt; the next bounded full refresh
    /// is their retry. Keep normal PR accounting and quota admission intact.
    pub fn comparison_client(&self) -> octocrab::Octocrab {
        self.client_with_retry_policy(false, Some(Operation::PrDetail), false)
    }

    fn client_with_retry_policy(
        &self,
        quota_probe: bool,
        operation_override: Option<Operation>,
        retry_errors: bool,
    ) -> octocrab::Octocrab {
        let pool = self.pool.clone();
        let graphql_path = format!("{}/graphql", self.base.path().trim_end_matches('/'));
        // Octocrab buffers requests on another task; capture before that hop.
        let context = traffic::context();
        let admission = crate::request_budget::current();
        let retry_admission = admission.clone();
        let terminal_denial = crate::request_budget::terminal_denial();
        let counted = tower::service_fn(move |mut request: http::Request<OctoBody>| {
            let mut pool = pool.clone();
            let admission = admission.clone();
            let terminal_denial = terminal_denial.clone();
            let mut context = context.clone();
            let (operation, graphql, page, continuation) =
                classify(request.uri(), request.method(), quota_probe, &graphql_path);
            let operation = operation_override.unwrap_or(operation);
            let page = page && operation != Operation::Other && operation != Operation::QuotaProbe;
            context.continuation |= continuation;
            async move {
                if request
                    .extensions_mut()
                    .remove::<AdmittedAttempt>()
                    .is_none()
                    && admission.as_ref().is_some_and(|admit| !admit())
                {
                    if let Some(denied) = terminal_denial {
                        denied.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                    return Err(AttemptError::Denied);
                }
                context.start(operation, graphql, page);
                let result = pool.call(request).await;
                context.finish(
                    operation,
                    result.as_ref().ok().map(|r| (r.status(), r.headers())),
                );
                result.map_err(AttemptError::Transport).map(|response| {
                    response.map(|body| {
                        // Bodies are consumed after the service future (and often
                        // its caller scope) ends. Observe errors without buffering
                        // or turning a failed body into another HTTP attempt.
                        let mut reported = false;
                        body.map_err(move |error| {
                            if !reported {
                                context.body_failed(operation);
                                reported = true;
                            }
                            error
                        })
                    })
                })
            }
        });
        // Match Octocrab's existing retry policy, including no retries for
        // the gate-owned quota probes. Every retry enters `counted` separately.
        let retry = tower::retry::Retry::new(
            AdmittedRetry {
                policy: if retry_errors {
                    RetryConfig::Simple(3)
                } else {
                    RetryConfig::None
                },
                admission: retry_admission,
            },
            counted,
        );
        let redirects = redirect_layer().layer(retry);
        let headers = ExtraHeadersLayer::new(Arc::new(vec![(
            http::header::USER_AGENT,
            HeaderValue::from_static("octocrab"),
        )]))
        .layer(redirects);
        let base = BaseUriLayer::new(self.base.clone()).layer(headers);
        let auth = AuthHeaderLayer::new(
            self.auth.clone(),
            self.base.clone(),
            "https://uploads.github.com".parse().unwrap(),
        )
        .layer(base);
        // The builder maps response bodies and transport errors just as the
        // default builder does; preserve the original concrete transport error.
        octocrab::OctocrabBuilder::new_empty()
            .with_service(
                auth.map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                    match e {
                        AttemptError::Transport(error) => Box::new(error),
                        AttemptError::Denied => Box::new(AttemptError::Denied),
                    }
                }),
            )
            .with_auth(octocrab::AuthState::None)
            .build()
            .unwrap()
    }
}

/// Follow redirects with tower-http's `Standard` policy (at most 20 hops,
/// credentials dropped cross-origin). Kept at tower-http 0.6 parity: request
/// extensions set above this layer (by octocrab or the outer layers) are not
/// replayed on redirected hops; 0.7 replays them by default. `AdmittedAttempt`
/// is unaffected either way: `AdmittedRetry` inserts it below this layer.
fn redirect_layer() -> tower_http::follow_redirect::FollowRedirectLayer {
    tower_http::follow_redirect::FollowRedirectLayer::new().preserve_extensions(false)
}

fn classify(
    uri: &Uri,
    method: &http::Method,
    probe: bool,
    graphql_path: &str,
) -> (Operation, bool, bool, bool) {
    let path = uri.path();
    let graphql = path == graphql_path;
    let parts: Vec<_> = path.split('/').filter(|s| !s.is_empty()).collect();
    let suffix = parts
        .iter()
        .position(|p| *p == "repos")
        .and_then(|i| parts.get(i + 3..));
    let operation = if probe {
        Operation::QuotaProbe
    } else if graphql {
        Operation::PrDetail
    } else if *method != http::Method::GET {
        Operation::Other
    } else {
        match suffix {
            Some(["pulls"]) => Operation::Discovery,
            Some(["rules", "branches", ..] | ["branches", _, "protection", ..]) => Operation::Rules,
            Some(
                ["pulls", _, ..]
                | ["issues", _, "comments", ..]
                | ["commits", _, "check-runs" | "status", ..],
            ) => Operation::PrDetail,
            _ => Operation::Other,
        }
    };
    let page = uri
        .query()
        .and_then(|q| q.split('&').find_map(|p| p.strip_prefix("page=")))
        .and_then(|v| v.parse::<u64>().ok());
    (
        operation,
        graphql,
        graphql || page.is_some(),
        page.is_some_and(|p| p > 1),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::traffic::{with_caller, with_traffic, Caller, Traffic};
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    async fn request(stream: &mut TcpStream) -> Option<String> {
        let mut bytes = Vec::new();
        loop {
            let mut byte = [0];
            if stream.read(&mut byte).await.ok()? == 0 {
                return None;
            }
            bytes.push(byte[0]);
            if bytes.ends_with(b"\r\n\r\n") {
                return String::from_utf8(bytes).ok();
            }
        }
    }

    /// Pins the redirect behaviour the transport relied on under tower-http
    /// 0.6: extensions are never replayed on a redirected hop, `Authorization`
    /// follows a same-origin redirect and is dropped on a cross-origin one.
    #[tokio::test]
    async fn redirect_layer_drops_extensions_and_cross_origin_credentials() {
        #[derive(Clone)]
        struct Marker;
        type Seen = Arc<std::sync::Mutex<Vec<(String, bool, Option<String>)>>>;
        let seen: Seen = Arc::default();
        let log = seen.clone();
        let inner = tower::service_fn(move |request: http::Request<String>| {
            let log = log.clone();
            async move {
                let uri = request.uri().to_string();
                log.lock().unwrap().push((
                    uri.clone(),
                    request.extensions().get::<Marker>().is_some(),
                    request
                        .headers()
                        .get(http::header::AUTHORIZATION)
                        .map(|v| v.to_str().unwrap().to_owned()),
                ));
                let location = match uri.as_str() {
                    "https://api.example/old" => Some("https://api.example/new"),
                    "https://api.example/new" => Some("https://other.example/final"),
                    _ => None,
                };
                let mut response = http::Response::builder();
                response = match location {
                    Some(to) => response
                        .status(http::StatusCode::MOVED_PERMANENTLY)
                        .header(http::header::LOCATION, to),
                    None => response.status(http::StatusCode::OK),
                };
                Ok::<_, std::convert::Infallible>(response.body(String::new()).unwrap())
            }
        });
        let mut service = redirect_layer().layer(inner);
        let mut request = http::Request::get("https://api.example/old")
            .header(http::header::AUTHORIZATION, "Bearer t")
            .body(String::new())
            .unwrap();
        request.extensions_mut().insert(Marker);
        let response = tower::ServiceExt::oneshot(&mut service, request)
            .await
            .unwrap();
        assert_eq!(response.status(), http::StatusCode::OK);
        let auth = Some("Bearer t".to_owned());
        assert_eq!(
            *seen.lock().unwrap(),
            vec![
                ("https://api.example/old".to_owned(), true, auth.clone()),
                ("https://api.example/new".to_owned(), false, auth),
                ("https://other.example/final".to_owned(), false, None),
            ]
        );
    }

    #[tokio::test]
    async fn traffic_admission_bounds_actual_retry_and_redirect_attempts() {
        for redirect in [false, true] {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let attempts = Arc::new(AtomicUsize::new(0));
            let seen = attempts.clone();
            let location = base.clone();
            let server = tokio::spawn(async move {
                while let Ok((mut socket, _)) = listener.accept().await {
                    request(&mut socket).await.unwrap();
                    seen.fetch_add(1, Ordering::SeqCst);
                    let response = if redirect {
                        format!("HTTP/1.1 302 Found\r\nlocation: {location}/repos/o/r/pulls?page=2\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                    } else {
                        "HTTP/1.1 503 Unavailable\r\ncontent-length: 2\r\ncontent-type: application/json\r\nconnection: close\r\n\r\n{}".into()
                    };
                    socket.write_all(response.as_bytes()).await.unwrap();
                }
            });
            let remaining = Arc::new(AtomicUsize::new(2));
            let allowance = remaining.clone();
            let admission = Arc::new(move || {
                allowance
                    .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok()
            });
            let transport = Transport::new(None, Some(&base)).unwrap();
            let traffic = Traffic::default();
            let result = with_traffic(
                traffic.clone(),
                crate::request_budget::with_admission(admission, async {
                    transport
                        .client(false, None)
                        .get::<serde_json::Value, _, ()>("/repos/o/r/pulls?page=1", None)
                        .await
                }),
            )
            .await;
            assert!(result.is_err());
            assert_eq!(attempts.load(Ordering::SeqCst), 2);
            assert_eq!(
                traffic.snapshot().counts[&(Caller::OnDemand, Operation::Discovery)].rest_requests,
                2
            );
            assert_eq!(remaining.load(Ordering::SeqCst), 0);
            server.abort();
        }
    }

    async fn quota_admission_case(redirect: bool, allowance: Option<usize>, expected: usize) {
        use crate::{GitHubSourceControl, RepoRef, SourceControl};

        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let attempts = Arc::new(AtomicUsize::new(0));
        let seen = attempts.clone();
        let server = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let head = request(&mut socket).await.unwrap();
                seen.fetch_add(1, Ordering::SeqCst);
                let (status, headers, body) =
                    if redirect && head.starts_with("GET /repos/o/old/pulls/42 ") {
                        (
                            "301 Moved Permanently",
                            "location: /repos/o/new/pulls/42\r\n",
                            "{}",
                        )
                    } else {
                        (
                            "429 Too Many Requests",
                            "retry-after: 60\r\nx-ratelimit-remaining: 0\r\n",
                            r#"{"message":"You have exceeded a secondary rate limit."}"#,
                        )
                    };
                let response = format!("HTTP/1.1 {status}\r\n{headers}content-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let sc = GitHubSourceControl::new("fixture", Some(&base)).unwrap();
        let repo = RepoRef::new("o", "old");
        let traffic = Traffic::default();
        let admissions = Arc::new(AtomicUsize::new(0));
        let called = admissions.clone();
        let remaining = Arc::new(AtomicUsize::new(allowance.unwrap_or(0)));
        let available = remaining.clone();
        let (result, terminal_denial) = with_traffic(traffic.clone(), async {
            if allowance.is_some() {
                crate::request_budget::with_admission_tracking(
                    Arc::new(move || {
                        called.fetch_add(1, Ordering::SeqCst);
                        available
                            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                            .is_ok()
                    }),
                    sc.get_pr(&repo, 42),
                )
                .await
            } else {
                (sc.get_pr(&repo, 42).await, false)
            }
        })
        .await;
        server.abort();
        let error = result.unwrap_err();
        assert_eq!(
            terminal_denial,
            expected == 0,
            "received quota responses are not local denials"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), expected, "{error:?}");
        let snapshot = traffic.snapshot();
        let accounted: u64 = snapshot.counts.values().map(|c| c.rest_requests).sum();
        assert_eq!(accounted, expected as u64);
        if let Some(allowance) = allowance {
            assert_eq!(remaining.load(Ordering::SeqCst), allowance - expected);
        }
        if expected == 0 {
            assert_eq!(
                admissions.load(Ordering::SeqCst),
                1,
                "local denial must not retry"
            );
            assert!(
                matches!(error, Error::Api(ref message) if message.contains("budget exhausted")),
                "{error:?}"
            );
        } else {
            assert!(
                matches!(error, Error::RateLimited(ref message) if message == "You have exceeded a secondary rate limit."),
                "observed quota response must survive admission denial: {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn quota_admission_redirected_rate_limit_preserves_error() {
        quota_admission_case(true, Some(4), 4).await;
    }

    #[tokio::test]
    async fn quota_admission_unredirected_control() {
        quota_admission_case(false, Some(4), 4).await;
    }

    #[tokio::test]
    async fn quota_admission_unbounded_redirect_control() {
        quota_admission_case(true, None, 5).await;
    }

    #[tokio::test]
    async fn quota_admission_pure_local_denial_is_not_rate_limited() {
        quota_admission_case(true, Some(0), 0).await;
    }

    #[tokio::test]
    async fn caller_facades_share_connections_and_preserve_headers() {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let connections = Arc::new(AtomicUsize::new(0));
        let count = connections.clone();
        let server = tokio::spawn(async move {
            let mut children = tokio::task::JoinSet::new();
            while let Ok((mut stream, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::SeqCst);
                children.spawn(async move {
                    while let Some(head) = request(&mut stream).await {
                        assert!(head.contains("authorization: Bearer test-secret"));
                        assert!(head.contains("user-agent: octocrab"));
                        stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\ncontent-type: application/json\r\n\r\n[]").await.unwrap();
                    }
                });
            }
        });
        let transport = Transport::new(Some("test-secret"), Some(&base)).unwrap();
        let traffic = Traffic::default();
        with_traffic(traffic.clone(), async {
            for caller in [
                Caller::PrMonitor,
                Caller::WorkspaceRefresh,
                Caller::GitRootRefresh,
            ] {
                with_caller(caller, async {
                    let _: serde_json::Value = transport
                        .client(false, None)
                        .get("/repos/o/r/pulls", None::<&()>)
                        .await
                        .unwrap();
                })
                .await;
            }
        })
        .await;
        assert_eq!(
            connections.load(Ordering::SeqCst),
            1,
            "facades must reuse the shared pool"
        );
        assert_eq!(
            traffic.snapshot().counts.len(),
            3,
            "attribution remains caller-scoped"
        );
        server.abort();
    }

    #[tokio::test]
    async fn a_stalled_http_read_still_times_out_and_counts_every_retry() {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut connections = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                connections.push(stream);
            }
        });
        let transport = Transport::with_timeouts(
            None,
            Some(&base),
            Duration::from_secs(1),
            Duration::from_millis(25),
            Matcher::builder().build(),
            intent_core::EgressPolicy::Unrestricted,
        )
        .unwrap();
        let traffic = Traffic::default();
        let result = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            with_traffic(traffic.clone(), async {
                transport
                    .client(false, None)
                    .get::<serde_json::Value, _, ()>("/repos/o/r/pulls", None)
                    .await
            }),
        )
        .await
        .expect("socket read timeout must end the request");
        server.abort();
        assert!(result.is_err());
        let snapshot = traffic.snapshot();
        let counts = &snapshot.counts[&(Caller::OnDemand, Operation::Discovery)];
        assert_eq!(counts.rest_requests, 4);
        assert_eq!(counts.transport_errors, 4);
    }
    async fn body_failure_keeps_captured_context(stall: bool) {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let connections = Arc::new(AtomicUsize::new(0));
        let count = connections.clone();
        let server = tokio::spawn(async move {
            let mut children = tokio::task::JoinSet::new();
            while let Ok((mut stream, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::SeqCst);
                children.spawn(async move {
                    request(&mut stream).await.unwrap();
                    stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 50\r\ncontent-type: application/json\r\nx-ratelimit-resource: core\r\n\r\n[").await.unwrap();
                    if stall { std::future::pending::<()>().await; }
                });
            }
        });
        let transport = Transport::with_timeouts(
            None,
            Some(&base),
            Duration::from_secs(1),
            Duration::from_millis(50),
            Matcher::builder().build(),
            intent_core::EgressPolicy::Unrestricted,
        )
        .unwrap();
        let traffic = Traffic::default();
        let response = with_traffic(
            traffic.clone(),
            with_caller(Caller::WorkspaceRefresh, async {
                transport
                    .client(false, None)
                    ._get_with_headers("/repos/o/r/pulls?page=1", None)
                    .await
                    .unwrap()
            }),
        )
        .await;
        // Consumption happens after both task-local scopes have exited.
        let error = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            transport.client(false, None).body_to_string(response),
        )
        .await
        .expect("body read timeout remains bounded");
        server.abort();
        assert!(error.is_err());
        assert_eq!(
            connections.load(Ordering::SeqCst),
            1,
            "body IO errors must not retry the request"
        );
        let snapshot = traffic.snapshot();
        assert_eq!(snapshot.counts.len(), 1);
        let counts = &snapshot.counts[&(Caller::WorkspaceRefresh, Operation::Discovery)];
        assert_eq!(
            (
                counts.rest_requests,
                counts.page_requests,
                counts.transport_errors
            ),
            (1, 1, 1)
        );
        assert_eq!((counts.http_errors, counts.graphql_errors), (0, 0));
        assert_eq!(
            snapshot.quotas.values().map(|q| q.responses).sum::<u64>(),
            1
        );
    }

    #[tokio::test]
    async fn traffic_truncated_body_counts_one_captured_transport_error() {
        body_failure_keeps_captured_context(false).await;
    }

    #[tokio::test]
    async fn traffic_stalled_body_counts_one_error_without_retrying() {
        body_failure_keeps_captured_context(true).await;
    }

    /// The pool honors the standard proxy env like reqwest and `git`: a forge
    /// host is tunnelled through the proxy (so a test's dead proxy stops a
    /// forgotten fake server, and a corporate proxy reaches GitHub), while a
    /// `NO_PROXY` host connects directly.
    #[tokio::test]
    async fn proxied_hosts_tunnel_through_the_proxy_and_no_proxy_hosts_connect_directly() {
        let proxy = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let proxy_uri = format!("http://{}", proxy.local_addr().unwrap());
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let (mut stream, _) = proxy.accept().await.unwrap();
            let head = request(&mut stream).await.unwrap_or_default();
            let _ = seen_tx.send(head);
            let _ = stream
                .write_all(b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\n\r\n")
                .await;
        });
        let fixture = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let fixture_base = format!("http://{}", fixture.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = fixture.accept().await {
                tokio::spawn(async move {
                    while request(&mut stream).await.is_some() {
                        let _ = stream
                            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\ncontent-type: application/json\r\n\r\n[]")
                            .await;
                    }
                });
            }
        });
        let matcher = || {
            hyper_util::client::proxy::matcher::Matcher::builder()
                .all(proxy_uri.clone())
                .no("127.0.0.1")
                .build()
        };
        let budget = intentd_test_support::test_timeout(Duration::from_secs(10));

        let direct = Transport::with_timeouts(
            Some("test-secret"),
            Some(&fixture_base),
            CONNECT_TIMEOUT,
            READ_WRITE_TIMEOUT,
            matcher(),
            intent_core::EgressPolicy::Unrestricted,
        )
        .unwrap();
        let listed: serde_json::Value = tokio::time::timeout(
            budget,
            direct
                .client(false, None)
                .get("/repos/o/r/pulls", None::<&()>),
        )
        .await
        .expect("NO_PROXY fixture answers in time")
        .expect("NO_PROXY host connects directly");
        assert_eq!(listed, serde_json::json!([]));

        let proxied = Transport::with_timeouts(
            Some("test-secret"),
            Some("https://api.github.com"),
            CONNECT_TIMEOUT,
            READ_WRITE_TIMEOUT,
            matcher(),
            intent_core::EgressPolicy::Unrestricted,
        )
        .unwrap();
        let result = tokio::time::timeout(
            budget,
            proxied
                .comparison_client()
                .get::<serde_json::Value, _, _>("/user", None::<&()>),
        )
        .await
        .expect("a refused tunnel fails in time");
        assert!(result.is_err(), "the proxy refused the tunnel: {result:?}");
        let head = tokio::time::timeout(budget, seen_rx)
            .await
            .expect("the proxy saw the request")
            .unwrap();
        assert!(
            head.starts_with("CONNECT api.github.com:443 HTTP/1.1\r\n"),
            "{head}"
        );
        assert!(
            !head.contains("test-secret"),
            "the token stays inside the tunnel: {head}"
        );
    }

    /// Calls api.github.com through `proxy_uri`; true when the call failed.
    fn get_user_via(proxy_uri: String) -> tokio::task::JoinHandle<bool> {
        tokio::spawn(async move {
            let transport = Transport::with_timeouts(
                Some("test-secret"),
                Some("https://api.github.com"),
                CONNECT_TIMEOUT,
                READ_WRITE_TIMEOUT,
                Matcher::builder().all(proxy_uri).build(),
                intent_core::EgressPolicy::Unrestricted,
            )
            .unwrap();
            transport
                .comparison_client()
                .get::<serde_json::Value, _, _>("/user", None::<&()>)
                .await
                .is_err()
        })
    }

    /// `ALL_PROXY=socks5h://…` gets a SOCKS5 handshake naming the host for
    /// the proxy to resolve, not an HTTP `CONNECT` it cannot parse.
    #[tokio::test]
    async fn a_socks5h_proxy_gets_a_socks_handshake_resolved_on_the_proxy() {
        let proxy = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let call = get_user_via(format!("socks5h://{}", proxy.local_addr().unwrap()));
        let budget = intentd_test_support::test_timeout(Duration::from_secs(10));
        let (head, target) = tokio::time::timeout(budget, async {
            let (mut stream, _) = proxy.accept().await.unwrap();
            let mut greeting = [0_u8; 2];
            stream.read_exact(&mut greeting).await.unwrap();
            assert_eq!(greeting[0], 5, "a SOCKS5 greeting: {greeting:?}");
            let mut methods = vec![0_u8; usize::from(greeting[1])];
            stream.read_exact(&mut methods).await.unwrap();
            stream.write_all(&[5, 0]).await.unwrap();
            let mut head = [0_u8; 5];
            stream.read_exact(&mut head).await.unwrap();
            let mut target = vec![0_u8; usize::from(head[4]) + 2];
            stream.read_exact(&mut target).await.unwrap();
            let _ = stream.write_all(&[5, 1, 0, 1, 0, 0, 0, 0, 0, 0]).await;
            (head, target)
        })
        .await
        .expect("the proxy saw a SOCKS request");
        assert_eq!(head[..4], [5, 1, 0, 3], "CONNECT by domain name");
        let (host, port) = target.split_at(target.len() - 2);
        assert_eq!(host, b"api.github.com");
        assert_eq!(port, 443_u16.to_be_bytes());
        let failed = tokio::time::timeout(budget, call).await.unwrap().unwrap();
        assert!(failed, "the proxy refused the connection");
    }

    /// An `https://` proxy gets TLS first, so the `CONNECT` line and the
    /// proxy credentials never cross the network in cleartext.
    #[tokio::test]
    async fn an_https_proxy_gets_tls_before_the_connect_request() {
        let proxy = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let call = get_user_via(format!("https://user:pw@{}", proxy.local_addr().unwrap()));
        let budget = intentd_test_support::test_timeout(Duration::from_secs(10));
        let first = tokio::time::timeout(budget, async {
            let (mut stream, _) = proxy.accept().await.unwrap();
            let mut first = vec![0_u8; 1024];
            let n = stream.read(&mut first).await.unwrap();
            first.truncate(n);
            first
        })
        .await
        .expect("the proxy saw the connection");
        let text = String::from_utf8_lossy(&first);
        assert_eq!(first.first(), Some(&0x16), "a TLS ClientHello: {text}");
        assert!(
            !text.contains("CONNECT") && !text.contains("Proxy-Authorization"),
            "{text}"
        );
        let failed = tokio::time::timeout(budget, call).await.unwrap().unwrap();
        assert!(failed, "the proxy closed the connection");
    }

    /// The device-flow login client honors the proxy env like the API
    /// client: github.com is tunnelled through the proxy, while a `NO_PROXY`
    /// login host connects directly, follows a redirect like octocrab's default
    /// client and still gets `Accept: application/json`.
    #[tokio::test]
    async fn the_login_client_tunnels_through_the_proxy() {
        let proxy = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let proxy_uri = format!("http://{}", proxy.local_addr().unwrap());
        let fixture = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let fixture_base = format!("http://{}", fixture.local_addr().unwrap());
        // The login host first redirects (as the old octocrab client
        // followed), then answers with codes.
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let (mut stream, _) = fixture.accept().await.unwrap();
            loop {
                let Some(head) = request(&mut stream).await else {
                    return;
                };
                let length = head
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())?
                    })
                    .unwrap_or(0);
                let mut body = vec![0_u8; length];
                stream.read_exact(&mut body).await.unwrap();
                if head.starts_with("POST /login/device/code ") {
                    let _ = stream
                        .write_all(b"HTTP/1.1 302 Found\r\nlocation: /moved/device/code\r\ncontent-length: 0\r\n\r\n")
                        .await;
                    continue;
                }
                let body = r#"{"device_code":"dc","user_code":"UC-1","verification_uri":"https://github.com/login/device","expires_in":900,"interval":5}"#;
                let _ = stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await;
                let _ = seen_tx.send(head);
                return;
            }
        });
        let matcher = || {
            Matcher::builder()
                .all(proxy_uri.clone())
                .no("127.0.0.1")
                .build()
        };
        let budget = intentd_test_support::test_timeout(Duration::from_secs(10));
        let client_id = secrecy::SecretString::from("public-client-id".to_string());

        let direct = login_client_with(
            &fixture_base,
            CONNECT_TIMEOUT,
            READ_WRITE_TIMEOUT,
            matcher(),
            intent_core::EgressPolicy::Unrestricted,
        )
        .unwrap();
        let codes =
            tokio::time::timeout(budget, direct.authenticate_as_device(&client_id, ["repo"]))
                .await
                .expect("the fixture answers in time")
                .expect("a NO_PROXY login host connects directly");
        assert_eq!(codes.user_code, "UC-1");
        let head = seen_rx.await.unwrap().to_ascii_lowercase();
        assert!(
            head.contains(" /moved/device/code "),
            "followed the redirect: {head}"
        );
        assert!(head.contains("accept: application/json"), "{head}");

        let proxied = login_client_with(
            "https://github.com",
            CONNECT_TIMEOUT,
            READ_WRITE_TIMEOUT,
            matcher(),
            intent_core::EgressPolicy::Unrestricted,
        )
        .unwrap();
        let call = tokio::spawn(async move {
            proxied
                .authenticate_as_device(&client_id, ["repo"])
                .await
                .is_err()
        });
        // Moving the listener in closes it after one tunnel, so retries are refused.
        let head = tokio::time::timeout(budget, async move {
            let (mut stream, _) = proxy.accept().await.unwrap();
            let head = request(&mut stream).await.unwrap_or_default();
            let _ = stream
                .write_all(b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\n\r\n")
                .await;
            head
        })
        .await
        .expect("the proxy saw the login request");
        assert!(
            head.starts_with("CONNECT github.com:443 HTTP/1.1\r\n"),
            "{head}"
        );
        let failed = tokio::time::timeout(budget, call).await.unwrap().unwrap();
        assert!(failed, "the proxy refused the tunnel");
    }

    #[tokio::test]
    async fn restricted_transport_blocks_loopback_redirects_and_ignores_ambient_proxy() {
        use intent_core::{EgressAllowlist, EgressPolicy};
        use tokio::io::AsyncWriteExt as _;

        // 1. Sink listener that must never receive a connection on blocked direct/redirect/proxy paths.
        let sink = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sink_addr = sink.local_addr().unwrap();
        let sink_hits = Arc::new(AtomicUsize::new(0));
        let sink_hits_c = Arc::clone(&sink_hits);
        let sink_task = tokio::spawn(async move {
            while sink.accept().await.is_ok() {
                sink_hits_c.fetch_add(1, Ordering::SeqCst);
            }
        });

        // 2. Direct loopback blocked even when an ambient proxy Matcher is configured.
        let proxy_matcher = Matcher::builder()
            .all(format!("http://{sink_addr}"))
            .build();
        let blocked = Transport::with_timeouts(
            Some("tok"),
            Some(&format!("http://{sink_addr}")),
            CONNECT_TIMEOUT,
            READ_WRITE_TIMEOUT,
            proxy_matcher,
            EgressPolicy::restricted_default(),
        )
        .unwrap();
        assert!(blocked.client(false, None)._get("/user").await.is_err());
        assert_eq!(
            sink_hits.load(Ordering::SeqCst),
            0,
            "restricted transport must not dial blocked target or ambient proxy"
        );

        // 3. Redirect from an allowlisted loopback port to a non-allowlisted loopback port is refused.
        let redirector = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redir_addr = redirector.local_addr().unwrap();
        let target_url = format!("http://{sink_addr}/secret");
        let redir_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = redirector.accept().await {
                let _ = request(&mut sock).await;
                let resp = format!(
                    "HTTP/1.1 302 Found\r\nLocation: {target_url}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });
        let allow_only_redir =
            EgressAllowlist::parse(Some(&format!("127.0.0.1:{}", redir_addr.port()))).unwrap();
        let transport = Transport::new_with_egress(
            Some("tok"),
            Some(&format!("http://{redir_addr}")),
            EgressPolicy::restricted_with_allowlist(allow_only_redir),
        )
        .unwrap();
        assert!(transport.client(false, None)._get("/user").await.is_err());
        assert_eq!(
            sink_hits.load(Ordering::SeqCst),
            0,
            "redirect hop to non-allowlisted loopback port must never connect"
        );

        redir_task.abort();
        sink_task.abort();
    }
}
