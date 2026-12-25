//! Pod-local plain-HTTP probe and Prometheus metrics listener for `intentd-server`.
//!
//! Opt-in via [`HEALTH_LISTEN_ENV`] (`INTENTD_SERVER_HEALTH_LISTEN=<ip:port>`),
//! matching `intentd-repos`'s `INTENTD_REPOS_HEALTH_LISTEN` pattern. Serves:
//!
//! - `GET` / `HEAD` `/health` and `/healthz` — liveness JSON (`200 OK`)
//! - `GET` / `HEAD` `/ready` and `/readyz` — readiness JSON (`200 OK` or `503 Service Unavailable`)
//! - `GET` / `HEAD` `/metrics` — Prometheus text exposition (`0.0.4`)
//!
//! Never exposed by the Kubernetes `NetworkPolicy` to external traffic; only
//! kubelet probes and pod-local Prometheus scrapers reach this port.

use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::header::{HeaderValue, CACHE_CONTROL, CONTENT_TYPE};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use intent_core::BoxFuture;
use intent_transport::accept_backoff::{sleep_unless_shutdown, AcceptBackoff, AcceptFailure};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use crate::metrics::{ServerMetrics, ServerMetricsSnapshot};

/// Opt-in pod-local plain-HTTP probe and Prometheus metrics listen address
/// (`ip:port`, e.g. `0.0.0.0:8081` or `127.0.0.1:0`). Unset or blank disables
/// the dedicated listener.
pub const HEALTH_LISTEN_ENV: &str = "INTENTD_SERVER_HEALTH_LISTEN";

const MAX_HEALTH_CONNECTIONS: usize = 64;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Parse [`HEALTH_LISTEN_ENV`]: `None` when unset or blank, otherwise a valid
/// socket address (`ip:port`).
///
/// # Errors
/// When the value is non-empty and cannot be parsed as a [`SocketAddr`].
pub fn parse_health_listen(raw: Option<&str>) -> Result<Option<SocketAddr>, String> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    trimmed
        .parse::<SocketAddr>()
        .map(Some)
        .map_err(|e| format!("{HEALTH_LISTEN_ENV}={trimmed:?}: invalid socket address: {e}"))
}

/// JSON payload and HTTP status produced by a health or readiness evaluation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeResponse {
    pub status: StatusCode,
    pub body: String,
}

/// Shared probe and metrics data source consumed by [`serve_health`].
pub trait ServerProbeSource: Send + Sync {
    fn health_probe(&self) -> ProbeResponse;
    fn ready_probe(&self) -> BoxFuture<'_, ProbeResponse>;
    fn metrics_snapshot(&self) -> BoxFuture<'_, ServerMetricsSnapshot>;
    fn metrics(&self) -> &ServerMetrics;
}

/// Serve `/health`, `/healthz`, `/ready`, `/readyz`, and `/metrics` over plain
/// HTTP/1.1 on `listener` until `shutdown` resolves.
pub async fn serve_health(
    listener: TcpListener,
    source: Arc<dyn ServerProbeSource>,
    shutdown: impl Future<Output = ()>,
) {
    let connections = Arc::new(Semaphore::new(MAX_HEALTH_CONNECTIONS));
    let (stop, stopping) = tokio::sync::watch::channel(false);
    let mut tasks = tokio::task::JoinSet::new();
    let mut backoff = AcceptBackoff::default();
    tokio::pin!(shutdown);

    loop {
        let stream = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    if let Some(failures) = backoff.on_success() {
                        tracing::info!(failures, "health listener accept recovered");
                    }
                    stream
                }
                Err(error) => match backoff.on_error(&error) {
                    AcceptFailure::Backoff { delay, streak, warn } => {
                        if warn {
                            tracing::warn!(
                                %error,
                                streak,
                                delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                                "health listener accept failed; backing off"
                            );
                        }
                        if sleep_unless_shutdown(delay, &mut shutdown).await {
                            break;
                        }
                        continue;
                    }
                    AcceptFailure::Other => {
                        tracing::warn!(%error, "health listener accept failed");
                        continue;
                    }
                },
            },
            Some(_) = tasks.join_next(), if !tasks.is_empty() => continue,
            () = &mut shutdown => break,
        };
        let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
            continue;
        };
        let (source, mut stopping) = (Arc::clone(&source), stopping.clone());
        tasks.spawn(async move {
            let _permit = permit;
            let handler = hyper::service::service_fn(move |req| {
                let source = Arc::clone(&source);
                async move { Ok::<_, Infallible>(handle_request(source.as_ref(), req).await) }
            });
            let mut builder = hyper::server::conn::http1::Builder::new();
            builder
                .timer(TokioTimer::new())
                .header_read_timeout(HEADER_READ_TIMEOUT);
            let conn = builder.serve_connection(TokioIo::new(stream), handler);
            tokio::pin!(conn);
            let _ = tokio::select! {
                res = conn.as_mut() => res,
                () = wait_stopped(&mut stopping) => {
                    conn.as_mut().graceful_shutdown();
                    conn.await
                }
            };
        });
    }

    drop(listener);
    stop.send_replace(true);
    let _ = tokio::time::timeout(SHUTDOWN_GRACE, async {
        while tasks.join_next().await.is_some() {}
    })
    .await;
    tasks.shutdown().await;
}

async fn wait_stopped(stopping: &mut tokio::sync::watch::Receiver<bool>) {
    let _ = stopping.wait_for(|s| *s).await;
}

async fn handle_request(
    source: &dyn ServerProbeSource,
    req: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let is_head = req.method() == Method::HEAD;
    let mut resp = match (req.method(), req.uri().path()) {
        (&Method::GET | &Method::HEAD, "/health" | "/healthz") => {
            source.metrics().record_health_endpoint();
            let probe = source.health_probe();
            json_response(probe.status, probe.body, is_head)
        }
        (&Method::GET | &Method::HEAD, "/ready" | "/readyz") => {
            source.metrics().record_ready_endpoint();
            let probe = source.ready_probe().await;
            json_response(probe.status, probe.body, is_head)
        }
        (&Method::GET | &Method::HEAD, "/metrics") => {
            source.metrics().record_metrics_endpoint();
            let body = if is_head {
                Bytes::new()
            } else {
                let snap = source.metrics_snapshot().await;
                Bytes::from(source.metrics().render_prometheus(&snap))
            };
            let mut resp = Response::new(Full::new(body));
            *resp.status_mut() = StatusCode::OK;
            resp.headers_mut().insert(
                CONTENT_TYPE,
                HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
            );
            resp
        }
        _ => {
            source.metrics().record_other_health_endpoint();
            text_response(StatusCode::NOT_FOUND, "not found\n", is_head)
        }
    };
    resp.headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

fn json_response(status: StatusCode, body: String, is_head: bool) -> Response<Full<Bytes>> {
    let bytes = if is_head {
        Bytes::new()
    } else {
        Bytes::from(body)
    };
    let mut resp = Response::new(Full::new(bytes));
    *resp.status_mut() = status;
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    resp
}

fn text_response(status: StatusCode, body: &'static str, is_head: bool) -> Response<Full<Bytes>> {
    let bytes = if is_head {
        Bytes::new()
    } else {
        Bytes::from_static(body.as_bytes())
    };
    let mut resp = Response::new(Full::new(bytes));
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp
}
