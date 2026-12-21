//! Pod-local plain HTTP listener for `/health`, `/ready`, and `/metrics`.
//!
//! Never exposed by the Kubernetes `NetworkPolicy`; only kubelet probes and
//! pod-local scrapers reach it.

use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::header::{HeaderValue, CACHE_CONTROL, CONTENT_TYPE};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use crate::metrics::ReposMetrics;

const MAX_HEALTH_CONNECTIONS: usize = 64;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Asynchronous readiness probe (e.g., Postgres `SELECT 1`).
pub type ReadyProbe = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = bool> + Send>> + Send + Sync>;

/// Serve `/health`, `/ready`, and `/metrics` on `listener` until `shutdown`.
pub async fn serve_health(
    listener: TcpListener,
    ready: ReadyProbe,
    metrics: Arc<ReposMetrics>,
    shutdown: impl Future<Output = ()>,
) {
    let connections = Arc::new(Semaphore::new(MAX_HEALTH_CONNECTIONS));
    let (stop, stopping) = tokio::sync::watch::channel(false);
    let mut tasks = tokio::task::JoinSet::new();
    tokio::pin!(shutdown);

    loop {
        let stream = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => stream,
                Err(error) => {
                    tracing::warn!(%error, "health listener accept failed");
                    // timing-guard: prevents tight spin on transient accept error.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            },
            Some(_) = tasks.join_next(), if !tasks.is_empty() => continue,
            () = &mut shutdown => break,
        };
        let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
            continue;
        };
        let (ready, metrics, mut stopping) =
            (Arc::clone(&ready), Arc::clone(&metrics), stopping.clone());
        tasks.spawn(async move {
            let _permit = permit;
            let handler = hyper::service::service_fn(move |req| {
                let ready = Arc::clone(&ready);
                let metrics = Arc::clone(&metrics);
                async move { Ok::<_, Infallible>(handle_health(&ready, &metrics, req).await) }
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

async fn handle_health(
    ready: &ReadyProbe,
    metrics: &ReposMetrics,
    req: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let is_head = req.method() == Method::HEAD;
    let mut resp = match (req.method(), req.uri().path()) {
        (&Method::GET | &Method::HEAD, "/health" | "/healthz") => {
            text_response(StatusCode::OK, "ok\n", is_head)
        }
        (&Method::GET | &Method::HEAD, "/ready" | "/readyz") => {
            if ready().await {
                text_response(StatusCode::OK, "ok\n", is_head)
            } else {
                text_response(StatusCode::SERVICE_UNAVAILABLE, "not ready\n", is_head)
            }
        }
        (&Method::GET | &Method::HEAD, "/metrics") => {
            let body = if is_head {
                Bytes::new()
            } else {
                Bytes::from(metrics.render_prometheus())
            };
            let mut resp = Response::new(Full::new(body));
            *resp.status_mut() = StatusCode::OK;
            resp.headers_mut().insert(
                CONTENT_TYPE,
                HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
            );
            resp
        }
        _ => text_response(StatusCode::NOT_FOUND, "not found\n", is_head),
    };
    resp.headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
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
