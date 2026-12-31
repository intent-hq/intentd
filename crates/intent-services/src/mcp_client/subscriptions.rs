//! MCP 2026-07-28 `subscriptions/listen` background listener (SEP-2575).
//!
//! Opens one long-lived `subscriptions/listen` stream for a modern server that
//! advertises `tools.listChanged` or `extensions["io.modelcontextprotocol/events"].listChanged`,
//! correlates notifications by `_meta["io.modelcontextprotocol/subscriptionId"]`,
//! invalidates cached list results, and notifies the hub when tools change.

use std::sync::Arc;
use std::time::Duration;

use intent_acp::{Connection, IncomingNotification};
use serde_json::{json, Map, Value};
use tokio::sync::{broadcast, watch};

use super::cache::{CacheKind, McpCache};
use super::http::{build_mcp_http_client, HttpSseStream, SseFrame};
use super::protocol::{
    attach_modern_meta, build_client_capabilities, notification_subscription_id,
};

const INITIAL_RECONNECT_BACKOFF: Duration = Duration::from_secs(2);
const MAX_RECONNECT_BACKOFF: Duration = Duration::from_secs(60);
const HTTP_STREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(3600);

/// Callback invoked when `notifications/tools/list_changed` arrives so `McpHub`
/// can refresh `toolCount` and publish `mcp.servers:status-changed`.
pub(crate) type OnToolsChanged = Arc<dyn Fn() + Send + Sync>;

/// Build the `notifications` filter object for `subscriptions/listen`.
#[must_use]
pub(crate) fn build_listen_filter(tools_list_changed: bool, events_list_changed: bool) -> Value {
    let mut filter = Map::new();
    if tools_list_changed {
        filter.insert("toolsListChanged".to_string(), json!(true));
    }
    if events_list_changed {
        filter.insert("eventsListChanged".to_string(), json!(true));
    }
    Value::Object(filter)
}

/// Async provider returning the current effective HTTP headers (including OAuth bearer).
pub(crate) type HeadersProvider =
    Arc<dyn Fn() -> intent_core::BoxFuture<'static, Vec<(String, String)>> + Send + Sync>;

/// Spawn a `subscriptions/listen` listener over a live stdio [`Connection`].
/// Terminates cleanly when `stop` becomes `true` or the connection closes.
#[expect(
    clippy::too_many_arguments,
    reason = "self-contained stdio background listener configuration"
)]
pub(crate) fn spawn_stdio_listener(
    server_id: String,
    version: String,
    conn: Arc<Connection>,
    mut notif_rx: broadcast::Receiver<IncomingNotification>,
    cache: Arc<McpCache>,
    tools_list_changed: bool,
    events_list_changed: bool,
    on_tools_changed: OnToolsChanged,
    mut stop: watch::Receiver<bool>,
) {
    intent_core::spawn_daemon(async move {
        let caps = build_client_capabilities(false);
        let filter = build_listen_filter(tools_list_changed, events_list_changed);
        let params = attach_modern_meta(json!({ "notifications": filter }), &version, &caps);
        let pending = match conn.start_request("subscriptions/listen", params).await {
            Ok(p) => p,
            Err(e) => {
                tracing::debug!(server = %server_id, error = %e, "stdio subscriptions/listen failed to start");
                return;
            }
        };
        let sub_id = pending.id();
        let expected_id = json!(sub_id);
        let mut wait_fut = Box::pin(pending.wait());

        loop {
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => {
                    let _ = conn.try_notify_if_room(
                        "notifications/cancelled",
                        &json!({ "requestId": sub_id, "reason": "server stopped" }),
                    );
                    break;
                }
                res = &mut wait_fut => {
                    tracing::debug!(server = %server_id, ?res, "stdio subscriptions/listen ended");
                    break;
                }
                recv = notif_rx.recv() => {
                    match recv {
                        Ok(notif) => {
                            let sub_match = match notification_subscription_id(&notif.params) {
                                Some(id) => id == expected_id,
                                None => matches!(
                                    notif.method.as_str(),
                                    "notifications/tools/list_changed"
                                        | "notifications/events/list_changed"
                                ),
                            };
                            if !sub_match {
                                continue;
                            }
                            handle_subscription_notification(
                                &server_id,
                                &notif.method,
                                &cache,
                                &on_tools_changed,
                            );
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            cache.invalidate_kind(&server_id, CacheKind::ToolsList);
                            cache.invalidate_kind(&server_id, CacheKind::EventsList);
                            on_tools_changed();
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        }
    });
}

/// Spawn a `subscriptions/listen` listener over Streamable HTTP POST SSE.
/// Reconnects with bounded backoff on unexpected drops, and stops cleanly on
/// graceful server completion or when `stop` becomes `true`.
#[expect(
    clippy::too_many_arguments,
    reason = "self-contained background listener configuration"
)]
pub(crate) fn spawn_http_listener(
    server_id: String,
    version: String,
    url: String,
    headers_fn: HeadersProvider,
    egress_fn: Arc<dyn Fn() -> intent_core::EgressPolicy + Send + Sync>,
    cache: Arc<McpCache>,
    tools_list_changed: bool,
    events_list_changed: bool,
    on_tools_changed: OnToolsChanged,
    mut stop: watch::Receiver<bool>,
) {
    intent_core::spawn_daemon(async move {
        let mut backoff = INITIAL_RECONNECT_BACKOFF;
        let caps = build_client_capabilities(false);
        let filter = build_listen_filter(tools_list_changed, events_list_changed);

        loop {
            if *stop.borrow() {
                break;
            }
            let headers = headers_fn().await;
            let egress = egress_fn();
            let client = match build_mcp_http_client(&url, &egress, HTTP_STREAM_CONNECT_TIMEOUT)
                .await
            {
                Ok(c) => c,
                Err(e) => {
                    tracing::debug!(server = %server_id, error = %e, "http subscriptions/listen client build failed");
                    if wait_or_stop(&mut stop, backoff).await {
                        break;
                    }
                    backoff = (backoff * 2).min(MAX_RECONNECT_BACKOFF);
                    continue;
                }
            };

            let mut stream = match HttpSseStream::open(
                &client,
                &url,
                &headers,
                &version,
                &caps,
                "subscriptions/listen",
                json!({ "notifications": filter }),
                1,
                None,
            )
            .await
            {
                Ok(s) => {
                    backoff = INITIAL_RECONNECT_BACKOFF;
                    s
                }
                Err(e) => {
                    tracing::debug!(server = %server_id, error = %e.into_error(), "http subscriptions/listen open failed");
                    if wait_or_stop(&mut stop, backoff).await {
                        break;
                    }
                    backoff = (backoff * 2).min(MAX_RECONNECT_BACKOFF);
                    continue;
                }
            };

            let mut graceful_close = false;
            loop {
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|v| *v) => {
                        return;
                    }
                    frame = stream.next_frame() => {
                        match frame {
                            Ok(Some(SseFrame::Notification { method, params })) => {
                                if let Some(sid) = notification_subscription_id(&params) {
                                    if sid != json!(1) {
                                        continue;
                                    }
                                }
                                handle_subscription_notification(
                                    &server_id,
                                    &method,
                                    &cache,
                                    &on_tools_changed,
                                );
                            }
                            Ok(Some(SseFrame::Response(_))) => {
                                // Server closed the subscription gracefully.
                                graceful_close = true;
                                break;
                            }
                            Ok(None) | Err(_) => break,
                        }
                    }
                }
            }
            if graceful_close {
                tracing::debug!(server = %server_id, "http subscriptions/listen closed gracefully by server");
                break;
            }
            if wait_or_stop(&mut stop, backoff).await {
                break;
            }
            backoff = (backoff * 2).min(MAX_RECONNECT_BACKOFF);
        }
    });
}

fn handle_subscription_notification(
    server_id: &str,
    method: &str,
    cache: &McpCache,
    on_tools_changed: &OnToolsChanged,
) {
    match method {
        "notifications/subscriptions/acknowledged" => {
            tracing::debug!(server = %server_id, "mcp subscriptions/listen acknowledged");
        }
        "notifications/tools/list_changed" => {
            cache.invalidate_kind(server_id, CacheKind::ToolsList);
            on_tools_changed();
        }
        "notifications/events/list_changed" => {
            cache.invalidate_kind(server_id, CacheKind::EventsList);
        }
        _ => {}
    }
}

async fn wait_or_stop(stop: &mut watch::Receiver<bool>, delay: Duration) -> bool {
    tokio::select! {
        biased;
        _ = stop.wait_for(|v| *v) => true,
        () = tokio::time::sleep(delay) => false,
    }
}
