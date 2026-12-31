//! Dual-era Streamable HTTP transport for MCP 2026-07-28 and legacy revisions
//! (`2025-11-25`..`2025-03-26`), plus a reusable long-lived POST SSE stream reader
//! shared by `subscriptions/listen` and `events/stream`.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use intent_core::{Error, Result};
use serde_json::{json, Value};

use super::headers::{build_request_headers, filter_and_index_definitions, HeaderMapping};
use super::protocol::{
    attach_modern_meta, build_client_capabilities, classify_modern_envelope_error,
    extract_extensions, next_pagination_cursor, parse_cache_hints, parse_discover_result,
    parse_insufficient_scope_challenge, parse_result_type, select_modern_version, CacheScope,
    ModernRpcError, PageCacheAccumulator, ResultType,
};
use super::{
    LegacyServerMeta, ModernServerMeta, ServerEra, MAX_PAGINATION_PAGES, MCP_CLIENT_NAME,
    MCP_LEGACY_HTTP_VERSION, MCP_MODERN_PROTOCOL_VERSION,
};

/// `Accept` header required by MCP Streamable HTTP.
pub(crate) const HTTP_ACCEPT: &str = "application/json, text/event-stream";

/// Structured outcome of a remote Streamable HTTP probe.
#[derive(Debug, Clone)]
pub(crate) struct HttpProbeOutcome {
    pub(crate) era: ServerEra,
    pub(crate) tool_count: Option<u64>,
    pub(crate) tools_result: Option<Value>,
    pub(crate) tools_ttl_ms: Option<u64>,
    pub(crate) tools_cache_scope: CacheScope,
    pub(crate) tool_header_mappings: HashMap<String, Vec<HeaderMapping>>,
}

/// Structured auth failure extracted from HTTP 401/403 responses (including step-up scopes).
#[derive(Debug, Clone)]
pub(crate) struct HttpAuthFailure {
    pub(crate) message: String,
    pub(crate) required_scopes: Option<Vec<String>>,
}

/// Outcome of sending one modern HTTP MCP request.
#[derive(Debug)]
pub(crate) enum HttpCallError {
    Auth(HttpAuthFailure),
    HeaderMismatch(String),
    RpcError {
        code: i64,
        message: String,
        data: Option<Value>,
    },
    Other(Error),
}

impl HttpCallError {
    pub(crate) fn into_error(self) -> Error {
        match self {
            Self::Auth(a) => Error::Internal(a.message),
            Self::HeaderMismatch(msg) => Error::Internal(format!("mcp header mismatch: {msg}")),
            Self::RpcError { code, message, .. } => {
                Error::Internal(format!("mcp rpc error ({code}): {message}"))
            }
            Self::Other(e) => e,
        }
    }
}

/// One frame parsed from a long-lived Streamable HTTP POST SSE stream.
#[derive(Debug, Clone)]
pub(crate) enum SseFrame {
    /// A JSON-RPC notification (`method` present, no `id`).
    Notification { method: String, params: Value },
    /// A JSON-RPC response (`id` present, `result` or `error`).
    Response(Value),
}

/// Reader over a live Streamable HTTP POST SSE response stream.
/// Dropping this struct closes the underlying HTTP response stream, which cancels
/// the request per MCP 2026-07-28 Streamable HTTP rules.
pub(crate) struct HttpSseStream {
    response: reqwest::Response,
    buffer: String,
    pending_frames: std::collections::VecDeque<SseFrame>,
}

impl HttpSseStream {
    /// Open a long-lived POST SSE stream (`subscriptions/listen` or `events/stream`).
    ///
    /// If the server rejects the request synchronously with JSON or non-2xx HTTP,
    /// returns an error instead of opening a stream.
    #[expect(
        clippy::too_many_arguments,
        reason = "SSE stream open takes transport client, request routing, and optional x-mcp-header mappings"
    )]
    pub(crate) async fn open(
        client: &reqwest::Client,
        url: &str,
        headers: &[(String, String)],
        version: &str,
        capabilities: &Value,
        method: &str,
        params: Value,
        request_id: i64,
        header_mappings: Option<&[HeaderMapping]>,
    ) -> std::result::Result<Self, HttpCallError> {
        let params_with_meta = attach_modern_meta(params, version, capabilities);
        let extra = build_request_headers(method, &params_with_meta, header_mappings);
        let body = json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "method": method,
            "params": params_with_meta,
        });
        let resp = post_modern_rpc(client, url, headers, version, &extra, &body).await?;
        let status = resp.status();
        if matches!(status.as_u16(), 401 | 403) {
            return Err(HttpCallError::Auth(auth_failure_from_response(&resp)));
        }
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(classify_http_error(status, &text, method));
        }
        let ct = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_ascii_lowercase();
        if !ct.starts_with("text/event-stream") {
            let text = resp.text().await.unwrap_or_default();
            if let Ok(env) = serde_json::from_str::<Value>(&text) {
                if let Some(ModernRpcError::HeaderMismatch { message }) =
                    classify_modern_envelope_error(&env)
                {
                    return Err(HttpCallError::HeaderMismatch(message));
                }
                if let Some(err) = env.get("error") {
                    let code = err.get("code").and_then(Value::as_i64).unwrap_or(-32603);
                    let message = err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("mcp error")
                        .to_string();
                    let data = err.get("data").cloned();
                    return Err(HttpCallError::RpcError {
                        code,
                        message,
                        data,
                    });
                }
            }
            return Err(HttpCallError::Other(Error::Internal(format!(
                "mcp {method} expected text/event-stream, got {ct}"
            ))));
        }
        Ok(Self {
            response: resp,
            buffer: String::new(),
            pending_frames: std::collections::VecDeque::new(),
        })
    }

    /// Read the next parsed JSON-RPC frame from the SSE stream, or `Ok(None)` on EOF.
    pub(crate) async fn next_frame(&mut self) -> Result<Option<SseFrame>> {
        loop {
            if let Some(frame) = self.pending_frames.pop_front() {
                return Ok(Some(frame));
            }
            match self.response.chunk().await {
                Ok(Some(chunk)) => {
                    self.buffer.push_str(&String::from_utf8_lossy(&chunk));
                    self.drain_complete_events();
                }
                Ok(None) => {
                    // Flush a trailing event if the server closed without a final blank line.
                    if !self.buffer.trim().is_empty() {
                        let tail = std::mem::take(&mut self.buffer);
                        if let Some(frame) = parse_sse_event_block(&tail) {
                            self.pending_frames.push_back(frame);
                        }
                    }
                    return Ok(self.pending_frames.pop_front());
                }
                Err(e) => {
                    return Err(Error::Internal(format!("SSE stream read failed: {e}")));
                }
            }
        }
    }

    fn drain_complete_events(&mut self) {
        while let Some((idx, sep_len)) = find_sse_event_boundary(&self.buffer) {
            let block = self.buffer[..idx].to_string();
            self.buffer.drain(..idx + sep_len);
            if let Some(frame) = parse_sse_event_block(&block) {
                self.pending_frames.push_back(frame);
            }
        }
    }
}

fn find_sse_event_boundary(buf: &str) -> Option<(usize, usize)> {
    let lf = buf.find("\n\n").map(|i| (i, 2));
    let crlf = buf.find("\r\n\r\n").map(|i| (i, 4));
    match (lf, crlf) {
        (Some(a), Some(b)) => Some(if a.0 <= b.0 { a } else { b }),
        (a, b) => a.or(b),
    }
}

/// Parse one SSE event block (ignoring comment lines starting with `:` and `id:` fields).
fn parse_sse_event_block(block: &str) -> Option<SseFrame> {
    let mut data_lines = Vec::new();
    for raw_line in block.lines() {
        let line = raw_line.trim_end_matches('\r');
        if line.is_empty() || line.starts_with(':') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("data:") {
            let payload = rest.strip_prefix(' ').unwrap_or(rest);
            data_lines.push(payload);
        }
    }
    if data_lines.is_empty() {
        return None;
    }
    let joined = data_lines.join("\n");
    let value: Value = serde_json::from_str(&joined).ok()?;
    let obj = value.as_object()?;
    if let Some(method) = obj.get("method").and_then(Value::as_str) {
        if obj.get("id").is_none_or(Value::is_null) {
            return Some(SseFrame::Notification {
                method: method.to_string(),
                params: obj.get("params").cloned().unwrap_or(Value::Null),
            });
        }
    }
    if obj.get("id").is_some_and(|id| !id.is_null()) {
        return Some(SseFrame::Response(value));
    }
    None
}

/// Probe a remote Streamable HTTP MCP server using dual-era negotiation:
/// tries modern `server/discover` first, inspects `400` bodies for modern errors,
/// and falls back cleanly to legacy `initialize` → `notifications/initialized` →
/// `tools/list` → `DELETE`.
pub(crate) async fn probe_http(
    client: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
) -> std::result::Result<HttpProbeOutcome, HttpCallError> {
    let capabilities = build_client_capabilities(false);
    let discover_outcome = try_modern_discover(
        client,
        url,
        headers,
        MCP_MODERN_PROTOCOL_VERSION,
        &capabilities,
    )
    .await;

    match discover_outcome {
        DiscoverAttempt::Modern { version, info } => {
            let era = ServerEra::Modern(ModernServerMeta {
                version: version.clone(),
                capabilities: info.capabilities,
                extensions: info.extensions,
                server_info: info.server_info,
            });
            let (tools_result, tool_count, tools_ttl_ms, tools_cache_scope, tool_header_mappings) =
                match modern_list_tools_paginated(client, url, headers, &version, &capabilities)
                    .await
                {
                    Ok((result, mappings)) => {
                        let count = result
                            .get("tools")
                            .and_then(Value::as_array)
                            .map(|a| a.len() as u64);
                        let (ttl_ms, scope) = parse_cache_hints(&result);
                        (Some(result), count, ttl_ms, scope, mappings)
                    }
                    Err(HttpCallError::Auth(auth)) => return Err(HttpCallError::Auth(auth)),
                    Err(_) => (None, None, None, CacheScope::Private, HashMap::new()),
                };
            Ok(HttpProbeOutcome {
                era,
                tool_count,
                tools_result,
                tools_ttl_ms,
                tools_cache_scope,
                tool_header_mappings,
            })
        }
        DiscoverAttempt::Auth(auth) => Err(HttpCallError::Auth(auth)),
        DiscoverAttempt::Fatal(err) => Err(HttpCallError::Other(err)),
        DiscoverAttempt::FallbackLegacy => probe_http_legacy(client, url, headers).await,
    }
}

enum DiscoverAttempt {
    Modern {
        version: String,
        info: super::protocol::DiscoverInfo,
    },
    Auth(HttpAuthFailure),
    Fatal(Error),
    FallbackLegacy,
}

async fn try_modern_discover(
    client: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
    requested_version: &str,
    capabilities: &Value,
) -> DiscoverAttempt {
    let params = attach_modern_meta(json!({}), requested_version, capabilities);
    let extra = build_request_headers("server/discover", &params, None);
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "server/discover",
        "params": params,
    });
    let resp = match post_modern_rpc(client, url, headers, requested_version, &extra, &body).await {
        Ok(r) => r,
        Err(HttpCallError::Auth(auth)) => return DiscoverAttempt::Auth(auth),
        Err(e) => return DiscoverAttempt::Fatal(e.into_error()),
    };
    let status = resp.status();
    if matches!(status.as_u16(), 401 | 403) {
        return DiscoverAttempt::Auth(auth_failure_from_response(&resp));
    }
    if status.is_server_error() {
        return DiscoverAttempt::Fatal(Error::Internal(format!(
            "server error (HTTP {})",
            status.as_u16()
        )));
    }
    if status.as_u16() == 400 {
        let text = resp.text().await.unwrap_or_default();
        if let Ok(env) = serde_json::from_str::<Value>(&text) {
            if let Some(modern_err) = classify_modern_envelope_error(&env) {
                match modern_err {
                    ModernRpcError::UnsupportedProtocolVersion { supported, message } => {
                        if let Some(retry_ver) = select_modern_version(&supported) {
                            if retry_ver != requested_version {
                                return Box::pin(try_modern_discover(
                                    client,
                                    url,
                                    headers,
                                    &retry_ver,
                                    capabilities,
                                ))
                                .await;
                            }
                        }
                        if supported.iter().any(|v| !v.starts_with("2026-")) {
                            return DiscoverAttempt::FallbackLegacy;
                        }
                        return DiscoverAttempt::Fatal(Error::Internal(format!(
                            "mcp server/discover failed: {message}"
                        )));
                    }
                    ModernRpcError::HeaderMismatch { message }
                    | ModernRpcError::MissingRequiredClientCapability { message } => {
                        return DiscoverAttempt::Fatal(Error::Internal(format!(
                            "mcp server/discover failed: {message}"
                        )));
                    }
                }
            }
        }
        return DiscoverAttempt::FallbackLegacy;
    }
    if !status.is_success() {
        return DiscoverAttempt::FallbackLegacy;
    }
    let Ok(envelope) = read_rpc_response(resp, 1).await else {
        return DiscoverAttempt::FallbackLegacy;
    };
    if let Some(modern_err) = classify_modern_envelope_error(&envelope) {
        match modern_err {
            ModernRpcError::UnsupportedProtocolVersion { supported, message } => {
                if supported.iter().any(|v| !v.starts_with("2026-")) {
                    return DiscoverAttempt::FallbackLegacy;
                }
                return DiscoverAttempt::Fatal(Error::Internal(format!(
                    "mcp server/discover failed: {message}"
                )));
            }
            ModernRpcError::HeaderMismatch { message }
            | ModernRpcError::MissingRequiredClientCapability { message } => {
                return DiscoverAttempt::Fatal(Error::Internal(format!(
                    "mcp server/discover failed: {message}"
                )));
            }
        }
    }
    let Ok(result) = validate_rpc_result(&envelope, 1, "server/discover") else {
        return DiscoverAttempt::FallbackLegacy;
    };
    let Some(info) = parse_discover_result(result) else {
        return DiscoverAttempt::FallbackLegacy;
    };
    let Some(chosen) = select_modern_version(&info.supported_versions) else {
        if info
            .supported_versions
            .iter()
            .any(|v| !v.starts_with("2026-"))
        {
            return DiscoverAttempt::FallbackLegacy;
        }
        return DiscoverAttempt::Fatal(Error::Internal(format!(
            "mcp server supports no compatible protocol version: {:?}",
            info.supported_versions
        )));
    };
    DiscoverAttempt::Modern {
        version: chosen,
        info,
    }
}

/// Legacy Streamable HTTP probe (`initialize` → `notifications/initialized` → `tools/list` → `DELETE`).
async fn probe_http_legacy(
    client: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
) -> std::result::Result<HttpProbeOutcome, HttpCallError> {
    let init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": MCP_LEGACY_HTTP_VERSION,
            "capabilities": {},
            "clientInfo": { "name": MCP_CLIENT_NAME, "version": env!("CARGO_PKG_VERSION") },
        },
    });
    let resp = post_legacy_rpc(client, url, headers, None, None, &init).await?;
    if matches!(resp.status().as_u16(), 401 | 403) {
        return Err(HttpCallError::Auth(auth_failure_from_response(&resp)));
    }
    check_http_status(resp.status()).map_err(HttpCallError::Other)?;
    let session = resp
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    let envelope = read_rpc_response(resp, 1)
        .await
        .map_err(HttpCallError::Other)?;
    let result = validate_rpc_result(&envelope, 1, "initialize").map_err(HttpCallError::Other)?;
    let proto = result
        .get("protocolVersion")
        .and_then(Value::as_str)
        .unwrap_or(MCP_LEGACY_HTTP_VERSION)
        .to_string();
    let extensions = result
        .get("capabilities")
        .map(extract_extensions)
        .unwrap_or_default();
    let sid = session.as_deref();
    let ver = Some(proto.as_str());

    let inited = json!({ "jsonrpc": "2.0", "method": "notifications/initialized" });
    if let Ok(resp) = post_legacy_rpc(client, url, headers, sid, ver, &inited).await {
        if matches!(resp.status().as_u16(), 401 | 403) {
            let auth = auth_failure_from_response(&resp);
            delete_legacy_session(client, url, headers, sid, ver).await;
            return Err(HttpCallError::Auth(auth));
        }
    }

    let tools_req = json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} });
    let (tools_result, tool_count) =
        match post_legacy_rpc(client, url, headers, sid, ver, &tools_req).await {
            Ok(resp) if resp.status().is_success() => match read_rpc_response(resp, 2).await {
                Ok(v) => {
                    let res = v.get("result").cloned();
                    let count = res
                        .as_ref()
                        .and_then(|r| r.get("tools"))
                        .and_then(Value::as_array)
                        .map(|a| a.len() as u64);
                    (res, count)
                }
                Err(_) => (None, None),
            },
            Ok(resp) if matches!(resp.status().as_u16(), 401 | 403) => {
                let auth = auth_failure_from_response(&resp);
                delete_legacy_session(client, url, headers, sid, ver).await;
                return Err(HttpCallError::Auth(auth));
            }
            _ => (None, None),
        };
    delete_legacy_session(client, url, headers, sid, ver).await;
    Ok(HttpProbeOutcome {
        era: ServerEra::Legacy(LegacyServerMeta {
            version: proto,
            extensions,
        }),
        tool_count,
        tools_result,
        tools_ttl_ms: None,
        tools_cache_scope: CacheScope::Private,
        tool_header_mappings: HashMap::new(),
    })
}

/// Monotonic JSON-RPC id generator so every modern HTTP request (including MRTR
/// retries) carries a distinct positive integer `id` per MCP 2026-07-28 MRTR
/// requirement #3.
static NEXT_MODERN_HTTP_RPC_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Send one stateless MCP 2026-07-28 request over Streamable HTTP POST,
/// returning the raw JSON-RPC `result` without rejecting `input_required`
/// (callers driving an MRTR retry loop inspect `parse_result_type`).
#[expect(
    clippy::too_many_arguments,
    reason = "stateless modern request takes transport client, auth headers, protocol metadata, and optional x-mcp-header mappings"
)]
pub(crate) async fn modern_http_request_raw(
    client: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
    version: &str,
    capabilities: &Value,
    method: &str,
    params: Value,
    header_mappings: Option<&[HeaderMapping]>,
) -> std::result::Result<Value, HttpCallError> {
    let rpc_id = NEXT_MODERN_HTTP_RPC_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let params_with_meta = attach_modern_meta(params, version, capabilities);
    let extra = build_request_headers(method, &params_with_meta, header_mappings);
    let body = json!({
        "jsonrpc": "2.0",
        "id": rpc_id,
        "method": method,
        "params": params_with_meta,
    });
    let resp = post_modern_rpc(client, url, headers, version, &extra, &body).await?;
    let status = resp.status();
    if matches!(status.as_u16(), 401 | 403) {
        return Err(HttpCallError::Auth(auth_failure_from_response(&resp)));
    }
    if !status.is_success() {
        let text = resp.text().await.unwrap_or_default();
        return Err(classify_http_error(status, &text, method));
    }
    let envelope = read_rpc_response(resp, rpc_id)
        .await
        .map_err(HttpCallError::Other)?;
    if let Some(ModernRpcError::HeaderMismatch { message }) =
        classify_modern_envelope_error(&envelope)
    {
        return Err(HttpCallError::HeaderMismatch(message));
    }
    if let Some(err) = envelope.get("error") {
        let code = err.get("code").and_then(Value::as_i64).unwrap_or(-32603);
        let message = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("mcp error")
            .to_string();
        let data = err.get("data").cloned();
        return Err(HttpCallError::RpcError {
            code,
            message,
            data,
        });
    }
    validate_rpc_result(&envelope, rpc_id, method)
        .cloned()
        .map_err(HttpCallError::Other)
}

/// Send one stateless MCP 2026-07-28 request over Streamable HTTP POST.
#[expect(
    clippy::too_many_arguments,
    reason = "stateless modern request takes transport client, auth headers, protocol metadata, and optional x-mcp-header mappings"
)]
pub(crate) async fn modern_http_request(
    client: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
    version: &str,
    capabilities: &Value,
    method: &str,
    params: Value,
    header_mappings: Option<&[HeaderMapping]>,
) -> std::result::Result<Value, HttpCallError> {
    let result = modern_http_request_raw(
        client,
        url,
        headers,
        version,
        capabilities,
        method,
        params,
        header_mappings,
    )
    .await?;
    match parse_result_type(&result) {
        ResultType::Complete => Ok(result),
        ResultType::InputRequired { .. } => Err(HttpCallError::Other(Error::Unsupported(format!(
            "mcp {method} requires interactive input (resultType: input_required)"
        )))),
        ResultType::Other(other) => Err(HttpCallError::Other(Error::Unsupported(format!(
            "mcp {method} returned unsupported resultType `{other}`"
        )))),
    }
}

/// Paginated modern `tools/list` over Streamable HTTP (honoring empty-string cursors
/// and filtering definitions with invalid `x-mcp-header` annotations).
pub(crate) async fn modern_list_tools_paginated(
    client: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
    version: &str,
    capabilities: &Value,
) -> std::result::Result<(Value, HashMap<String, Vec<HeaderMapping>>), HttpCallError> {
    let mut all_tools = Vec::new();
    let mut cursor: Option<String> = None;
    let mut cache_acc = PageCacheAccumulator::default();

    for _ in 0..MAX_PAGINATION_PAGES {
        let params = match &cursor {
            Some(c) => json!({ "cursor": c }),
            None => json!({}),
        };
        let page = modern_http_request(
            client,
            url,
            headers,
            version,
            capabilities,
            "tools/list",
            params,
            None,
        )
        .await?;
        cache_acc.record_page(parse_cache_hints(&page), Instant::now());
        if let Some(tools) = page.get("tools").and_then(Value::as_array) {
            all_tools.extend(tools.iter().cloned());
        }
        cursor = next_pagination_cursor(&page);
        if cursor.is_none() {
            break;
        }
    }

    let (valid_tools, mappings) = filter_and_index_definitions(all_tools, "tool");
    let mut out = json!({
        "resultType": "complete",
        "tools": valid_tools,
    });
    if let Some((ttl_ms, scope)) = cache_acc.finish(Instant::now()) {
        if let Some(ms) = ttl_ms {
            out["ttlMs"] = json!(ms);
        }
        out["cacheScope"] = json!(match scope {
            CacheScope::Public => "public",
            CacheScope::Private => "private",
        });
    }
    Ok((out, mappings))
}

/// Paginated modern `events/list` over Streamable HTTP (honoring empty-string cursors
/// and filtering event definitions with invalid `x-mcp-header` annotations).
pub(crate) async fn modern_list_events_paginated(
    client: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
    version: &str,
    capabilities: &Value,
) -> std::result::Result<(Value, HashMap<String, Vec<HeaderMapping>>), HttpCallError> {
    let mut all_events = Vec::new();
    let mut cursor: Option<String> = None;
    let mut cache_acc = PageCacheAccumulator::default();

    for _ in 0..MAX_PAGINATION_PAGES {
        let params = match &cursor {
            Some(c) => json!({ "cursor": c }),
            None => json!({}),
        };
        let page = modern_http_request(
            client,
            url,
            headers,
            version,
            capabilities,
            "events/list",
            params,
            None,
        )
        .await?;
        cache_acc.record_page(parse_cache_hints(&page), Instant::now());
        if let Some(events) = page.get("events").and_then(Value::as_array) {
            all_events.extend(events.iter().cloned());
        }
        cursor = next_pagination_cursor(&page);
        if cursor.is_none() {
            break;
        }
    }

    let (valid_events, mappings) = filter_and_index_definitions(all_events, "event");
    let mut out = json!({
        "resultType": "complete",
        "events": valid_events,
    });
    if let Some((ttl_ms, scope)) = cache_acc.finish(Instant::now()) {
        if let Some(ms) = ttl_ms {
            out["ttlMs"] = json!(ms);
        }
        out["cacheScope"] = json!(match scope {
            CacheScope::Public => "public",
            CacheScope::Private => "private",
        });
    }
    Ok((out, mappings))
}

/// Legacy Streamable HTTP tool session: `initialize` → `notifications/initialized` →
/// `method` → best-effort `DELETE`.
pub(crate) async fn legacy_http_tool_session(
    client: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
    method: &str,
    params: Value,
) -> std::result::Result<Value, HttpCallError> {
    let init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": MCP_LEGACY_HTTP_VERSION,
            "capabilities": {},
            "clientInfo": { "name": MCP_CLIENT_NAME, "version": env!("CARGO_PKG_VERSION") },
        },
    });
    let resp = post_legacy_rpc(client, url, headers, None, None, &init).await?;
    if matches!(resp.status().as_u16(), 401 | 403) {
        return Err(HttpCallError::Auth(auth_failure_from_response(&resp)));
    }
    check_http_status(resp.status()).map_err(HttpCallError::Other)?;
    let session = resp
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    let envelope = read_rpc_response(resp, 1)
        .await
        .map_err(HttpCallError::Other)?;
    let result = validate_rpc_result(&envelope, 1, "initialize").map_err(HttpCallError::Other)?;
    let proto = result
        .get("protocolVersion")
        .and_then(Value::as_str)
        .map(String::from);
    let sid = session.as_deref();
    let ver = proto.as_deref();
    let inited = json!({ "jsonrpc": "2.0", "method": "notifications/initialized" });
    let _ = post_legacy_rpc(client, url, headers, sid, ver, &inited).await;

    let req = json!({ "jsonrpc": "2.0", "id": 2, "method": method, "params": params });
    let outcome = async {
        let resp = post_legacy_rpc(client, url, headers, sid, ver, &req).await?;
        if matches!(resp.status().as_u16(), 401 | 403) {
            return Err(HttpCallError::Auth(auth_failure_from_response(&resp)));
        }
        check_http_status(resp.status()).map_err(HttpCallError::Other)?;
        let envelope = read_rpc_response(resp, 2)
            .await
            .map_err(HttpCallError::Other)?;
        validate_rpc_result(&envelope, 2, method)
            .cloned()
            .map_err(HttpCallError::Other)
    }
    .await;
    delete_legacy_session(client, url, headers, sid, ver).await;
    outcome
}

/// Send one modern `server/discover` POST for `mcp.testConnection`.
pub(crate) async fn post_test_connection(
    client: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
) -> Result<reqwest::Response> {
    let caps = build_client_capabilities(false);
    let params = attach_modern_meta(json!({}), MCP_MODERN_PROTOCOL_VERSION, &caps);
    let extra = build_request_headers("server/discover", &params, None);
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "server/discover",
        "params": params,
    });
    post_modern_rpc(
        client,
        url,
        headers,
        MCP_MODERN_PROTOCOL_VERSION,
        &extra,
        &body,
    )
    .await
    .map_err(HttpCallError::into_error)
}

/// Build a DNS-pinned egress HTTP client for MCP requests.
pub(crate) async fn build_mcp_http_client(
    url: &str,
    egress_policy: &intent_core::EgressPolicy,
    timeout: Duration,
) -> Result<reqwest::Client> {
    intent_sourcecontrol::egress_http::build_pinned_client(url, egress_policy, None, timeout, None)
        .await
        .map_err(Error::Internal)
}

/// Build an egress-pinned HTTP client for long-lived POST SSE streams
/// (`subscriptions/listen`, `events/stream`): bounded 15s connect timeout,
/// 24h stream lifetime (liveness is enforced by the heartbeat watchdog).
pub(crate) async fn build_mcp_http_stream_client(
    url: &str,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<reqwest::Client> {
    intent_sourcecontrol::egress_http::build_pinned_client(
        url,
        egress_policy,
        Some(Duration::from_secs(15)),
        Duration::from_secs(86_400),
        None,
    )
    .await
    .map_err(Error::Internal)
}

async fn post_modern_rpc(
    client: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
    protocol_version: &str,
    mcp_headers: &[(String, String)],
    body: &Value,
) -> std::result::Result<reqwest::Response, HttpCallError> {
    let mut req = client
        .post(url)
        .header(reqwest::header::ACCEPT, HTTP_ACCEPT)
        .header("MCP-Protocol-Version", protocol_version)
        .json(body);
    for (k, v) in headers {
        req = req.header(k.as_str(), v.as_str());
    }
    for (k, v) in mcp_headers {
        req = req.header(k.as_str(), v.as_str());
    }
    req.send()
        .await
        .map_err(|e| HttpCallError::Other(classify_send_error(e, url)))
}

async fn post_legacy_rpc(
    client: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
    session: Option<&str>,
    protocol_version: Option<&str>,
    body: &Value,
) -> std::result::Result<reqwest::Response, HttpCallError> {
    let mut req = client
        .post(url)
        .header(reqwest::header::ACCEPT, HTTP_ACCEPT)
        .json(body);
    for (k, v) in headers {
        req = req.header(k.as_str(), v.as_str());
    }
    if let Some(sid) = session {
        req = req.header("Mcp-Session-Id", sid);
    }
    if let Some(ver) = protocol_version {
        req = req.header("MCP-Protocol-Version", ver);
    }
    req.send()
        .await
        .map_err(|e| HttpCallError::Other(classify_send_error(e, url)))
}

async fn delete_legacy_session(
    client: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
    session: Option<&str>,
    protocol_version: Option<&str>,
) {
    let Some(sid) = session else { return };
    let mut req = client.delete(url).header("Mcp-Session-Id", sid);
    for (k, v) in headers {
        req = req.header(k.as_str(), v.as_str());
    }
    if let Some(ver) = protocol_version {
        req = req.header("MCP-Protocol-Version", ver);
    }
    let _ = req.send().await;
}

pub(crate) fn auth_failure_from_response(resp: &reqwest::Response) -> HttpAuthFailure {
    let status_code = resp.status().as_u16();
    let required_scopes = if status_code == 403 {
        resp.headers()
            .get(reqwest::header::WWW_AUTHENTICATE)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_insufficient_scope_challenge)
    } else {
        None
    };
    let message = format!(
        "authentication failed (HTTP {status_code}) — authenticate or check configured credentials"
    );
    HttpAuthFailure {
        message,
        required_scopes,
    }
}

fn classify_http_error(status: reqwest::StatusCode, body: &str, method: &str) -> HttpCallError {
    if let Ok(env) = serde_json::from_str::<Value>(body) {
        if let Some(ModernRpcError::HeaderMismatch { message }) =
            classify_modern_envelope_error(&env)
        {
            return HttpCallError::HeaderMismatch(message);
        }
        if let Some(err) = env.get("error") {
            let label = err
                .get("code")
                .and_then(Value::as_i64)
                .and_then(super::protocol::mcp_error_code_name)
                .map(|n| format!(" [{n}]"))
                .unwrap_or_default();
            return HttpCallError::Other(Error::Internal(format!(
                "mcp {method} failed (HTTP {}){label}: {err}",
                status.as_u16()
            )));
        }
    }
    let code = status.as_u16();
    HttpCallError::Other(match code {
        404 => Error::Unsupported(format!("mcp method {method} not supported (HTTP 404)")),
        500..=599 => Error::Internal(format!("server error (HTTP {code})")),
        _ => Error::Internal(format!("unexpected HTTP {code} from server")),
    })
}

/// Read one JSON-RPC response envelope from a plain JSON reply or SSE response stream.
pub(crate) async fn read_rpc_response(mut resp: reqwest::Response, id: u64) -> Result<Value> {
    let ct = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_ascii_lowercase();
    if !ct.starts_with("text/event-stream") {
        let text = resp
            .text()
            .await
            .map_err(|e| Error::Internal(format!("read response failed: {e}")))?;
        return serde_json::from_str(&text)
            .map_err(|e| Error::Internal(format!("invalid JSON-RPC response: {e}")));
    }
    let mut buf = String::new();
    loop {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                buf.push_str(&String::from_utf8_lossy(&chunk));
                if let Some(v) = sse_response_for_id(&buf, id) {
                    return Ok(v);
                }
            }
            Ok(None) => break,
            Err(e) => return Err(Error::Internal(format!("read response failed: {e}"))),
        }
    }
    sse_response_for_id(&buf, id)
        .ok_or_else(|| Error::Internal("no JSON-RPC response in SSE stream".to_string()))
}

fn sse_response_for_id(buf: &str, id: u64) -> Option<Value> {
    for block in buf.split("\n\n") {
        if let Some(SseFrame::Response(v)) = parse_sse_event_block(block) {
            if v.get("id").and_then(Value::as_u64) == Some(id) {
                return Some(v);
            }
        }
    }
    // Fallback for single-line SSE buffers without trailing blank line.
    for line in buf.lines() {
        let Some(data) = line.strip_prefix("data:") else {
            continue;
        };
        let Ok(v) = serde_json::from_str::<Value>(data.trim()) else {
            continue;
        };
        if v.get("id").and_then(Value::as_u64) == Some(id) {
            return Some(v);
        }
    }
    None
}

/// Validate a JSON-RPC 2.0 response envelope.
pub(crate) fn validate_rpc_result<'a>(
    envelope: &'a Value,
    id: u64,
    method: &str,
) -> Result<&'a Value> {
    if let Some(err) = envelope.get("error") {
        return Err(Error::Internal(format!("mcp {method} failed: {err}")));
    }
    if envelope.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || envelope.get("id").and_then(Value::as_u64) != Some(id)
    {
        return Err(Error::Internal(format!(
            "mcp {method} failed: not a JSON-RPC 2.0 response"
        )));
    }
    envelope
        .get("result")
        .ok_or_else(|| Error::Internal(format!("mcp {method} failed: response carries no result")))
}

pub(crate) fn check_http_status(status: reqwest::StatusCode) -> Result<()> {
    if status.is_success() {
        return Ok(());
    }
    let code = status.as_u16();
    Err(match code {
        401 | 403 => Error::Internal(format!(
            "authentication failed (HTTP {code}) — authenticate or check configured credentials"
        )),
        500..=599 => Error::Internal(format!("server error (HTTP {code})")),
        _ => Error::Internal(format!("unexpected HTTP {code} from server")),
    })
}

pub(crate) fn classify_send_error(e: reqwest::Error, url: &str) -> Error {
    let url = scrub_url(url);
    if e.is_timeout() {
        Error::Internal(format!("request to {url} timed out"))
    } else if e.is_connect() {
        Error::Internal(format!("unreachable from daemon host: {url}"))
    } else {
        let e = e.without_url();
        Error::Internal(format!("request to {url} failed: {e}"))
    }
}

pub(crate) fn scrub_url(url: &str) -> String {
    let Ok(mut u) = reqwest::Url::parse(url) else {
        return "<configured url>".to_string();
    };
    let _ = u.set_username("");
    let _ = u.set_password(None);
    u.set_query(None);
    u.set_fragment(None);
    u.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sse_event_block_parses_multiline_data_and_ignores_comments() {
        let block = ": keepalive\nid: 42\ndata: {\"jsonrpc\":\"2.0\",\ndata: \"method\":\"notifications/tools/list_changed\",\"params\":{}}\n";
        let frame = parse_sse_event_block(block).expect("parsed notification");
        match frame {
            SseFrame::Notification { method, .. } => {
                assert_eq!(method, "notifications/tools/list_changed");
            }
            SseFrame::Response(_) => panic!("expected notification"),
        }
        assert!(parse_sse_event_block(": just a comment\n").is_none());
    }
}
