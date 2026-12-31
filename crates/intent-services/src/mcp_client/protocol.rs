//! Pure MCP 2026-07-28 wire-protocol builders, parsers, error classification,
//! and pagination/auth helpers.

use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};

use super::{MCP_CLIENT_NAME, MCP_EVENTS_EXTENSION_ID, MCP_MODERN_PROTOCOL_VERSION};

/// Standard `_meta` keys defined by MCP 2026-07-28.
pub(crate) const META_PROTOCOL_VERSION: &str = "io.modelcontextprotocol/protocolVersion";
pub(crate) const META_CLIENT_INFO: &str = "io.modelcontextprotocol/clientInfo";
pub(crate) const META_CLIENT_CAPABILITIES: &str = "io.modelcontextprotocol/clientCapabilities";
pub(crate) const META_SERVER_INFO: &str = "io.modelcontextprotocol/serverInfo";
pub(crate) const META_SUBSCRIPTION_ID: &str = "io.modelcontextprotocol/subscriptionId";

/// MCP 2026-07-28 + SEP-3415 reserved JSON-RPC error codes (`-32020..=-32099`).
pub(crate) const ERR_HEADER_MISMATCH: i64 = -32020;
pub(crate) const ERR_MISSING_REQUIRED_CAPABILITY: i64 = -32021;
pub(crate) const ERR_UNSUPPORTED_PROTOCOL_VERSION: i64 = -32022;
pub(crate) const ERR_NOT_FOUND: i64 = -32023;
pub(crate) const ERR_FORBIDDEN: i64 = -32024;
pub(crate) const ERR_RESOURCE_EXHAUSTED: i64 = -32025;
pub(crate) const ERR_UNSUPPORTED: i64 = -32026;
pub(crate) const ERR_CALLBACK_ENDPOINT_ERROR: i64 = -32027;
pub(crate) const ERR_METHOD_NOT_FOUND: i64 = -32601;
pub(crate) const ERR_INVALID_PARAMS: i64 = -32602;

/// Human-readable name for a specification-defined MCP JSON-RPC error code.
#[must_use]
pub(crate) fn mcp_error_code_name(code: i64) -> Option<&'static str> {
    match code {
        ERR_HEADER_MISMATCH => Some("HeaderMismatch"),
        ERR_MISSING_REQUIRED_CAPABILITY => Some("MissingRequiredClientCapability"),
        ERR_UNSUPPORTED_PROTOCOL_VERSION => Some("UnsupportedProtocolVersion"),
        ERR_NOT_FOUND => Some("NotFound"),
        ERR_FORBIDDEN => Some("Forbidden"),
        ERR_RESOURCE_EXHAUSTED => Some("ResourceExhausted"),
        ERR_UNSUPPORTED => Some("Unsupported"),
        ERR_CALLBACK_ENDPOINT_ERROR => Some("CallbackEndpointError"),
        ERR_METHOD_NOT_FOUND => Some("MethodNotFound"),
        ERR_INVALID_PARAMS => Some("InvalidParams"),
        _ => None,
    }
}

/// Modern protocol versions supported by this client, newest first.
pub(crate) const SUPPORTED_MODERN_VERSIONS: &[&str] = &[MCP_MODERN_PROTOCOL_VERSION];

/// Parsed `server/discover` result.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DiscoverInfo {
    pub(crate) supported_versions: Vec<String>,
    pub(crate) capabilities: Value,
    pub(crate) extensions: Vec<String>,
    pub(crate) server_info: Option<Value>,
    pub(crate) ttl_ms: Option<u64>,
    pub(crate) cache_scope: CacheScope,
}

/// Caching scope on `CacheableResult` (SEP-2549).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum CacheScope {
    Public,
    #[default]
    Private,
}

/// Recognized modern-era JSON-RPC errors that prove the peer speaks 2026-07-28+
/// (clients MUST NOT fall back to legacy `initialize` on these).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ModernRpcError {
    HeaderMismatch {
        message: String,
    },
    MissingRequiredClientCapability {
        message: String,
    },
    UnsupportedProtocolVersion {
        message: String,
        supported: Vec<String>,
    },
}

/// Parsed `resultType` discriminator (SEP-2322).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ResultType {
    /// Explicit `"complete"` or omitted (legacy servers).
    Complete,
    /// Multi Round-Trip Request interim response requiring client input.
    InputRequired {
        input_requests: Option<Value>,
        request_state: Option<String>,
    },
    /// Any other extension-defined result type (e.g. `"task"`).
    Other(String),
}

/// Build the per-request `io.modelcontextprotocol/clientCapabilities` object.
/// `include_elicitation` is enabled only for interactive agent turns with a live UI.
#[must_use]
pub(crate) fn build_client_capabilities(include_elicitation: bool) -> Value {
    let mut caps = Map::new();
    caps.insert(
        "extensions".to_string(),
        json!({
            MCP_EVENTS_EXTENSION_ID: {},
        }),
    );
    if include_elicitation {
        caps.insert(
            "elicitation".to_string(),
            json!({
                "form": {},
                "url": {},
            }),
        );
    }
    Value::Object(caps)
}

/// Build the `_meta` object required on every modern 2026-07-28 MCP request.
#[must_use]
pub(crate) fn build_modern_meta(version: &str, capabilities: &Value) -> Value {
    json!({
        META_PROTOCOL_VERSION: version,
        META_CLIENT_INFO: {
            "name": MCP_CLIENT_NAME,
            "version": env!("CARGO_PKG_VERSION"),
        },
        META_CLIENT_CAPABILITIES: capabilities,
    })
}

/// Inject modern `_meta` fields into `params` (turning non-object/null into an object),
/// preserving any caller-supplied `_meta` keys that do not collide.
#[must_use]
pub(crate) fn attach_modern_meta(params: Value, version: &str, capabilities: &Value) -> Value {
    let mut obj = match params {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    let modern_meta = build_modern_meta(version, capabilities);
    let mut merged_meta = obj
        .remove("_meta")
        .and_then(|v| match v {
            Value::Object(m) => Some(m),
            _ => None,
        })
        .unwrap_or_default();
    if let Value::Object(modern_map) = modern_meta {
        for (k, v) in modern_map {
            merged_meta.insert(k, v);
        }
    }
    obj.insert("_meta".to_string(), Value::Object(merged_meta));
    Value::Object(obj)
}

/// Pick the highest modern protocol version supported by both this client and the server.
#[must_use]
pub(crate) fn select_modern_version(supported: &[String]) -> Option<String> {
    SUPPORTED_MODERN_VERSIONS
        .iter()
        .find(|candidate| supported.iter().any(|s| s == *candidate))
        .map(|s| (*s).to_string())
}

/// Extract sorted extension identifiers from a `capabilities` object.
#[must_use]
pub(crate) fn extract_extensions(capabilities: &Value) -> Vec<String> {
    let mut exts: Vec<String> = capabilities
        .get("extensions")
        .and_then(Value::as_object)
        .map(|obj| obj.keys().cloned().collect())
        .unwrap_or_default();
    exts.sort();
    exts
}

/// Parse caching hints (`ttlMs`, `cacheScope`) from any `CacheableResult`.
#[must_use]
pub(crate) fn parse_cache_hints(result: &Value) -> (Option<u64>, CacheScope) {
    let ttl_ms = result.get("ttlMs").and_then(Value::as_u64);
    let scope = match result.get("cacheScope").and_then(Value::as_str) {
        Some("public") => CacheScope::Public,
        _ => CacheScope::Private,
    };
    (ttl_ms, scope)
}

/// Accumulates `ttlMs` and `cacheScope` across paginated list pages using
/// absolute `Instant` deadlines captured when each page is received, so slow
/// later pages cannot extend an earlier page's expiry past its advertised lifetime.
#[derive(Debug, Clone)]
pub(crate) struct PageCacheAccumulator {
    seen_page: bool,
    cacheable: bool,
    earliest_expiry: Option<Instant>,
    scope: CacheScope,
}

impl Default for PageCacheAccumulator {
    fn default() -> Self {
        Self {
            seen_page: false,
            cacheable: true,
            earliest_expiry: None,
            scope: CacheScope::Public,
        }
    }
}

impl PageCacheAccumulator {
    /// Record one page's `(ttl_ms, scope)` at the `Instant` it arrived.
    pub(crate) fn record_page(&mut self, hints: (Option<u64>, CacheScope), received_at: Instant) {
        self.seen_page = true;
        if matches!(hints.1, CacheScope::Private) {
            self.scope = CacheScope::Private;
        }
        match hints.0.filter(|&ms| ms > 0) {
            Some(ms) if self.cacheable => {
                let capped = Duration::from_millis(ms).min(Duration::from_secs(3_600));
                if let Some(deadline) = received_at.checked_add(capped) {
                    self.earliest_expiry = Some(
                        self.earliest_expiry
                            .map_or(deadline, |prev| prev.min(deadline)),
                    );
                } else {
                    self.cacheable = false;
                    self.earliest_expiry = None;
                }
            }
            _ => {
                self.cacheable = false;
                self.earliest_expiry = None;
            }
        }
    }

    /// Compute the remaining cacheable lifetime `(remaining_ttl_ms, scope)` at `now`.
    /// Returns `None` if no pages were recorded; returns `Some((None, scope))` when
    /// any page was non-cacheable or has already expired by `now`.
    #[must_use]
    pub(crate) fn finish(&self, now: Instant) -> Option<(Option<u64>, CacheScope)> {
        if !self.seen_page {
            return None;
        }
        let remaining_ms = if self.cacheable {
            self.earliest_expiry.and_then(|deadline| {
                deadline
                    .checked_duration_since(now)
                    .map(|rem| u64::try_from(rem.as_millis()).unwrap_or(u64::MAX))
                    .filter(|&ms| ms > 0)
            })
        } else {
            None
        };
        Some((remaining_ms, self.scope))
    }
}

/// Parse a `server/discover` JSON-RPC `result` into [`DiscoverInfo`].
///
/// Returns `None` when `supportedVersions` is missing or empty (which catches
/// permissive legacy servers that echo `{}` for unknown methods).
#[must_use]
pub(crate) fn parse_discover_result(result: &Value) -> Option<DiscoverInfo> {
    let obj = result.as_object()?;
    if !matches!(parse_result_type(result), ResultType::Complete) {
        return None;
    }
    let supported_versions: Vec<String> = obj
        .get("supportedVersions")
        .and_then(Value::as_array)?
        .iter()
        .filter_map(|v| v.as_str().filter(|s| !s.is_empty()).map(String::from))
        .collect();
    if supported_versions.is_empty() {
        return None;
    }
    let capabilities = obj
        .get("capabilities")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let extensions = extract_extensions(&capabilities);
    let server_info = obj
        .get("_meta")
        .and_then(|meta| meta.get(META_SERVER_INFO))
        .cloned();
    let (ttl_ms, cache_scope) = parse_cache_hints(result);
    Some(DiscoverInfo {
        supported_versions,
        capabilities,
        extensions,
        server_info,
        ttl_ms,
        cache_scope,
    })
}

/// Inspect a JSON-RPC error code + optional data for recognized 2026-07-28 modern errors.
#[must_use]
pub(crate) fn classify_modern_rpc_error(
    code: i64,
    message: &str,
    data: Option<&Value>,
) -> Option<ModernRpcError> {
    match code {
        ERR_HEADER_MISMATCH => Some(ModernRpcError::HeaderMismatch {
            message: message.to_string(),
        }),
        ERR_MISSING_REQUIRED_CAPABILITY => Some(ModernRpcError::MissingRequiredClientCapability {
            message: message.to_string(),
        }),
        ERR_UNSUPPORTED_PROTOCOL_VERSION => {
            let supported = data
                .and_then(|d| d.get("supported"))
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            Some(ModernRpcError::UnsupportedProtocolVersion {
                message: message.to_string(),
                supported,
            })
        }
        _ => None,
    }
}

/// Inspect a JSON-RPC response envelope for a recognized modern error.
#[must_use]
pub(crate) fn classify_modern_envelope_error(envelope: &Value) -> Option<ModernRpcError> {
    let err = envelope.get("error")?.as_object()?;
    let code = err.get("code")?.as_i64()?;
    let message = err
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("MCP protocol error");
    classify_modern_rpc_error(code, message, err.get("data"))
}

/// Parse `resultType` on a JSON-RPC `result`. Missing field defaults to `Complete`
/// for backward compatibility with pre-2026-07-28 servers (SEP-2322).
#[must_use]
pub(crate) fn parse_result_type(result: &Value) -> ResultType {
    match result.get("resultType").and_then(Value::as_str) {
        None | Some("complete") => ResultType::Complete,
        Some("input_required") => ResultType::InputRequired {
            input_requests: result.get("inputRequests").cloned(),
            request_state: result
                .get("requestState")
                .and_then(Value::as_str)
                .map(String::from),
        },
        Some(other) => ResultType::Other(other.to_string()),
    }
}

/// Extract the pagination cursor from a list result.
///
/// Per MCP 2026-07-28 (PR #1942), an empty string `""` is a valid cursor and
/// MUST NOT be treated as end-of-results; only absent or `null` terminates pagination.
#[must_use]
pub(crate) fn next_pagination_cursor(result: &Value) -> Option<String> {
    result
        .get("nextCursor")
        .and_then(Value::as_str)
        .map(String::from)
}

/// Extract `_meta["io.modelcontextprotocol/subscriptionId"]` from notification params.
#[must_use]
pub(crate) fn notification_subscription_id(params: &Value) -> Option<Value> {
    params
        .get("_meta")
        .and_then(|m| m.get(META_SUBSCRIPTION_ID))
        .filter(|v| v.is_i64() || v.is_u64() || v.is_string())
        .cloned()
}

/// Parse `scope="..."` from an HTTP 403 `WWW-Authenticate: Bearer error="insufficient_scope", ...`
/// header (SEP-2350 / RFC 6750 §3.1).
#[must_use]
pub(crate) fn parse_insufficient_scope_challenge(header_value: &str) -> Option<Vec<String>> {
    let lower = header_value.to_ascii_lowercase();
    if !lower.contains("insufficient_scope") {
        return None;
    }
    let scope_raw = extract_auth_param(header_value, "scope")?;
    let scopes: Vec<String> = scope_raw
        .split_whitespace()
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect();
    if scopes.is_empty() {
        None
    } else {
        Some(scopes)
    }
}

fn extract_auth_param(header: &str, name: &str) -> Option<String> {
    let lower = header.to_ascii_lowercase();
    let needle = format!("{name}=");
    let mut offset = 0;
    while let Some(pos) = lower[offset..].find(&needle) {
        let abs = offset + pos;
        let boundary_ok = abs == 0
            || !lower.as_bytes()[abs - 1].is_ascii_alphanumeric()
                && lower.as_bytes()[abs - 1] != b'_';
        if boundary_ok {
            let rest = header[abs + needle.len()..].trim_start();
            if let Some(after_quote) = rest.strip_prefix('"') {
                let mut value = String::new();
                let mut chars = after_quote.chars();
                while let Some(c) = chars.next() {
                    if c == '\\' {
                        if let Some(escaped) = chars.next() {
                            value.push(escaped);
                        }
                    } else if c == '"' {
                        return Some(value);
                    } else {
                        value.push(c);
                    }
                }
                return None;
            }
            let end = rest
                .find(|c: char| c == ',' || c.is_ascii_whitespace())
                .unwrap_or(rest.len());
            return Some(rest[..end].to_string());
        }
        offset = abs + needle.len();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discover_requires_non_empty_supported_versions() {
        assert!(parse_discover_result(&json!({})).is_none());
        assert!(parse_discover_result(&json!({ "supportedVersions": [] })).is_none());
        let ok = parse_discover_result(&json!({
            "resultType": "complete",
            "supportedVersions": ["2026-07-28"],
            "capabilities": {
                "tools": { "listChanged": true },
                "extensions": { "io.modelcontextprotocol/events": { "listChanged": true } }
            },
            "_meta": {
                "io.modelcontextprotocol/serverInfo": { "name": "demo", "version": "1.0" }
            },
            "ttlMs": 60000,
            "cacheScope": "public"
        }))
        .expect("valid discover");
        assert_eq!(ok.supported_versions, vec!["2026-07-28"]);
        assert_eq!(ok.extensions, vec!["io.modelcontextprotocol/events"]);
        assert_eq!(ok.ttl_ms, Some(60_000));
        assert_eq!(ok.cache_scope, CacheScope::Public);
    }

    #[test]
    fn empty_string_is_valid_pagination_cursor() {
        assert_eq!(
            next_pagination_cursor(&json!({ "nextCursor": "" })),
            Some(String::new())
        );
        assert_eq!(next_pagination_cursor(&json!({ "nextCursor": null })), None);
        assert_eq!(next_pagination_cursor(&json!({})), None);
    }

    #[test]
    fn result_type_defaults_to_complete_when_absent() {
        assert_eq!(
            parse_result_type(&json!({ "tools": [] })),
            ResultType::Complete
        );
        assert_eq!(
            parse_result_type(&json!({ "resultType": "complete" })),
            ResultType::Complete
        );
        assert!(matches!(
            parse_result_type(&json!({
                "resultType": "input_required",
                "requestState": "opaque",
                "inputRequests": { "a": { "method": "elicitation/create" } }
            })),
            ResultType::InputRequired {
                request_state: Some(_),
                input_requests: Some(_),
            }
        ));
    }

    #[test]
    fn classifies_modern_rpc_errors() {
        let env = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "error": {
                "code": -32022,
                "message": "Unsupported protocol version",
                "data": { "supported": ["2026-07-28", "2025-11-25"] }
            }
        });
        assert_eq!(
            classify_modern_envelope_error(&env),
            Some(ModernRpcError::UnsupportedProtocolVersion {
                message: "Unsupported protocol version".to_string(),
                supported: vec!["2026-07-28".to_string(), "2025-11-25".to_string()],
            })
        );
        assert!(classify_modern_envelope_error(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "error": { "code": -32601, "message": "Method not found" }
        }))
        .is_none());
    }

    #[test]
    fn parses_step_up_insufficient_scope_header() {
        let header = r#"Bearer error="insufficient_scope", scope="files:read events:subscribe", resource_metadata="https://example.com/.well-known/oauth-protected-resource""#;
        assert_eq!(
            parse_insufficient_scope_challenge(header),
            Some(vec![
                "files:read".to_string(),
                "events:subscribe".to_string()
            ])
        );
        assert_eq!(
            parse_insufficient_scope_challenge(r#"Bearer error="invalid_token", scope="a""#),
            None
        );
    }

    #[test]
    fn page_cache_accumulator_preserves_absolute_expiry_and_strictest_scope() {
        let t0 = Instant::now();

        // Page 1 ttl=1000ms at t0; page 2 arrives at t0+2000ms with ttl=60000ms -> already expired!
        let mut expired = PageCacheAccumulator::default();
        expired.record_page((Some(1_000), CacheScope::Public), t0);
        let t2 = t0 + Duration::from_millis(2_000);
        expired.record_page((Some(60_000), CacheScope::Public), t2);
        assert_eq!(expired.finish(t2), Some((None, CacheScope::Public)));

        // Page 1 ttl=1000ms at t0; page 2 arrives at t0+400ms with ttl=60000ms -> only 600ms left.
        let mut partial = PageCacheAccumulator::default();
        partial.record_page((Some(1_000), CacheScope::Private), t0);
        let t1 = t0 + Duration::from_millis(400);
        partial.record_page((Some(60_000), CacheScope::Public), t1);
        assert_eq!(partial.finish(t1), Some((Some(600), CacheScope::Private)));

        // Absent or zero TTL on any page marks the combined catalog non-cacheable.
        let mut zero = PageCacheAccumulator::default();
        zero.record_page((Some(0), CacheScope::Public), t0);
        zero.record_page((Some(60_000), CacheScope::Public), t0);
        assert_eq!(zero.finish(t0), Some((None, CacheScope::Public)));

        let mut absent = PageCacheAccumulator::default();
        absent.record_page((None, CacheScope::Public), t0);
        absent.record_page((Some(60_000), CacheScope::Public), t0);
        assert_eq!(absent.finish(t0), Some((None, CacheScope::Public)));
    }
}
