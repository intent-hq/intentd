//! Streamable HTTP standard request headers (`Mcp-Method`, `Mcp-Name`),
//! `x-mcp-header` schema validation & extraction (`Mcp-Param-{Name}`), and
//! Base64 sentinel value encoding (SEP-2243).

use std::collections::{HashMap, HashSet};

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use serde_json::Value;

const BASE64_SENTINEL_PREFIX: &str = "=?base64?";
const BASE64_SENTINEL_SUFFIX: &str = "?=";
/// Safe JavaScript integer bounds (`-(2^53 - 1)` .. `2^53 - 1`).
const JS_MAX_SAFE_INT: i64 = (1_i64 << 53) - 1;
const JS_MIN_SAFE_INT: i64 = -JS_MAX_SAFE_INT;

/// Primitive schema type allowed on an `x-mcp-header` property.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeaderParamKind {
    String,
    Integer,
    Boolean,
}

/// A validated `x-mcp-header` extraction rule for one tool or event parameter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeaderMapping {
    /// Static chain of `properties` keys from the root `inputSchema` object.
    pub(crate) path: Vec<String>,
    /// Value of `x-mcp-header`; emitted as `Mcp-Param-{suffix}`.
    pub(crate) suffix: String,
    pub(crate) kind: HeaderParamKind,
}

/// Encode a header value for `Mcp-Name` or `Mcp-Param-*` per MCP 2026-07-28.
///
/// Plain ASCII visible chars (`0x21..=0x7E`), space (`0x20`), and HTAB (`0x09`)
/// with no leading/trailing whitespace and not matching `=?base64?...?=` are sent
/// verbatim; everything else uses `=?base64?{base64(utf8)}?=`.
#[must_use]
pub(crate) fn encode_header_value(raw: &str) -> String {
    if is_plain_safe_header_value(raw) {
        raw.to_string()
    } else {
        format!(
            "{BASE64_SENTINEL_PREFIX}{}{BASE64_SENTINEL_SUFFIX}",
            BASE64_STANDARD.encode(raw.as_bytes())
        )
    }
}

fn is_plain_safe_header_value(raw: &str) -> bool {
    if raw.starts_with(BASE64_SENTINEL_PREFIX) && raw.ends_with(BASE64_SENTINEL_SUFFIX) {
        return false;
    }
    let bytes = raw.as_bytes();
    if let (Some(&first), Some(&last)) = (bytes.first(), bytes.last()) {
        if matches!(first, b' ' | b'\t') || matches!(last, b' ' | b'\t') {
            return false;
        }
    }
    bytes
        .iter()
        .all(|&b| (0x21..=0x7E).contains(&b) || b == b' ' || b == b'\t')
}

/// RFC 9110 Section 5.1 HTTP field-name token syntax (`1*tchar`).
fn is_valid_http_token(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

/// Validate and extract all `x-mcp-header` mappings from a tool or event `inputSchema`.
///
/// Returns `Err(reason)` if any `x-mcp-header` annotation violates SEP-2243
/// constraints (invalid token, duplicate case-insensitive name, non-primitive or
/// `number` type, or placement outside a static `properties` chain).
pub(crate) fn extract_x_mcp_headers(input_schema: &Value) -> Result<Vec<HeaderMapping>, String> {
    let mut mappings = Vec::new();
    let mut seen_lower = HashSet::new();
    let mut path = Vec::new();
    walk_schema(
        input_schema,
        true,
        &mut path,
        &mut seen_lower,
        &mut mappings,
    )?;
    Ok(mappings)
}

fn walk_schema(
    node: &Value,
    statically_reachable: bool,
    path: &mut Vec<String>,
    seen_lower: &mut HashSet<String>,
    mappings: &mut Vec<HeaderMapping>,
) -> Result<(), String> {
    let Some(obj) = node.as_object() else {
        return Ok(());
    };

    if let Some(annotation) = obj.get("x-mcp-header") {
        if !statically_reachable || path.is_empty() {
            return Err("x-mcp-header must only appear on properties statically reachable via properties keys".to_string());
        }
        let suffix = annotation
            .as_str()
            .ok_or_else(|| "x-mcp-header must be a string".to_string())?;
        if !is_valid_http_token(suffix) {
            return Err(format!(
                "x-mcp-header value `{suffix}` is not a valid RFC 9110 token"
            ));
        }
        let lower = suffix.to_ascii_lowercase();
        if !seen_lower.insert(lower) {
            return Err(format!(
                "duplicate case-insensitive x-mcp-header value `{suffix}`"
            ));
        }
        let kind = match obj.get("type").and_then(Value::as_str) {
            Some("string") => HeaderParamKind::String,
            Some("integer") => HeaderParamKind::Integer,
            Some("boolean") => HeaderParamKind::Boolean,
            Some(other) => {
                return Err(format!(
                    "x-mcp-header `{suffix}` applied to unsupported type `{other}` (only string, integer, boolean allowed)"
                ));
            }
            None => {
                return Err(format!(
                    "x-mcp-header `{suffix}` requires a primitive type (string, integer, or boolean)"
                ));
            }
        };
        mappings.push(HeaderMapping {
            path: path.clone(),
            suffix: suffix.to_string(),
            kind,
        });
    }

    for (key, value) in obj {
        if key == "x-mcp-header" {
            continue;
        }
        if key == "properties" {
            if let Some(props) = value.as_object() {
                for (prop_name, prop_schema) in props {
                    path.push(prop_name.clone());
                    walk_schema(
                        prop_schema,
                        statically_reachable,
                        path,
                        seen_lower,
                        mappings,
                    )?;
                    path.pop();
                }
            }
        } else {
            // Any other schema keyword (items, oneOf, anyOf, allOf, not, if/then/else,
            // $defs, additionalProperties, etc.) breaks static reachability — still scan
            // inside so an illicit nested `x-mcp-header` rejects the definition.
            walk_non_reachable(value, path, seen_lower, mappings)?;
        }
    }

    Ok(())
}

fn walk_non_reachable(
    node: &Value,
    path: &mut Vec<String>,
    seen_lower: &mut HashSet<String>,
    mappings: &mut Vec<HeaderMapping>,
) -> Result<(), String> {
    match node {
        Value::Object(_) => walk_schema(node, false, path, seen_lower, mappings),
        Value::Array(items) => {
            for item in items {
                walk_non_reachable(item, path, seen_lower, mappings)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Filter a `tools/list` or `events/list` array on Streamable HTTP, dropping any
/// definition with invalid `x-mcp-header` annotations (logging a warning per spec)
/// and collecting valid header mappings by item `name`.
#[must_use]
pub(crate) fn filter_and_index_definitions(
    items: Vec<Value>,
    kind: &str,
) -> (Vec<Value>, HashMap<String, Vec<HeaderMapping>>) {
    let mut valid = Vec::with_capacity(items.len());
    let mut index = HashMap::new();
    for item in items {
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("<unnamed>")
            .to_string();
        let mappings = match item.get("inputSchema") {
            Some(schema) => match extract_x_mcp_headers(schema) {
                Ok(m) => m,
                Err(reason) => {
                    tracing::warn!(
                        kind,
                        name = %name,
                        reason = %reason,
                        "excluding MCP definition with invalid x-mcp-header annotation"
                    );
                    continue;
                }
            },
            None => Vec::new(),
        };
        if !mappings.is_empty() {
            index.insert(name, mappings);
        }
        valid.push(item);
    }
    (valid, index)
}

/// Build the required Streamable HTTP metadata headers (`Mcp-Method`, `Mcp-Name`,
/// and `Mcp-Param-*`) for one 2026-07-28 POST request.
#[must_use]
pub(crate) fn build_request_headers(
    method: &str,
    params: &Value,
    header_mappings: Option<&[HeaderMapping]>,
) -> Vec<(String, String)> {
    let mut out = vec![("Mcp-Method".to_string(), method.to_string())];

    let mcp_name = match method {
        "tools/call" | "prompts/get" | "events/poll" | "events/stream" | "events/subscribe"
        | "events/unsubscribe" => params.get("name").and_then(Value::as_str),
        "resources/read" => params.get("uri").and_then(Value::as_str),
        _ => None,
    };
    if let Some(name) = mcp_name {
        out.push(("Mcp-Name".to_string(), encode_header_value(name)));
    }

    if let (Some(mappings), Some(arguments)) = (header_mappings, params.get("arguments")) {
        for mapping in mappings {
            if let Some(value) = lookup_path(arguments, &mapping.path) {
                if let Some(serialized) = serialize_header_param(value, mapping.kind) {
                    out.push((
                        format!("Mcp-Param-{}", mapping.suffix),
                        encode_header_value(&serialized),
                    ));
                }
            }
        }
    }

    out
}

fn lookup_path<'a>(root: &'a Value, path: &[String]) -> Option<&'a Value> {
    let mut current = root;
    for segment in path {
        current = current.as_object()?.get(segment)?;
    }
    (!current.is_null()).then_some(current)
}

fn serialize_header_param(value: &Value, kind: HeaderParamKind) -> Option<String> {
    match kind {
        HeaderParamKind::String => value.as_str().map(String::from),
        HeaderParamKind::Integer => value
            .as_i64()
            .filter(|n| (JS_MIN_SAFE_INT..=JS_MAX_SAFE_INT).contains(n))
            .map(|n| n.to_string()),
        HeaderParamKind::Boolean => value
            .as_bool()
            .map(|b| if b { "true" } else { "false" }.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn encodes_plain_non_ascii_whitespace_and_sentinel_values() {
        assert_eq!(encode_header_value("us-west1"), "us-west1");
        assert_eq!(
            encode_header_value("Hello, 世界"),
            "=?base64?SGVsbG8sIOS4lueVjA==?="
        );
        assert_eq!(encode_header_value(" padded "), "=?base64?IHBhZGRlZCA=?=");
        assert_eq!(
            encode_header_value("line1\nline2"),
            "=?base64?bGluZTEKbGluZTI=?="
        );
        assert_eq!(
            encode_header_value("=?base64?literal?="),
            "=?base64?PT9iYXNlNjQ/bGl0ZXJhbD89?="
        );
    }

    #[test]
    fn extracts_nested_static_x_mcp_headers_and_rejects_invalid_ones() {
        let valid = json!({
            "type": "object",
            "properties": {
                "region": { "type": "string", "x-mcp-header": "Region" },
                "nested": {
                    "type": "object",
                    "properties": {
                        "count": { "type": "integer", "x-mcp-header": "Count" },
                        "dryRun": { "type": "boolean", "x-mcp-header": "Dry-Run" }
                    }
                }
            }
        });
        let mappings = extract_x_mcp_headers(&valid).expect("valid schema");
        assert_eq!(mappings.len(), 3);

        let headers = build_request_headers(
            "tools/call",
            &json!({
                "name": "execute_sql",
                "arguments": {
                    "region": "us-west1",
                    "nested": { "count": 42, "dryRun": true }
                }
            }),
            Some(&mappings),
        );
        assert!(headers.contains(&("Mcp-Method".into(), "tools/call".into())));
        assert!(headers.contains(&("Mcp-Name".into(), "execute_sql".into())));
        assert!(headers.contains(&("Mcp-Param-Region".into(), "us-west1".into())));
        assert!(headers.contains(&("Mcp-Param-Count".into(), "42".into())));
        assert!(headers.contains(&("Mcp-Param-Dry-Run".into(), "true".into())));

        // Rejects number type
        assert!(extract_x_mcp_headers(&json!({
            "type": "object",
            "properties": { "ratio": { "type": "number", "x-mcp-header": "Ratio" } }
        }))
        .is_err());

        // Rejects case-insensitive duplicate
        assert!(extract_x_mcp_headers(&json!({
            "type": "object",
            "properties": {
                "a": { "type": "string", "x-mcp-header": "Region" },
                "b": { "type": "string", "x-mcp-header": "region" }
            }
        }))
        .is_err());

        // Rejects annotation inside array items / oneOf
        assert!(extract_x_mcp_headers(&json!({
            "type": "object",
            "properties": {
                "arr": {
                    "type": "array",
                    "items": { "type": "string", "x-mcp-header": "Item" }
                }
            }
        }))
        .is_err());
        assert!(extract_x_mcp_headers(&json!({
            "type": "object",
            "oneOf": [
                { "type": "object", "properties": { "a": { "type": "string", "x-mcp-header": "A" } } }
            ]
        }))
        .is_err());
    }

    #[test]
    fn filters_invalid_tool_defs_without_dropping_valid_ones() {
        let (valid, index) = filter_and_index_definitions(
            vec![
                json!({
                    "name": "good",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "region": { "type": "string", "x-mcp-header": "Region" } }
                    }
                }),
                json!({
                    "name": "bad",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "x": { "type": "number", "x-mcp-header": "Bad" } }
                    }
                }),
            ],
            "tool",
        );
        assert_eq!(valid.len(), 1);
        assert_eq!(valid[0]["name"], "good");
        assert!(index.contains_key("good"));
        assert!(!index.contains_key("bad"));
    }
}
