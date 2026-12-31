//! In-memory response cache honoring MCP 2026-07-28 `ttlMs` and `cacheScope` (SEP-2549).

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::Value;
use sha2::{Digest, Sha256};

use super::headers::HeaderMapping;
use super::protocol::CacheScope;

/// Hard ceiling on honored `ttlMs` so a misconfigured server cannot pin stale data forever.
const MAX_CACHE_TTL: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CacheKey {
    server_id: String,
    kind: CacheKind,
    scope_key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum CacheKind {
    ToolsList,
    EventsList,
}

#[derive(Debug, Clone)]
struct CacheEntry {
    value: Value,
    expires_at: Instant,
    header_mappings: HashMap<String, Vec<HeaderMapping>>,
}

/// Thread-safe per-hub MCP cache honoring `ttlMs` and `cacheScope`.
#[derive(Default)]
pub(crate) struct McpCache {
    entries: Mutex<HashMap<CacheKey, CacheEntry>>,
}

impl McpCache {
    /// Compute an opaque fingerprint for the effective `Authorization` header (for `private` scope).
    #[must_use]
    pub(crate) fn auth_fingerprint(headers: &[(String, String)]) -> String {
        let auth = headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
            .map_or("", |(_, v)| v.as_str());
        let digest = Sha256::digest(auth.as_bytes());
        let mut hex = String::with_capacity(digest.len() * 2);
        for byte in digest {
            use std::fmt::Write as _;
            let _ = write!(hex, "{byte:02x}");
        }
        hex
    }

    /// Look up a fresh cached response for `(server_id, kind)`. Checks private scope first,
    /// then public scope.
    #[must_use]
    pub(crate) fn get(
        &self,
        server_id: &str,
        kind: CacheKind,
        auth_fingerprint: &str,
    ) -> Option<(Value, HashMap<String, Vec<HeaderMapping>>)> {
        let now = Instant::now();
        let mut guard = self.entries.lock().unwrap();
        for scope_key in [format!("priv:{auth_fingerprint}"), "pub".to_string()] {
            let key = CacheKey {
                server_id: server_id.to_string(),
                kind,
                scope_key,
            };
            if let Some(entry) = guard.get(&key) {
                if entry.expires_at > now {
                    return Some((entry.value.clone(), entry.header_mappings.clone()));
                }
                guard.remove(&key);
            }
        }
        None
    }

    /// Look up cached `x-mcp-header` mappings for a specific tool or event name, even if the
    /// list response has no positive TTL (mappings from the last list call stay usable until
    /// invalidated or replaced).
    #[must_use]
    pub(crate) fn header_mappings_for(
        &self,
        server_id: &str,
        kind: CacheKind,
        auth_fingerprint: &str,
        item_name: &str,
    ) -> Option<Vec<HeaderMapping>> {
        let guard = self.entries.lock().unwrap();
        for scope_key in [format!("priv:{auth_fingerprint}"), "pub".to_string()] {
            let key = CacheKey {
                server_id: server_id.to_string(),
                kind,
                scope_key,
            };
            if let Some(entry) = guard.get(&key) {
                if let Some(m) = entry.header_mappings.get(item_name) {
                    return Some(m.clone());
                }
            }
        }
        None
    }

    /// Insert a response into the cache. When `ttl_ms` is `None` or `0`, the value is not
    /// served as a cached list hit (`expires_at = now`), while `header_mappings` (if non-empty)
    /// are still recorded for `Mcp-Param-*` extraction.
    #[expect(
        clippy::too_many_arguments,
        reason = "cache insertion carries key, scope, TTL, payload, and extracted header mappings"
    )]
    pub(crate) fn put(
        &self,
        server_id: &str,
        kind: CacheKind,
        scope: CacheScope,
        auth_fingerprint: &str,
        ttl_ms: Option<u64>,
        value: Value,
        header_mappings: HashMap<String, Vec<HeaderMapping>>,
    ) {
        let ttl = ttl_ms.map_or(Duration::ZERO, |ms| {
            Duration::from_millis(ms).min(MAX_CACHE_TTL)
        });
        if ttl.is_zero() && header_mappings.is_empty() {
            return;
        }
        let scope_key = match scope {
            CacheScope::Public => "pub".to_string(),
            CacheScope::Private => format!("priv:{auth_fingerprint}"),
        };
        let key = CacheKey {
            server_id: server_id.to_string(),
            kind,
            scope_key,
        };
        let entry = CacheEntry {
            value,
            expires_at: Instant::now() + ttl,
            header_mappings,
        };
        self.entries.lock().unwrap().insert(key, entry);
    }

    /// Drop cached entries of `kind` for `server_id` (e.g. on `list_changed` or `-32020`).
    pub(crate) fn invalidate_kind(&self, server_id: &str, kind: CacheKind) {
        self.entries
            .lock()
            .unwrap()
            .retain(|k, _| !(k.server_id == server_id && k.kind == kind));
    }

    /// Drop all cached entries for `server_id` (e.g. on stop, restart, or config update).
    pub(crate) fn invalidate_server(&self, server_id: &str) {
        self.entries
            .lock()
            .unwrap()
            .retain(|k, _| k.server_id != server_id);
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn private_scope_isolates_auth_principals_and_public_shares() {
        let cache = McpCache::default();
        let fp_a = McpCache::auth_fingerprint(&[("Authorization".into(), "Bearer tok-a".into())]);
        let fp_b = McpCache::auth_fingerprint(&[("Authorization".into(), "Bearer tok-b".into())]);

        cache.put(
            "srv-1",
            CacheKind::ToolsList,
            CacheScope::Private,
            &fp_a,
            Some(60_000),
            json!({ "tools": ["a"] }),
            HashMap::new(),
        );
        assert!(cache.get("srv-1", CacheKind::ToolsList, &fp_a).is_some());
        assert!(cache.get("srv-1", CacheKind::ToolsList, &fp_b).is_none());

        cache.put(
            "srv-2",
            CacheKind::ToolsList,
            CacheScope::Public,
            &fp_a,
            Some(60_000),
            json!({ "tools": ["shared"] }),
            HashMap::new(),
        );
        assert!(cache.get("srv-2", CacheKind::ToolsList, &fp_b).is_some());

        cache.invalidate_kind("srv-2", CacheKind::ToolsList);
        assert!(cache.get("srv-2", CacheKind::ToolsList, &fp_b).is_none());
    }
}
