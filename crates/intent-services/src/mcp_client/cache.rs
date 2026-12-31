//! Per-hub MCP response cache honoring `ttlMs` and `cacheScope` (`public` vs `private`),
//! with atomic invalidation-epoch fencing so stale in-flight requests from replaced or
//! invalidated runtimes cannot poison newer entries.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::Value;
use sha2::{Digest, Sha256};

use super::headers::HeaderMapping;
use super::protocol::CacheScope;

/// Hard upper bound on any server-advertised `ttlMs` (1 hour).
const MAX_CACHE_TTL: Duration = Duration::from_secs(3_600);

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

#[derive(Default)]
struct CacheState {
    entries: HashMap<CacheKey, CacheEntry>,
    epochs: HashMap<(String, CacheKind), u64>,
}

impl CacheState {
    fn epoch(&self, server_id: &str, kind: CacheKind) -> u64 {
        self.epochs
            .get(&(server_id.to_string(), kind))
            .copied()
            .unwrap_or(0)
    }

    fn bump_epoch(&mut self, server_id: &str, kind: CacheKind) {
        let entry = self
            .epochs
            .entry((server_id.to_string(), kind))
            .or_insert(0);
        *entry = entry.wrapping_add(1);
    }
}

/// Thread-safe per-hub MCP cache honoring `ttlMs`, `cacheScope`, and epoch fencing.
#[derive(Default)]
pub(crate) struct McpCache {
    state: Mutex<CacheState>,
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

    /// Snapshot the current invalidation epoch for `(server_id, kind)` BEFORE issuing
    /// an outbound request so [`Self::put_if_epoch`] can reject stale completions.
    #[must_use]
    pub(crate) fn epoch(&self, server_id: &str, kind: CacheKind) -> u64 {
        self.state.lock().unwrap().epoch(server_id, kind)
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
        let mut guard = self.state.lock().unwrap();
        for scope_key in [format!("priv:{auth_fingerprint}"), "pub".to_string()] {
            let key = CacheKey {
                server_id: server_id.to_string(),
                kind,
                scope_key,
            };
            if let Some(entry) = guard.entries.get(&key) {
                if entry.expires_at > now {
                    return Some((entry.value.clone(), entry.header_mappings.clone()));
                }
                guard.entries.remove(&key);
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
        let guard = self.state.lock().unwrap();
        for scope_key in [format!("priv:{auth_fingerprint}"), "pub".to_string()] {
            let key = CacheKey {
                server_id: server_id.to_string(),
                kind,
                scope_key,
            };
            if let Some(entry) = guard.entries.get(&key) {
                if let Some(m) = entry.header_mappings.get(item_name) {
                    return Some(m.clone());
                }
            }
        }
        None
    }

    /// Atomically insert a response into the cache ONLY if the invalidation epoch for
    /// `(server_id, kind)` still equals `expected_epoch`. Returns `false` and drops the
    /// write if the server was stopped, replaced, or invalidated while the request was
    /// in flight.
    #[expect(
        clippy::too_many_arguments,
        reason = "fenced cache insertion carries key, scope, TTL, payload, header mappings, and expected epoch"
    )]
    pub(crate) fn put_if_epoch(
        &self,
        server_id: &str,
        kind: CacheKind,
        scope: CacheScope,
        auth_fingerprint: &str,
        ttl_ms: Option<u64>,
        value: Value,
        header_mappings: HashMap<String, Vec<HeaderMapping>>,
        expected_epoch: u64,
    ) -> bool {
        let ttl = ttl_ms.map_or(Duration::ZERO, |ms| {
            Duration::from_millis(ms).min(MAX_CACHE_TTL)
        });
        let mut guard = self.state.lock().unwrap();
        if guard.epoch(server_id, kind) != expected_epoch {
            return false;
        }
        if ttl.is_zero() && header_mappings.is_empty() {
            return true;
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
        guard.entries.insert(key, entry);
        true
    }

    /// Drop cached entries of `kind` for `server_id` and bump its invalidation epoch
    /// (e.g. on `list_changed` or `-32020`).
    pub(crate) fn invalidate_kind(&self, server_id: &str, kind: CacheKind) {
        let mut guard = self.state.lock().unwrap();
        guard
            .entries
            .retain(|k, _| !(k.server_id == server_id && k.kind == kind));
        guard.bump_epoch(server_id, kind);
    }

    /// Drop all cached entries for `server_id` and bump every kind's invalidation epoch
    /// (e.g. on stop, restart, replacement, or config update).
    pub(crate) fn invalidate_server(&self, server_id: &str) {
        let mut guard = self.state.lock().unwrap();
        guard.entries.retain(|k, _| k.server_id != server_id);
        guard.bump_epoch(server_id, CacheKind::ToolsList);
        guard.bump_epoch(server_id, CacheKind::EventsList);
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

        let ep1 = cache.epoch("srv-1", CacheKind::ToolsList);
        assert!(cache.put_if_epoch(
            "srv-1",
            CacheKind::ToolsList,
            CacheScope::Private,
            &fp_a,
            Some(60_000),
            json!({ "tools": ["a"] }),
            HashMap::new(),
            ep1,
        ));
        assert!(cache.get("srv-1", CacheKind::ToolsList, &fp_a).is_some());
        assert!(cache.get("srv-1", CacheKind::ToolsList, &fp_b).is_none());

        let ep2 = cache.epoch("srv-2", CacheKind::ToolsList);
        assert!(cache.put_if_epoch(
            "srv-2",
            CacheKind::ToolsList,
            CacheScope::Public,
            &fp_a,
            Some(60_000),
            json!({ "tools": ["shared"] }),
            HashMap::new(),
            ep2,
        ));
        assert!(cache.get("srv-2", CacheKind::ToolsList, &fp_b).is_some());

        cache.invalidate_kind("srv-2", CacheKind::ToolsList);
        assert!(cache.get("srv-2", CacheKind::ToolsList, &fp_b).is_none());
    }

    #[test]
    fn stale_in_flight_fill_is_rejected_after_invalidation_or_server_replacement() {
        let cache = McpCache::default();
        let fp = McpCache::auth_fingerprint(&[]);

        // Capture epoch before an in-flight request starts.
        let stale_epoch = cache.epoch("srv-1", CacheKind::ToolsList);
        // Server is restarted/replaced while the request is in flight.
        cache.invalidate_server("srv-1");
        let fresh_epoch = cache.epoch("srv-1", CacheKind::ToolsList);
        assert_ne!(stale_epoch, fresh_epoch);

        // Newer runtime populates the cache.
        assert!(cache.put_if_epoch(
            "srv-1",
            CacheKind::ToolsList,
            CacheScope::Public,
            &fp,
            Some(60_000),
            json!({ "tools": ["new"] }),
            HashMap::new(),
            fresh_epoch,
        ));

        // Stale in-flight request completes later — must be rejected and preserve ["new"].
        assert!(!cache.put_if_epoch(
            "srv-1",
            CacheKind::ToolsList,
            CacheScope::Public,
            &fp,
            Some(60_000),
            json!({ "tools": ["old"] }),
            HashMap::new(),
            stale_epoch,
        ));
        let (val, _) = cache.get("srv-1", CacheKind::ToolsList, &fp).unwrap();
        assert_eq!(val, json!({ "tools": ["new"] }));
    }
}
