//! Modular MCP 2026-07-28 + dual-era client implementation for [`crate::mcp_servers::McpHub`].
//!
//! Splits the hand-written client cleanly into:
//! - [`protocol`]: per-request `_meta`, `server/discover`, `resultType`, error codes,
//!   pagination (`""` is valid), and `WWW-Authenticate` step-up scope parsing.
//! - [`headers`]: Streamable HTTP `Mcp-Method`, `Mcp-Name`, `x-mcp-header` validation and
//!   extraction, and Base64 sentinel encoding (`=?base64?...?=`).
//! - [`cache`]: `ttlMs` + `cacheScope` (`public` / `private`) response cache.
//! - [`http`]: dual-era Streamable HTTP requests, probes, and long-lived POST SSE streams
//!   (shared by `subscriptions/listen` and `events/stream`).
//! - [`subscriptions`]: `subscriptions/listen` background listener for `list_changed`
//!   notifications over HTTP SSE and stdio.

pub(crate) mod cache;
pub(crate) mod events;
pub(crate) mod headers;
pub(crate) mod http;
pub(crate) mod protocol;
pub(crate) mod subscriptions;

use serde_json::Value;

/// Latest MCP specification revision spoken natively by the client.
pub(crate) const MCP_MODERN_PROTOCOL_VERSION: &str = "2026-07-28";

/// Latest legacy `initialize`-based revision advertised on fallback.
pub(crate) const MCP_LEGACY_HTTP_VERSION: &str = "2025-11-25";

/// Legacy stdio `initialize` revision (broad compatibility down to 2024-11-05).
pub(crate) const MCP_LEGACY_STDIO_VERSION: &str = "2024-11-05";

/// Official Events extension identifier (SEP-3415).
pub(crate) const MCP_EVENTS_EXTENSION_ID: &str = "io.modelcontextprotocol/events";

/// Client identity sent in `_meta["io.modelcontextprotocol/clientInfo"]` and `initialize`.
pub(crate) const MCP_CLIENT_NAME: &str = "intentd";

/// Maximum pages followed across paginated list endpoints (`tools/list`, `events/list`)
/// to protect against buggy servers emitting looping cursors.
pub(crate) const MAX_PAGINATION_PAGES: usize = 100;

/// Negotiated protocol era cached for a running stdio server or probed HTTP endpoint.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ServerEra {
    /// Stateless MCP (`2026-07-28` and later): per-request `_meta`, `server/discover`,
    /// no `initialize` handshake or `Mcp-Session-Id`.
    Modern(ModernServerMeta),
    /// Legacy handshake-based MCP (`2025-11-25` and earlier).
    Legacy(LegacyServerMeta),
}

impl ServerEra {
    #[must_use]
    pub(crate) fn protocol_version(&self) -> &str {
        match self {
            Self::Modern(m) => &m.version,
            Self::Legacy(l) => &l.version,
        }
    }

    #[must_use]
    pub(crate) fn is_modern(&self) -> bool {
        matches!(self, Self::Modern(_))
    }

    #[must_use]
    pub(crate) fn extensions(&self) -> Vec<String> {
        match self {
            Self::Modern(m) => m.extensions.clone(),
            Self::Legacy(l) => l.extensions.clone(),
        }
    }

    #[must_use]
    pub(crate) fn supports_tools_list_changed(&self) -> bool {
        match self {
            Self::Modern(m) => m
                .capabilities
                .get("tools")
                .and_then(|t| t.get("listChanged"))
                .and_then(Value::as_bool)
                .unwrap_or(false),
            Self::Legacy(_) => false,
        }
    }

    #[must_use]
    pub(crate) fn supports_events_list_changed(&self) -> bool {
        match self {
            Self::Modern(m) => m
                .capabilities
                .get("extensions")
                .and_then(|ext| ext.get(MCP_EVENTS_EXTENSION_ID))
                .and_then(|cfg| cfg.get("listChanged"))
                .and_then(Value::as_bool)
                .unwrap_or(false),
            Self::Legacy(_) => false,
        }
    }
}

/// Capabilities and discovery metadata cached for a modern server.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ModernServerMeta {
    pub(crate) version: String,
    pub(crate) capabilities: Value,
    pub(crate) extensions: Vec<String>,
    pub(crate) server_info: Option<Value>,
}

/// Negotiated metadata cached for a legacy `initialize`-based server.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LegacyServerMeta {
    pub(crate) version: String,
    pub(crate) extensions: Vec<String>,
}
