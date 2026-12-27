//! Native binary HTTP `Range` media streaming transport (PROTOCOL §1.5, §2.8, §5.9).
//!
//! Serves `GET` and `HEAD /media/<ticket>` on the WSS/HTTPS listener and on the
//! local UDS / Windows named pipe (via first-byte protocol dispatch), plus the
//! shared HTTP `Range` file streaming engine used by `/node/media` on executors.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use intent_core::cloud_session::CloudSession;
use intent_core::media::{
    file_etag, has_active_content_signature, is_allowed_media_mime, media_mime_from_extension,
    MediaOpen, MediaSource, MediaStreamMeta, MediaStreamRange, MAX_MEDIA_STREAM_BYTES,
    MEDIA_TICKET_TTL_SECS,
};
use intent_core::{Caller, HostRole, PrincipalId, WorkspaceApi, WorkspaceId};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use subtle::ConstantTimeEq as _;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncSeekExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::{broadcast, OwnedSemaphorePermit, Semaphore};

use crate::auth::{AsyncTokenStore, LegacyRotation, OriginPolicy};
use crate::http_head::{
    parse_upgrade_head, read_request_head, reject, reject_retry_after, reject_with_headers,
    ParsedUpgradeHead,
};

/// Prefix of the binary media HTTP endpoint.
pub const MEDIA_PATH_PREFIX: &str = "/media/";

/// Maximum concurrent binary media streams per listener.
pub const MAX_CONCURRENT_MEDIA_STREAMS: usize = 64;

/// Maximum concurrent binary media streams held by a single principal.
pub const MAX_MEDIA_STREAMS_PER_PRINCIPAL: usize = 16;

/// Keep-alive idle timeout between consecutive HTTP requests on one media socket.
const KEEPALIVE_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum HTTP requests served on one persistent keep-alive media connection.
const MAX_KEEPALIVE_REQUESTS: usize = 256;

/// Chunk size read from disk when streaming local files to the socket.
const DISK_STREAM_CHUNK_BYTES: usize = 64 * 1024;

/// Redact raw media tickets before logging any HTTP request path.
#[must_use]
pub fn redact_media_path(path: &str) -> &str {
    if path.starts_with(MEDIA_PATH_PREFIX) {
        "/media/<redacted>"
    } else {
        path
    }
}

/// Extract `<ticket>` from `/media/<ticket>` (rejecting extra slashes or empty
/// segments).
#[must_use]
pub fn extract_media_ticket(path: &str) -> Option<&str> {
    let rest = path.strip_prefix(MEDIA_PATH_PREFIX)?;
    if rest.is_empty() || rest.contains('/') || rest.contains('\\') || rest.len() > 4096 {
        return None;
    }
    Some(rest)
}

/// Credential binding embedded in a signed media streaming ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum MediaTicketCred {
    /// Minted over local UDS / Windows named pipe; valid ONLY on local UDS.
    Uds,
    /// Minted on an insecure dev listener (`auth_enabled == false`).
    InsecureDev,
    /// Minted with the legacy owner bearer token; bound to its SHA-256 hash so
    /// `server.rotateToken` invalidates outstanding tickets immediately.
    Legacy {
        #[serde(rename = "tokenHash")]
        token_hash: String,
    },
    /// Minted with a per-principal credential; re-checked against the store on
    /// every `GET` / `HEAD`.
    Principal {
        #[serde(rename = "tokenHash")]
        token_hash: String,
    },
    /// Minted with a cloud tenant access token; edge-verified by `intentd-router`
    /// and re-checked against live revocations.
    Cloud { session: CloudSession },
}

/// Signed payload inside `/media/<ticket>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaTicketPayload {
    pub v: u8,
    pub kid: String,
    pub jti: String,
    pub tid: String,
    pub sub: String,
    pub cred: MediaTicketCred,
    pub wid: String,
    pub source: MediaSource,
    pub exp: u64,
}

/// Why ticket verification failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TicketVerifyError {
    Malformed,
    UnknownKey,
    BadSignature,
    Expired,
    WrongTenant,
}

/// Compute RFC 2104 HMAC-SHA256 over `data` using `key`.
#[must_use]
pub fn hmac_sha256(key: &[u8; 32], data: &[u8]) -> [u8; 32] {
    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5Cu8; 64];
    for (i, &b) in key.iter().enumerate() {
        ipad[i] ^= b;
        opad[i] ^= b;
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(data);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    outer.finalize().into()
}

/// Sign `payload` into `<b64url(json)>.<b64url(hmac)>`.
///
/// # Errors
/// Returns an error if serialization fails.
pub fn sign_media_ticket(
    key: &[u8; 32],
    payload: &MediaTicketPayload,
) -> intent_core::Result<String> {
    let json = serde_json::to_vec(payload)
        .map_err(|e| intent_core::Error::Internal(format!("serialize media ticket: {e}")))?;
    let encoded_payload = URL_SAFE_NO_PAD.encode(&json);
    let mac = hmac_sha256(key, encoded_payload.as_bytes());
    let encoded_mac = URL_SAFE_NO_PAD.encode(mac);
    Ok(format!("{encoded_payload}.{encoded_mac}"))
}

/// Verify a signed ticket using `lookup_key(tenant_id, key_id)`, checking
/// format, constant-time HMAC-SHA256, expiry, and optional `expected_tenant`.
///
/// # Errors
/// Returns a [`TicketVerifyError`] describing the refusal reason.
pub fn verify_media_ticket(
    raw: &str,
    now_unix: u64,
    expected_tenant: Option<&str>,
    lookup_key: impl FnOnce(&str, &str) -> Option<[u8; 32]>,
) -> Result<MediaTicketPayload, TicketVerifyError> {
    let (encoded_payload, encoded_mac) = raw.split_once('.').ok_or(TicketVerifyError::Malformed)?;
    if encoded_payload.is_empty() || encoded_mac.is_empty() || encoded_mac.contains('.') {
        return Err(TicketVerifyError::Malformed);
    }
    let mac_bytes = URL_SAFE_NO_PAD
        .decode(encoded_mac)
        .map_err(|_| TicketVerifyError::Malformed)?;
    if mac_bytes.len() != 32 {
        return Err(TicketVerifyError::Malformed);
    }
    let payload_bytes = URL_SAFE_NO_PAD
        .decode(encoded_payload)
        .map_err(|_| TicketVerifyError::Malformed)?;
    let payload: MediaTicketPayload =
        serde_json::from_slice(&payload_bytes).map_err(|_| TicketVerifyError::Malformed)?;
    if payload.v != 1
        || payload.kid.is_empty()
        || payload.tid.is_empty()
        || payload.wid.is_empty()
        || payload.jti.is_empty()
    {
        return Err(TicketVerifyError::Malformed);
    }
    if let Some(expected) = expected_tenant {
        if payload.tid != expected {
            return Err(TicketVerifyError::WrongTenant);
        }
    }
    let key = lookup_key(&payload.tid, &payload.kid).ok_or(TicketVerifyError::UnknownKey)?;
    let expected_mac = hmac_sha256(&key, encoded_payload.as_bytes());
    if expected_mac.ct_eq(mac_bytes.as_slice()).unwrap_u8() != 1 {
        return Err(TicketVerifyError::BadSignature);
    }
    if payload.exp <= now_unix {
        return Err(TicketVerifyError::Expired);
    }
    Ok(payload)
}

/// Current Unix epoch seconds.
#[must_use]
pub fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Default ticket expiry timestamp (`now + MEDIA_TICKET_TTL_SECS`).
#[must_use]
pub fn default_ticket_exp() -> u64 {
    now_unix_secs().saturating_add(MEDIA_TICKET_TTL_SECS)
}

/// Outcome of parsing an HTTP `Range` header against a known `total_size`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParsedRange {
    /// Valid single byte range `[start, end_inclusive]`.
    Satisfied(MediaStreamRange),
    /// Range header is malformed or outside `[0, total_size)` → `416`.
    Unsatisfiable,
    /// Multi-range header (e.g. `bytes=0-10, 20-30`) → serve full `200 OK`.
    FallbackFull,
}

/// Parse an RFC 9110 `Range` header for a resource of `total_size` bytes.
#[must_use]
pub fn parse_byte_range(header: &str, total_size: u64) -> ParsedRange {
    let trimmed = header.trim();
    let Some(spec) = trimmed.strip_prefix("bytes=") else {
        return ParsedRange::Unsatisfiable;
    };
    if spec.contains(',') {
        return ParsedRange::FallbackFull;
    }
    if total_size == 0 {
        return ParsedRange::Unsatisfiable;
    }
    let Some((start_str, end_str)) = spec.split_once('-') else {
        return ParsedRange::Unsatisfiable;
    };
    let start_str = start_str.trim();
    let end_str = end_str.trim();
    if start_str.is_empty() && end_str.is_empty() {
        return ParsedRange::Unsatisfiable;
    }
    if start_str.is_empty() {
        let Ok(suffix) = end_str.parse::<u64>() else {
            return ParsedRange::Unsatisfiable;
        };
        if suffix == 0 {
            return ParsedRange::Unsatisfiable;
        }
        let start = total_size.saturating_sub(suffix);
        return ParsedRange::Satisfied(MediaStreamRange {
            start,
            end_inclusive: total_size - 1,
        });
    }
    let Ok(start) = start_str.parse::<u64>() else {
        return ParsedRange::Unsatisfiable;
    };
    if start >= total_size {
        return ParsedRange::Unsatisfiable;
    }
    let end_inclusive = if end_str.is_empty() {
        total_size - 1
    } else {
        let Ok(end) = end_str.parse::<u64>() else {
            return ParsedRange::Unsatisfiable;
        };
        if end < start {
            return ParsedRange::Unsatisfiable;
        }
        end.min(total_size - 1)
    };
    ParsedRange::Satisfied(MediaStreamRange {
        start,
        end_inclusive,
    })
}

/// Whether `If-Range` permits returning `206 Partial Content` for `etag`.
#[must_use]
pub fn if_range_matches(if_range: Option<&str>, etag: &str) -> bool {
    let Some(val) = if_range.map(str::trim).filter(|s| !s.is_empty()) else {
        return true;
    };
    if val.starts_with('"') {
        val == etag
    } else {
        false
    }
}

/// Listener-wide and per-principal concurrency cap for active media streams.
#[derive(Clone, Debug)]
pub struct MediaStreamLimiter {
    global: Arc<Semaphore>,
    per_principal: Arc<Mutex<HashMap<String, usize>>>,
    max_per_principal: usize,
}

impl Default for MediaStreamLimiter {
    fn default() -> Self {
        Self::new(
            MAX_CONCURRENT_MEDIA_STREAMS,
            MAX_MEDIA_STREAMS_PER_PRINCIPAL,
        )
    }
}

impl MediaStreamLimiter {
    #[must_use]
    pub fn new(max_global: usize, max_per_principal: usize) -> Self {
        Self {
            global: Arc::new(Semaphore::new(max_global)),
            per_principal: Arc::new(Mutex::new(HashMap::new())),
            max_per_principal,
        }
    }

    pub fn try_acquire(&self, principal_key: &str) -> Option<MediaStreamPermit> {
        let permit = self.global.clone().try_acquire_owned().ok()?;
        let mut map = self
            .per_principal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let held = map.get(principal_key).copied().unwrap_or(0);
        if held >= self.max_per_principal {
            return None;
        }
        map.insert(principal_key.to_owned(), held + 1);
        Some(MediaStreamPermit {
            _permit: permit,
            per_principal: self.per_principal.clone(),
            principal_key: principal_key.to_owned(),
        })
    }
}

pub struct MediaStreamPermit {
    _permit: OwnedSemaphorePermit,
    per_principal: Arc<Mutex<HashMap<String, usize>>>,
    principal_key: String,
}

impl Drop for MediaStreamPermit {
    fn drop(&mut self) {
        let mut map = self
            .per_principal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = map.get_mut(&self.principal_key) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                map.remove(&self.principal_key);
            }
        }
    }
}

/// Context passed by the HTTPS/WSS or UDS listener into the shared media HTTP
/// server.
#[expect(clippy::struct_excessive_bools)]
pub(crate) struct MediaServeContext {
    pub api: Arc<dyn WorkspaceApi>,
    pub limiter: MediaStreamLimiter,
    pub origin_policy: OriginPolicy,
    pub token_store: Option<AsyncTokenStore>,
    pub auth_enabled: bool,
    pub is_uds: bool,
    pub is_cloud: bool,
    pub router_mtls: bool,
    pub expected_tenant: Option<String>,
    pub connections: Option<crate::connection_set::ConnectionHook>,
}

async fn wait_watch_true(rx: &mut tokio::sync::watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
    std::future::pending::<()>().await;
}

/// Serve one or more HTTP/1.1 `GET`/`HEAD /media/<ticket>` requests over a
/// connection (supporting `Connection: keep-alive`).
pub(crate) async fn serve_media_http<S>(
    mut stream: S,
    first_head: ParsedUpgradeHead,
    ctx: MediaServeContext,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (close_tx, mut close_rx) = tokio::sync::watch::channel(false);
    let _conn_guard = if let Some(hook) = &ctx.connections {
        let Some(guard) = hook.register(move || {
            let _ = close_tx.send(true);
        }) else {
            return reject(&mut stream, 503, "Service Unavailable").await;
        };
        Some(guard)
    } else {
        None
    };

    let mut current = first_head;
    for req_idx in 0..MAX_KEEPALIVE_REQUESTS {
        if *close_rx.borrow() {
            break;
        }
        let wants_keep_alive = req_idx + 1 < MAX_KEEPALIVE_REQUESTS
            && current
                .connection
                .as_deref()
                .is_none_or(|c| !c.eq_ignore_ascii_case("close"));
        let keep_alive =
            serve_one_media_request(&mut stream, &current, &ctx, wants_keep_alive, &mut close_rx)
                .await?;
        if !keep_alive || *close_rx.borrow() {
            let _ = stream.shutdown().await;
            return Ok(());
        }
        let next_raw = tokio::select! {
            biased;
            () = wait_watch_true(&mut close_rx) => {
                let _ = stream.shutdown().await;
                return Ok(());
            }
            res = tokio::time::timeout(KEEPALIVE_IDLE_TIMEOUT, read_request_head(&mut stream)) => {
                let Ok(Ok(raw)) = res else {
                    let _ = stream.shutdown().await;
                    return Ok(());
                };
                raw
            }
        };
        let Some(next_head) = parse_upgrade_head(&next_raw) else {
            return reject(&mut stream, 400, "Bad Request").await;
        };
        if !next_head.path.starts_with(MEDIA_PATH_PREFIX) {
            return reject(&mut stream, 404, "Not Found").await;
        }
        current = next_head;
    }
    let _ = stream.shutdown().await;
    Ok(())
}

/// Serve HTTP/1.1 `/media/<ticket>` requests over a local UDS / Windows named
/// pipe connection after first-byte protocol sniffing detected `GET` or `HEAD`.
pub(crate) async fn serve_uds_media_http<S>(
    mut stream: S,
    api: Arc<dyn WorkspaceApi>,
    limiter: MediaStreamLimiter,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let raw =
        match tokio::time::timeout(Duration::from_secs(10), read_request_head(&mut stream)).await {
            Ok(Ok(raw)) => raw,
            Ok(Err(e)) => return Err(e),
            Err(_) => return reject(&mut stream, 408, "Request Timeout").await,
        };
    let Some(head) = parse_upgrade_head(&raw) else {
        return reject(&mut stream, 400, "Bad Request").await;
    };
    if !head.path.starts_with(MEDIA_PATH_PREFIX) {
        return reject(&mut stream, 404, "Not Found").await;
    }
    let ctx = MediaServeContext {
        expected_tenant: Some(api.media_tenant_id()),
        api,
        limiter,
        origin_policy: OriginPolicy::default(),
        token_store: None,
        auth_enabled: false,
        is_uds: true,
        is_cloud: false,
        router_mtls: false,
        connections: None,
    };
    serve_media_http(stream, head, ctx).await
}

/// Returns `Ok(true)` if the connection may remain open for keep-alive.
async fn serve_one_media_request<S>(
    stream: &mut S,
    head: &ParsedUpgradeHead,
    ctx: &MediaServeContext,
    wants_keep_alive: bool,
    conn_closed: &mut tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let is_head = head.method.eq_ignore_ascii_case("HEAD");
    let is_get = head.method.eq_ignore_ascii_case("GET");
    if !is_get && !is_head {
        reject_with_headers(stream, 405, "Method Not Allowed", "Allow: GET, HEAD\r\n").await?;
        return Ok(false);
    }

    if !ctx.is_uds && !ctx.origin_policy.is_allowed(head.origin.as_deref()) {
        reject(stream, 403, "Forbidden").await?;
        return Ok(false);
    }

    let Some(raw_ticket) = extract_media_ticket(&head.path) else {
        reject(stream, 404, "Not Found").await?;
        return Ok(false);
    };

    let expected_tenant = ctx.expected_tenant.as_deref();
    let payload =
        match verify_media_ticket(raw_ticket, now_unix_secs(), expected_tenant, |_, kid| {
            ctx.api.media_ticket_verify_key(kid)
        }) {
            Ok(p) => p,
            Err(TicketVerifyError::WrongTenant) => {
                reject(stream, 403, "Forbidden").await?;
                return Ok(false);
            }
            Err(_) => {
                reject(stream, 401, "Unauthorized").await?;
                return Ok(false);
            }
        };

    // Subscribe to revocations BEFORE checking credentials so a concurrent
    // revocation cannot be missed.
    let mut principal_revocations = ctx.api.subscribe_principal_revocations();
    let mut legacy_rotation: Option<LegacyRotation> = None;
    let mut revoked_principal: Option<PrincipalId> = None;
    let mut cloud_session: Option<CloudSession> = None;

    let caller = match &payload.cred {
        MediaTicketCred::Uds => {
            if !ctx.is_uds {
                reject(stream, 401, "Unauthorized").await?;
                return Ok(false);
            }
            crate::auth::ResolvedCredential::Legacy
                .into_caller(ctx.api.as_ref())
                .await
                .unwrap_or(Caller::Daemon)
        }
        MediaTicketCred::InsecureDev => {
            if ctx.auth_enabled || ctx.is_cloud {
                reject(stream, 401, "Unauthorized").await?;
                return Ok(false);
            }
            crate::auth::ResolvedCredential::Legacy
                .into_caller(ctx.api.as_ref())
                .await
                .unwrap_or(Caller::Daemon)
        }
        MediaTicketCred::Legacy { token_hash } => {
            if ctx.is_cloud {
                reject(stream, 401, "Unauthorized").await?;
                return Ok(false);
            }
            if ctx.auth_enabled {
                let Some(store) = ctx.token_store.as_ref() else {
                    reject(stream, 401, "Unauthorized").await?;
                    return Ok(false);
                };
                let Some(current_token) = store.load_token().await else {
                    reject(stream, 401, "Unauthorized").await?;
                    return Ok(false);
                };
                let current_hash = crate::auth::hash_token(&current_token);
                if current_hash
                    .as_bytes()
                    .ct_eq(token_hash.as_bytes())
                    .unwrap_u8()
                    != 1
                {
                    reject(stream, 401, "Unauthorized").await?;
                    return Ok(false);
                }
                legacy_rotation = Some(LegacyRotation::new(store, &current_token));
            }
            crate::auth::ResolvedCredential::Legacy
                .into_caller(ctx.api.as_ref())
                .await
                .unwrap_or(Caller::Daemon)
        }
        MediaTicketCred::Principal { token_hash } => {
            if ctx.is_cloud {
                reject(stream, 401, "Unauthorized").await?;
                return Ok(false);
            }
            let Ok(Some(resolved)) = ctx
                .api
                .resolve_principal_credential(token_hash.clone())
                .await
            else {
                reject(stream, 401, "Unauthorized").await?;
                return Ok(false);
            };
            if resolved.as_str() != payload.sub {
                reject(stream, 401, "Unauthorized").await?;
                return Ok(false);
            }
            let Some(caller) = crate::auth::ResolvedCredential::Principal(resolved.clone())
                .into_caller(ctx.api.as_ref())
                .await
            else {
                reject(stream, 401, "Unauthorized").await?;
                return Ok(false);
            };
            revoked_principal = Some(resolved);
            caller
        }
        MediaTicketCred::Cloud { session } => {
            if !ctx.is_cloud || !ctx.router_mtls {
                reject(stream, 403, "Forbidden").await?;
                return Ok(false);
            }
            if session.tenant != payload.tid || ctx.api.is_cloud_session_revoked(session) {
                reject(stream, 401, "Unauthorized").await?;
                return Ok(false);
            }
            let principal_id = PrincipalId::from(payload.sub.clone());
            let Ok(role) = ctx.api.principal_host_role(principal_id.clone()).await else {
                reject(stream, 401, "Unauthorized").await?;
                return Ok(false);
            };
            revoked_principal = Some(principal_id.clone());
            cloud_session = Some(session.clone());
            Caller::Wire {
                principal_id,
                host_role: role,
            }
        }
    };

    let Some(_permit) = ctx.limiter.try_acquire(&payload.sub) else {
        reject_retry_after(stream, 503, "Service Unavailable", 5).await?;
        return Ok(false);
    };

    let workspace_id = WorkspaceId::from(payload.wid.clone());
    let has_conditional_or_range = head.range.is_some() || head.if_none_match.is_some();

    // Fast path for unconditional `GET`: open once without a separate `media_inspect`.
    if !is_head && !has_conditional_or_range {
        let opened = match intent_core::with_caller(
            caller,
            ctx.api
                .media_open_range(workspace_id, payload.source, None, true),
        )
        .await
        {
            Ok(open) => open,
            Err(err) => {
                write_media_error(stream, &err).await?;
                return Ok(false);
            }
        };
        if !is_allowed_media_mime(&opened.meta().mime_type) {
            reject(stream, 415, "Unsupported Media Type").await?;
            return Ok(false);
        }
        return stream_opened_media(
            stream,
            opened,
            None,
            head.origin.as_deref(),
            wants_keep_alive,
            ctx.api.as_ref(),
            &mut principal_revocations,
            &mut legacy_rotation,
            revoked_principal.as_ref(),
            cloud_session.as_ref(),
            conn_closed,
        )
        .await;
    }

    let inspect_meta = match intent_core::with_caller(
        caller.clone(),
        ctx.api
            .media_inspect(workspace_id.clone(), payload.source.clone()),
    )
    .await
    {
        Ok(meta) => meta,
        Err(err) => {
            write_media_error(stream, &err).await?;
            return Ok(false);
        }
    };

    if !is_allowed_media_mime(&inspect_meta.mime_type) {
        reject(stream, 415, "Unsupported Media Type").await?;
        return Ok(false);
    }

    // Handle conditional `If-None-Match` → `304 Not Modified`.
    if let Some(inm) = head.if_none_match.as_deref() {
        if inm.trim() == inspect_meta.etag || inm.trim() == "*" {
            let headers =
                format_common_headers(&inspect_meta, head.origin.as_deref(), wants_keep_alive);
            let resp = format!("HTTP/1.1 304 Not Modified\r\n{headers}\r\n");
            stream.write_all(resp.as_bytes()).await?;
            stream.flush().await?;
            return Ok(wants_keep_alive);
        }
    }

    // Evaluate `Range` + `If-Range`.
    let effective_range: Option<MediaStreamRange> = match head.range.as_deref() {
        Some(range_hdr) if if_range_matches(head.if_range.as_deref(), &inspect_meta.etag) => {
            match parse_byte_range(range_hdr, inspect_meta.size) {
                ParsedRange::Satisfied(r) => Some(r),
                ParsedRange::FallbackFull => None,
                ParsedRange::Unsatisfiable => {
                    let extra = format!(
                        "Accept-Ranges: bytes\r\nContent-Range: bytes */{}\r\n",
                        inspect_meta.size
                    );
                    reject_with_headers(stream, 416, "Range Not Satisfiable", &extra).await?;
                    return Ok(false);
                }
            }
        }
        _ => None,
    };

    // Answer `HEAD` directly from `inspect_meta` without a redundant second open.
    if is_head {
        write_media_headers(
            stream,
            &inspect_meta,
            effective_range,
            head.origin.as_deref(),
            wants_keep_alive,
        )
        .await?;
        stream.flush().await?;
        return Ok(wants_keep_alive);
    }

    let mut opened = match intent_core::with_caller(
        caller.clone(),
        ctx.api.media_open_range(
            workspace_id.clone(),
            payload.source.clone(),
            effective_range,
            true,
        ),
    )
    .await
    {
        Ok(open) => open,
        Err(err) => {
            write_media_error(stream, &err).await?;
            return Ok(false);
        }
    };

    // Guard against concurrent mutation between inspect and open so we never emit
    // inconsistent `Content-Range` / `If-Range` headers.
    let final_range = if let Some(r) = effective_range {
        let actual_meta = opened.meta();
        if actual_meta.size == inspect_meta.size && actual_meta.etag == inspect_meta.etag {
            Some(r)
        } else if !if_range_matches(head.if_range.as_deref(), &actual_meta.etag) {
            opened = match intent_core::with_caller(
                caller,
                ctx.api
                    .media_open_range(workspace_id, payload.source, None, true),
            )
            .await
            {
                Ok(open) => open,
                Err(err) => {
                    write_media_error(stream, &err).await?;
                    return Ok(false);
                }
            };
            None
        } else if r.end_inclusive < actual_meta.size {
            Some(r)
        } else {
            let extra = format!(
                "Accept-Ranges: bytes\r\nContent-Range: bytes */{}\r\n",
                actual_meta.size
            );
            reject_with_headers(stream, 416, "Range Not Satisfiable", &extra).await?;
            return Ok(false);
        }
    } else {
        None
    };

    if !is_allowed_media_mime(&opened.meta().mime_type) {
        reject(stream, 415, "Unsupported Media Type").await?;
        return Ok(false);
    }

    stream_opened_media(
        stream,
        opened,
        final_range,
        head.origin.as_deref(),
        wants_keep_alive,
        ctx.api.as_ref(),
        &mut principal_revocations,
        &mut legacy_rotation,
        revoked_principal.as_ref(),
        cloud_session.as_ref(),
        conn_closed,
    )
    .await
}

/// Serve `GET` or `HEAD /node/media` on an executor daemon (PROTOCOL §1.5, §2.6).
pub(crate) async fn serve_node_media_http<S>(
    mut stream: S,
    head: &ParsedUpgradeHead,
    root: &Path,
    rel_path: &str,
    mut executor_revocations: Option<broadcast::Receiver<intent_core::ExecutorCredentialId>>,
    credential_id: intent_core::ExecutorCredentialId,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let is_head = head.method.eq_ignore_ascii_case("HEAD");
    let is_get = head.method.eq_ignore_ascii_case("GET");
    if !is_get && !is_head {
        return reject_with_headers(
            &mut stream,
            405,
            "Method Not Allowed",
            "Allow: GET, HEAD\r\n",
        )
        .await;
    }
    let Some(mime_type) = media_mime_from_extension(rel_path) else {
        return reject(&mut stream, 415, "Unsupported Media Type").await;
    };
    let root_str = root.to_string_lossy().into_owned();
    let rel_owned = rel_path.to_owned();
    let mime_owned = mime_type.to_owned();
    let inspect = tokio::task::spawn_blocking(move || {
        inspect_executor_file(&root_str, &rel_owned, &mime_owned)
    })
    .await
    .map_err(|e| std::io::Error::other(format!("node media inspect failed: {e}")))?;

    let (full_path, meta) = match inspect {
        Ok(found) => found,
        Err((status, reason)) => return reject(&mut stream, status, reason).await,
    };

    let effective_range = match head.range.as_deref() {
        Some(range_hdr) if if_range_matches(head.if_range.as_deref(), &meta.etag) => {
            match parse_byte_range(range_hdr, meta.size) {
                ParsedRange::Satisfied(r) => Some(r),
                ParsedRange::FallbackFull => None,
                ParsedRange::Unsatisfiable => {
                    let extra = format!(
                        "Accept-Ranges: bytes\r\nContent-Range: bytes */{}\r\n",
                        meta.size
                    );
                    return reject_with_headers(&mut stream, 416, "Range Not Satisfiable", &extra)
                        .await;
                }
            }
        }
        _ => None,
    };

    let (status_line, start, length) = match effective_range {
        Some(r) => ("HTTP/1.1 206 Partial Content", r.start, r.len()),
        None => ("HTTP/1.1 200 OK", 0, meta.size),
    };
    let mut header_block = format!(
        "{status_line}\r\nContent-Type: {}\r\nContent-Length: {length}\r\nAccept-Ranges: bytes\r\nETag: {}\r\nX-Content-Type-Options: nosniff\r\nContent-Security-Policy: default-src 'none'; sandbox\r\nReferrer-Policy: no-referrer\r\nCache-Control: private, no-cache\r\nConnection: close\r\n",
        meta.mime_type, meta.etag
    );
    if let Some(r) = effective_range {
        let _ = write!(
            header_block,
            "Content-Range: bytes {}-{}/{}\r\n",
            r.start, r.end_inclusive, meta.size
        );
    }
    header_block.push_str("\r\n");
    stream.write_all(header_block.as_bytes()).await?;
    if is_head || length == 0 {
        stream.flush().await?;
        let _ = stream.shutdown().await;
        return Ok(());
    }

    let mut file = tokio::fs::File::open(&full_path).await?;
    if start > 0 {
        file.seek(std::io::SeekFrom::Start(start)).await?;
    }
    let mut remaining = length;
    let mut buf = vec![0u8; DISK_STREAM_CHUNK_BYTES];
    while remaining > 0 {
        let want = usize::try_from(remaining.min(buf.len() as u64)).unwrap_or(buf.len());
        let read_fut = file.read(&mut buf[..want]);
        let n = tokio::select! {
            biased;
            () = await_executor_revocation(&mut executor_revocations, &credential_id) => {
                let _ = stream.shutdown().await;
                return Ok(());
            }
            res = read_fut => res?,
        };
        if n == 0 {
            break;
        }
        remaining -= n as u64;
        tokio::select! {
            biased;
            () = await_executor_revocation(&mut executor_revocations, &credential_id) => {
                let _ = stream.shutdown().await;
                return Ok(());
            }
            res = stream.write_all(&buf[..n]) => res?,
        }
    }
    stream.flush().await?;
    let _ = stream.shutdown().await;
    Ok(())
}

fn inspect_executor_file(
    root: &str,
    rel_path: &str,
    mime_type: &str,
) -> Result<(std::path::PathBuf, MediaStreamMeta), (u16, &'static str)> {
    use std::io::Read as _;

    if root.is_empty() || rel_path.is_empty() || rel_path.contains('\0') {
        return Err((404, "Not Found"));
    }
    let root_path = Path::new(root);
    let canonical_root = intent_core::canonicalize(root_path).map_err(|_| (404, "Not Found"))?;
    let rel = Path::new(rel_path);
    if rel.is_absolute()
        || rel.components().any(|c| {
            matches!(
                c,
                std::path::Component::ParentDir
                    | std::path::Component::RootDir
                    | std::path::Component::Prefix(_)
            )
        })
    {
        return Err((404, "Not Found"));
    }
    let joined = canonical_root.join(rel);
    let canonical_target = intent_core::canonicalize(&joined).map_err(|_| (404, "Not Found"))?;
    if !canonical_target.starts_with(&canonical_root) {
        return Err((404, "Not Found"));
    }
    let md = std::fs::metadata(&canonical_target).map_err(|_| (404, "Not Found"))?;
    if !md.is_file() {
        return Err((404, "Not Found"));
    }
    let size = md.len();
    if size > MAX_MEDIA_STREAM_BYTES {
        return Err((413, "Payload Too Large"));
    }
    if size > 0 {
        let mut f = std::fs::File::open(&canonical_target).map_err(|_| (404, "Not Found"))?;
        let mut prefix = [0u8; 64];
        let n = f.read(&mut prefix).map_err(|_| (404, "Not Found"))?;
        if has_active_content_signature(&prefix[..n]) {
            return Err((415, "Unsupported Media Type"));
        }
    }
    let (mtime_secs, mtime_nanos) = md
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or((0, 0), |d| (d.as_secs(), d.subsec_nanos()));
    Ok((
        canonical_target,
        MediaStreamMeta {
            mime_type: mime_type.to_owned(),
            size,
            etag: file_etag(mtime_secs, mtime_nanos, size),
            immutable: false,
            canonical_resource: rel_path.to_owned(),
        },
    ))
}

async fn write_media_headers<W: AsyncWrite + Unpin>(
    stream: &mut W,
    meta: &MediaStreamMeta,
    effective_range: Option<MediaStreamRange>,
    origin: Option<&str>,
    wants_keep_alive: bool,
) -> std::io::Result<(u64, u64)> {
    let (status_line, start, length) = match effective_range {
        Some(r) => ("HTTP/1.1 206 Partial Content", r.start, r.len()),
        None => ("HTTP/1.1 200 OK", 0, meta.size),
    };
    let common = format_common_headers(meta, origin, wants_keep_alive);
    let mut header_block = format!(
        "{status_line}\r\nContent-Type: {}\r\nContent-Length: {length}\r\n{common}",
        meta.mime_type
    );
    if let Some(r) = effective_range {
        let _ = write!(
            header_block,
            "Content-Range: bytes {}-{}/{}\r\n",
            r.start, r.end_inclusive, meta.size
        );
    }
    header_block.push_str("\r\n");
    stream.write_all(header_block.as_bytes()).await?;
    Ok((start, length))
}

#[expect(clippy::too_many_arguments)]
async fn stream_opened_media<S>(
    stream: &mut S,
    opened: MediaOpen,
    effective_range: Option<MediaStreamRange>,
    origin: Option<&str>,
    wants_keep_alive: bool,
    api: &dyn WorkspaceApi,
    principal_revocations: &mut Option<broadcast::Receiver<intent_core::PrincipalRevocation>>,
    legacy_rotation: &mut Option<LegacyRotation>,
    revoked_principal: Option<&PrincipalId>,
    cloud_session: Option<&CloudSession>,
    conn_closed: &mut tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let meta = opened.meta();
    let expected_len = effective_range.map_or(meta.size, MediaStreamRange::len);
    if expected_len > 0 && matches!(opened, MediaOpen::Stream { stream: None, .. }) {
        reject(stream, 500, "Internal Server Error").await?;
        return Ok(false);
    }
    let (start, length) =
        write_media_headers(stream, meta, effective_range, origin, wants_keep_alive).await?;
    if length == 0 {
        stream.flush().await?;
        return Ok(wants_keep_alive);
    }

    match opened {
        MediaOpen::LocalFile { path, .. } => {
            let mut file = tokio::fs::File::open(&path).await?;
            if start > 0 {
                file.seek(std::io::SeekFrom::Start(start)).await?;
            }
            let mut remaining = length;
            let mut buf = vec![0u8; DISK_STREAM_CHUNK_BYTES];
            while remaining > 0 {
                let want = usize::try_from(remaining.min(buf.len() as u64)).unwrap_or(buf.len());
                let n = tokio::select! {
                    biased;
                    () = await_media_revocation(api, principal_revocations, legacy_rotation, revoked_principal, cloud_session, conn_closed) => {
                        return Ok(false);
                    }
                    res = file.read(&mut buf[..want]) => res?,
                };
                if n == 0 {
                    // File truncated mid-stream: close connection so client detects short body.
                    return Ok(false);
                }
                remaining -= n as u64;
                tokio::select! {
                    biased;
                    () = await_media_revocation(api, principal_revocations, legacy_rotation, revoked_principal, cloud_session, conn_closed) => {
                        return Ok(false);
                    }
                    res = stream.write_all(&buf[..n]) => res?,
                }
            }
            stream.flush().await?;
            Ok(wants_keep_alive)
        }
        MediaOpen::Stream {
            stream: Some(mut rx),
            ..
        } => {
            let mut remaining = length;
            while remaining > 0 {
                let next = tokio::select! {
                    biased;
                    () = await_media_revocation(api, principal_revocations, legacy_rotation, revoked_principal, cloud_session, conn_closed) => {
                        return Ok(false);
                    }
                    item = rx.recv() => item,
                };
                let Some(Ok(chunk)) = next else {
                    return Ok(false);
                };
                let take =
                    usize::try_from(remaining.min(chunk.len() as u64)).unwrap_or(chunk.len());
                remaining -= take as u64;
                tokio::select! {
                    biased;
                    () = await_media_revocation(api, principal_revocations, legacy_rotation, revoked_principal, cloud_session, conn_closed) => {
                        return Ok(false);
                    }
                    res = stream.write_all(&chunk[..take]) => res?,
                }
            }
            stream.flush().await?;
            Ok(wants_keep_alive)
        }
        MediaOpen::Stream { stream: None, .. } => Ok(false),
    }
}

fn format_common_headers(meta: &MediaStreamMeta, origin: Option<&str>, keep_alive: bool) -> String {
    let cache = if meta.immutable {
        "private, max-age=31536000, immutable"
    } else {
        "private, no-cache"
    };
    let conn = if keep_alive { "keep-alive" } else { "close" };
    let mut out = format!(
        "Accept-Ranges: bytes\r\nETag: {}\r\nX-Content-Type-Options: nosniff\r\nContent-Security-Policy: default-src 'none'; sandbox\r\nReferrer-Policy: no-referrer\r\nCache-Control: {cache}\r\nConnection: {conn}\r\n",
        meta.etag
    );
    if let Some(origin) = origin.filter(|o| !o.is_empty()) {
        let _ = write!(
            out,
            "Cross-Origin-Resource-Policy: cross-origin\r\nAccess-Control-Allow-Origin: {origin}\r\nVary: Origin\r\n"
        );
    } else {
        out.push_str("Cross-Origin-Resource-Policy: same-origin\r\n");
    }
    out
}

async fn write_media_error<W: AsyncWrite + Unpin>(
    stream: &mut W,
    err: &intent_core::Error,
) -> std::io::Result<()> {
    let msg = err.to_string();
    match err {
        intent_core::Error::Forbidden(_) => reject(stream, 403, "Forbidden").await,
        intent_core::Error::InvalidParams(_)
            if msg.contains(intent_core::media::UNSUPPORTED_MEDIA_TYPE_CODE) =>
        {
            reject(stream, 415, "Unsupported Media Type").await
        }
        intent_core::Error::InvalidParams(_) if msg.contains("streaming limit") => {
            reject(stream, 413, "Payload Too Large").await
        }
        _ => reject(stream, 404, "Not Found").await,
    }
}

async fn await_media_revocation(
    api: &dyn WorkspaceApi,
    principal_revocations: &mut Option<broadcast::Receiver<intent_core::PrincipalRevocation>>,
    legacy_rotation: &mut Option<LegacyRotation>,
    revoked_principal: Option<&PrincipalId>,
    cloud_session: Option<&CloudSession>,
    conn_closed: &mut tokio::sync::watch::Receiver<bool>,
) {
    tokio::select! {
        () = wait_watch_true(conn_closed) => {}
        () = crate::auth::await_rotation(legacy_rotation) => {}
        () = async {
            let Some(session) = cloud_session else {
                return std::future::pending::<()>().await;
            };
            let mut ticker = tokio::time::interval(Duration::from_secs(2));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                if api.is_cloud_session_revoked(session) {
                    return;
                }
            }
        } => {}
        () = async {
            let (Some(rx), Some(target)) = (principal_revocations.as_mut(), revoked_principal) else {
                return std::future::pending::<()>().await;
            };
            loop {
                match rx.recv().await {
                    Ok(ev) if ev.principal_id == *target => return,
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => return,
                    Err(broadcast::error::RecvError::Closed) => {
                        return std::future::pending::<()>().await;
                    }
                }
            }
        } => {}
    }
}

async fn await_executor_revocation(
    revocations: &mut Option<broadcast::Receiver<intent_core::ExecutorCredentialId>>,
    credential_id: &intent_core::ExecutorCredentialId,
) {
    let Some(rx) = revocations.as_mut() else {
        return std::future::pending::<()>().await;
    };
    loop {
        match rx.recv().await {
            Ok(id) if id == *credential_id => return,
            Ok(_) => {}
            Err(broadcast::error::RecvError::Lagged(_)) => return,
            Err(broadcast::error::RecvError::Closed) => return std::future::pending::<()>().await,
        }
    }
}

/// Percent-decode a UTF-8 header value (`X-Intent-Path` / `X-Intent-Git-Root`).
#[must_use]
pub fn percent_decode_header(input: &str) -> Option<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hi = (bytes[i + 1] as char).to_digit(16)?;
            let lo = (bytes[i + 2] as char).to_digit(16)?;
            out.push(u8::try_from((hi << 4) | lo).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Determine the [`HostRole`] helper re-exported for tests/callers.
#[must_use]
pub const fn is_guest_role(role: HostRole) -> bool {
    matches!(role, HostRole::Guest)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_and_verify_media_ticket_roundtrip_and_rejections() {
        let key = [0x42u8; 32];
        let payload = MediaTicketPayload {
            v: 1,
            kid: "k1".into(),
            jti: "jti-1".into(),
            tid: "tenant-a".into(),
            sub: "user-1".into(),
            cred: MediaTicketCred::Uds,
            wid: "ws-1".into(),
            source: MediaSource::File {
                path: "clips/demo.mp4".into(),
                git_root_id: None,
            },
            exp: 2_000,
        };
        let token = sign_media_ticket(&key, &payload).expect("sign");
        let verified = verify_media_ticket(&token, 1_500, Some("tenant-a"), |t, k| {
            (t == "tenant-a" && k == "k1").then_some(key)
        })
        .expect("verify");
        assert_eq!(verified, payload);

        assert_eq!(
            verify_media_ticket(&token, 2_000, Some("tenant-a"), |_, _| Some(key)),
            Err(TicketVerifyError::Expired)
        );
        assert_eq!(
            verify_media_ticket(&token, 1_500, Some("tenant-b"), |_, _| Some(key)),
            Err(TicketVerifyError::WrongTenant)
        );
        let mut tampered = token.clone();
        tampered.pop();
        tampered.push(if token.ends_with('A') { 'B' } else { 'A' });
        assert_eq!(
            verify_media_ticket(&tampered, 1_500, Some("tenant-a"), |_, _| Some(key)),
            Err(TicketVerifyError::BadSignature)
        );
    }

    #[test]
    fn parse_byte_range_handles_closed_open_suffix_and_invalid() {
        assert_eq!(
            parse_byte_range("bytes=0-99", 1000),
            ParsedRange::Satisfied(MediaStreamRange {
                start: 0,
                end_inclusive: 99
            })
        );
        assert_eq!(
            parse_byte_range("bytes=500-", 1000),
            ParsedRange::Satisfied(MediaStreamRange {
                start: 500,
                end_inclusive: 999
            })
        );
        assert_eq!(
            parse_byte_range("bytes=-100", 1000),
            ParsedRange::Satisfied(MediaStreamRange {
                start: 900,
                end_inclusive: 999
            })
        );
        assert_eq!(
            parse_byte_range("bytes=1000-", 1000),
            ParsedRange::Unsatisfiable
        );
        assert_eq!(
            parse_byte_range("bytes=0-10, 20-30", 1000),
            ParsedRange::FallbackFull
        );
        assert_eq!(parse_byte_range("bytes=0-0", 0), ParsedRange::Unsatisfiable);
    }

    #[test]
    fn redact_media_path_hides_ticket_token() {
        assert_eq!(redact_media_path("/media/secret.mac"), "/media/<redacted>");
        assert_eq!(redact_media_path("/ws"), "/ws");
    }
}
