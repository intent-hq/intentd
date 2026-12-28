//! Shared HTTP upgrade head reader, parser, reject writers, and tenant/client-IP
//! extraction helpers used by `WsApiServer`, `intentd-server`, and `intentd-router`.

use std::net::{IpAddr, SocketAddr};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Cap on the incoming HTTP upgrade request head before `\r\n\r\n`.
pub const MAX_HEAD_BYTES: usize = 16 * 1024;

/// Internal router → server header naming the selected tenant.
pub const HEADER_INTENT_TENANT: &str = "x-intent-tenant";

/// Internal router → server header carrying the original client IP.
pub const HEADER_FORWARDED_FOR: &str = "x-forwarded-for";

/// Internal router → server header carrying [`crate::ROUTER_PROTOCOL_VERSION`].
pub const HEADER_ROUTER_PROTOCOL: &str = "x-intent-router-protocol";

/// Internal server-peer → server-peer header carrying [`crate::PEER_PROTOCOL_VERSION`].
pub const HEADER_PEER_PROTOCOL: &str = "x-intent-peer-protocol";

/// Internal server-peer → server-peer header carrying the caller's `instance_id`.
pub const HEADER_PEER_INSTANCE: &str = "x-intent-peer-instance";

/// Parsed HTTP upgrade request head.
#[derive(Debug, Clone)]
pub struct ParsedUpgradeHead {
    pub method: String,
    pub target: String,
    pub path: String,
    pub host: Option<String>,
    pub origin: Option<String>,
    pub has_origin: bool,
    pub authorization: Option<String>,
    pub ws_key: Option<String>,
    pub ws_extensions: Vec<String>,
    /// Every `Sec-WebSocket-Protocol` entry, trimmed, in order.
    pub ws_protocols: Vec<String>,
    pub binding_headers: Vec<(String, String)>,
    pub intent_tenant: Option<String>,
    pub forwarded_for: Option<String>,
    pub router_protocol: Option<String>,
    pub peer_protocol: Option<String>,
    pub peer_instance: Option<String>,
    pub range: Option<String>,
    pub if_range: Option<String>,
    pub if_none_match: Option<String>,
    pub connection: Option<String>,
}

/// Read an HTTP request head up to and including the terminating `\r\n\r\n`,
/// without consuming any following bytes (the client waits for `101`).
///
/// # Errors
///
/// Returns an I/O error on EOF before `\r\n\r\n` or when the head exceeds
/// [`MAX_HEAD_BYTES`].
pub async fn read_request_head<S>(stream: &mut S) -> std::io::Result<Vec<u8>>
where
    S: AsyncRead + Unpin,
{
    let mut buf = Vec::with_capacity(1024);
    let mut byte = [0u8; 1];
    loop {
        let n = stream.read(&mut byte).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "connection closed before request head",
            ));
        }
        buf.push(byte[0]);
        if buf.ends_with(b"\r\n\r\n") {
            break;
        }
        if buf.len() > MAX_HEAD_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "HTTP request head too large",
            ));
        }
    }
    Ok(buf)
}

/// Parse an HTTP/1.1 upgrade request head into [`ParsedUpgradeHead`].
/// Returns `None` if the head is incomplete or syntactically invalid.
#[must_use]
pub fn parse_upgrade_head(head: &[u8]) -> Option<ParsedUpgradeHead> {
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut req = httparse::Request::new(&mut headers);
    match req.parse(head) {
        Ok(httparse::Status::Complete(_)) => {}
        _ => return None,
    }
    let method = req.method.unwrap_or("").to_owned();
    let target = req.path.unwrap_or("").to_owned();
    let path = target.split('?').next().unwrap_or(&target).to_owned();
    let mut host = None;
    let mut origin = None;
    let mut has_origin = false;
    let mut authorization = None;
    let mut ws_key = None;
    let mut ws_extensions = Vec::new();
    let mut ws_protocols = Vec::new();
    let mut binding_headers = Vec::new();
    let mut intent_tenant = None;
    let mut forwarded_for = None;
    let mut router_protocol = None;
    let mut peer_protocol = None;
    let mut peer_instance = None;
    let mut range = None;
    let mut if_range = None;
    let mut if_none_match = None;
    let mut connection = None;

    for h in req.headers.iter() {
        if h.name
            .get(..9)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("x-intent-"))
        {
            if let Some(v) = header_str(h.value) {
                binding_headers.push((h.name.to_owned(), v));
            }
        }
        if h.name.eq_ignore_ascii_case("host") {
            host = header_str(h.value);
        } else if h.name.eq_ignore_ascii_case("origin") {
            has_origin = true;
            origin = header_str(h.value);
        } else if h.name.eq_ignore_ascii_case("authorization") {
            authorization = header_str(h.value);
        } else if h.name.eq_ignore_ascii_case("sec-websocket-key") {
            ws_key = header_str(h.value);
        } else if h.name.eq_ignore_ascii_case("sec-websocket-extensions") {
            if let Some(v) = header_str(h.value) {
                ws_extensions.push(v);
            }
        } else if h.name.eq_ignore_ascii_case("sec-websocket-protocol") {
            if let Some(v) = header_str(h.value) {
                ws_protocols.extend(
                    v.split(',')
                        .map(str::trim)
                        .filter(|p| !p.is_empty())
                        .map(str::to_owned),
                );
            }
        } else if h.name.eq_ignore_ascii_case(HEADER_INTENT_TENANT) {
            intent_tenant = header_str(h.value);
        } else if h.name.eq_ignore_ascii_case(HEADER_FORWARDED_FOR) {
            forwarded_for = header_str(h.value);
        } else if h.name.eq_ignore_ascii_case(HEADER_ROUTER_PROTOCOL) {
            router_protocol = header_str(h.value);
        } else if h.name.eq_ignore_ascii_case(HEADER_PEER_PROTOCOL) {
            peer_protocol = header_str(h.value);
        } else if h.name.eq_ignore_ascii_case(HEADER_PEER_INSTANCE) {
            peer_instance = header_str(h.value);
        } else if h.name.eq_ignore_ascii_case("range") {
            range = header_str(h.value);
        } else if h.name.eq_ignore_ascii_case("if-range") {
            if_range = header_str(h.value);
        } else if h.name.eq_ignore_ascii_case("if-none-match") {
            if_none_match = header_str(h.value);
        } else if h.name.eq_ignore_ascii_case("connection") {
            connection = header_str(h.value);
        }
    }

    Some(ParsedUpgradeHead {
        method,
        target,
        path,
        host,
        origin,
        has_origin,
        authorization,
        ws_key,
        ws_extensions,
        ws_protocols,
        binding_headers,
        intent_tenant,
        forwarded_for,
        router_protocol,
        peer_protocol,
        peer_instance,
        range,
        if_range,
        if_none_match,
        connection,
    })
}

/// Write a bodyless HTTP error status line and destroy the socket.
///
/// # Errors
///
/// Propagates underlying write/flush errors.
pub async fn reject<W>(stream: &mut W, code: u16, reason: &str) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    reject_with_headers(stream, code, reason, "").await
}

/// Write a bodyless HTTP error status line with a `Retry-After` header and
/// destroy the socket.
///
/// # Errors
///
/// Propagates underlying write/flush errors.
pub async fn reject_retry_after<W>(
    stream: &mut W,
    code: u16,
    reason: &str,
    retry_after_secs: u64,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let retry_after = format!("Retry-After: {retry_after_secs}\r\n");
    reject_with_headers(stream, code, reason, &retry_after).await
}

/// Write a bodyless HTTP error status line (plus `extra_headers`, each
/// CRLF-terminated) and destroy the socket.
///
/// # Errors
///
/// Propagates underlying write/flush errors.
pub async fn reject_with_headers<W>(
    stream: &mut W,
    code: u16,
    reason: &str,
    extra_headers: &str,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let response = format!(
        "HTTP/1.1 {code} {reason}\r\nConnection: close\r\nContent-Length: 0\r\n{extra_headers}\r\n"
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;
    let _ = stream.shutdown().await;
    Ok(())
}

/// Write a minimal `HTTP/1.1 <code> <reason>` rejection with a plain-text body
/// and close the stream.
///
/// # Errors
/// Returns an I/O error if writing or flushing the rejection response fails.
pub async fn reject_with_body<W>(
    stream: &mut W,
    code: u16,
    reason: &str,
    body: &str,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let response = format!(
        "HTTP/1.1 {code} {reason}\r\nConnection: close\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;
    let _ = stream.shutdown().await;
    Ok(())
}

/// Trim a header value to a non-empty UTF-8 string, or `None`.
#[must_use]
pub fn header_str(value: &[u8]) -> Option<String> {
    std::str::from_utf8(value)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Strip an optional `:port` from an HTTP `Host` header value (handling
/// bracketed IPv6 literals like `[::1]:5191`) and trim whitespace.
#[must_use]
pub fn strip_host_port(host: &str) -> &str {
    let host = host.trim();
    if let Some(rest) = host.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            return &rest[..end];
        }
        return host;
    }
    // Bare IPv6 address (multiple colons, no brackets): leave intact.
    if host.bytes().filter(|&b| b == b':').count() > 1 {
        return host;
    }
    host.split_once(':').map_or(host, |(h, _)| h)
}

/// Whether `label` is a valid DNS tenant label (1–63 ASCII alphanumeric or `-`,
/// not starting or ending with `-`).
#[must_use]
pub fn is_valid_tenant_label(label: &str) -> bool {
    (1..=63).contains(&label.len())
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// Result of extracting a tenant from a single hostname (SNI or HTTP `Host`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostTenant {
    /// A specific tenant label extracted from `<tenant>.<domain>`.
    Tenant(String),
    /// A bare IP literal, `localhost`, or the bare configured domain (eligible
    /// for single-tenant default fallback when configured).
    Bare,
    /// A syntactically invalid hostname or a hostname outside the configured domain.
    Invalid,
}

/// Extract a tenant from a hostname (TLS SNI or HTTP `Host` with optional `:port`).
#[must_use]
pub fn extract_tenant_from_host(raw_host: &str, public_domain: Option<&str>) -> HostTenant {
    extract_tenant_from_host_with_bare(raw_host, public_domain, &[])
}

/// Like [`extract_tenant_from_host`], also treating any configured standalone
/// `bare_hosts` (e.g. `INTENTD_SERVER_PUBLIC_HOSTS`) as [`HostTenant::Bare`]
/// so standalone single-tenant setups continue routing advertised public hosts
/// to the default tenant.
#[must_use]
pub fn extract_tenant_from_host_with_bare(
    raw_host: &str,
    public_domain: Option<&str>,
    bare_hosts: &[String],
) -> HostTenant {
    let bare = strip_host_port(raw_host)
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if bare.is_empty() {
        return HostTenant::Invalid;
    }
    if bare == "localhost" || bare.parse::<IpAddr>().is_ok() {
        return HostTenant::Bare;
    }
    if bare_hosts.iter().any(|h| {
        let normalized = strip_host_port(h)
            .trim_end_matches('.')
            .to_ascii_lowercase();
        !normalized.is_empty() && normalized == bare
    }) {
        return HostTenant::Bare;
    }
    if let Some(domain) = public_domain {
        let domain = domain.trim().trim_matches('.').to_ascii_lowercase();
        if domain.is_empty() {
            return HostTenant::Invalid;
        }
        if bare == domain {
            return HostTenant::Bare;
        }
        let suffix = format!(".{domain}");
        if let Some(prefix) = bare.strip_suffix(&suffix) {
            if !prefix.contains('.') && is_valid_tenant_label(prefix) {
                return HostTenant::Tenant(prefix.to_owned());
            }
        }
        return HostTenant::Invalid;
    }
    // Without a configured public domain, a single-label hostname (e.g. a LAN
    // machine name) or a two-label mDNS `<host>.local` name is treated as bare;
    // any other multi-label hostname uses its leftmost label as the tenant name.
    if bare
        .strip_suffix(".local")
        .is_some_and(|prefix| !prefix.is_empty() && !prefix.contains('.'))
    {
        return HostTenant::Bare;
    }
    match bare.split_once('.') {
        None => HostTenant::Bare,
        Some((left, _)) => {
            if is_valid_tenant_label(left) {
                HostTenant::Tenant(left.to_owned())
            } else {
                HostTenant::Invalid
            }
        }
    }
}

/// Why public tenant selection rejected a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TenantSelectionError {
    /// TLS SNI and HTTP `Host` were both present and disagreed (`421 Misdirected Request`).
    SniHostMismatch,
    /// Hostname was missing, invalid, outside the configured domain, or bare
    /// with no default tenant configured (`404 Not Found`).
    UnknownTenant,
}

impl TenantSelectionError {
    /// HTTP status code and reason phrase for this refusal.
    #[must_use]
    pub const fn http_status(self) -> (u16, &'static str) {
        match self {
            Self::SniHostMismatch => (421, "Misdirected Request"),
            Self::UnknownTenant => (404, "Not Found"),
        }
    }
}

/// Select the requested tenant on a public connection from TLS SNI and HTTP
/// `Host`, enforcing SNI/Host agreement (`421 Misdirected Request`) and
/// optional single-tenant fallback (`default_tenant`).
///
/// # Errors
///
/// Returns [`TenantSelectionError::SniHostMismatch`] when both SNI and `Host`
/// are present and disagree, or [`TenantSelectionError::UnknownTenant`] when no
/// valid tenant can be determined.
pub fn select_public_tenant(
    sni: Option<&str>,
    host: Option<&str>,
    public_domain: Option<&str>,
    default_tenant: Option<&str>,
) -> std::result::Result<String, TenantSelectionError> {
    select_public_tenant_with_bare(sni, host, public_domain, &[], default_tenant)
}

/// Like [`select_public_tenant`], also accepting configured standalone
/// `bare_hosts` (`INTENTD_SERVER_PUBLIC_HOSTS`) that route to `default_tenant`.
///
/// # Errors
///
/// As [`select_public_tenant`].
pub fn select_public_tenant_with_bare(
    sni: Option<&str>,
    host: Option<&str>,
    public_domain: Option<&str>,
    bare_hosts: &[String],
    default_tenant: Option<&str>,
) -> std::result::Result<String, TenantSelectionError> {
    let sni_clean = sni
        .map(|s| s.trim().trim_end_matches('.').to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let host_clean = host
        .map(|h| {
            strip_host_port(h)
                .trim_end_matches('.')
                .to_ascii_lowercase()
        })
        .filter(|h| !h.is_empty());

    // If both SNI and HTTP Host are present, they must agree on the selected
    // tenant (two bare local addresses such as SNI "localhost" + Host "127.0.0.1"
    // agree on Bare for single-tenant local dev).
    match (sni_clean.as_deref(), host_clean.as_deref()) {
        (Some(s), Some(h)) => {
            let s_tenant = extract_tenant_from_host_with_bare(s, public_domain, bare_hosts);
            let h_tenant = extract_tenant_from_host_with_bare(h, public_domain, bare_hosts);
            if s_tenant != h_tenant {
                return Err(TenantSelectionError::SniHostMismatch);
            }
            match s_tenant {
                HostTenant::Tenant(tenant) => Ok(tenant),
                HostTenant::Bare => default_tenant
                    .map(str::to_owned)
                    .ok_or(TenantSelectionError::UnknownTenant),
                HostTenant::Invalid => Err(TenantSelectionError::UnknownTenant),
            }
        }
        (Some(chosen), None) | (None, Some(chosen)) => {
            match extract_tenant_from_host_with_bare(chosen, public_domain, bare_hosts) {
                HostTenant::Tenant(tenant) => Ok(tenant),
                HostTenant::Bare => default_tenant
                    .map(str::to_owned)
                    .ok_or(TenantSelectionError::UnknownTenant),
                HostTenant::Invalid => Err(TenantSelectionError::UnknownTenant),
            }
        }
        (None, None) => default_tenant
            .map(str::to_owned)
            .ok_or(TenantSelectionError::UnknownTenant),
    }
}

/// Parse the leftmost client IP address from an `X-Forwarded-For` header value.
#[must_use]
pub fn parse_forwarded_for(header: &str) -> Option<IpAddr> {
    let first = header.split(',').next()?.trim();
    if first.is_empty() {
        return None;
    }
    if let Ok(ip) = first.parse::<IpAddr>() {
        return Some(ip);
    }
    if let Ok(sock) = first.parse::<SocketAddr>() {
        return Some(sock.ip());
    }
    let unbracketed = first.strip_prefix('[')?.strip_suffix(']')?;
    unbracketed.parse::<IpAddr>().ok()
}

/// Resolve the effective client IP for a connection.
///
/// Only a connection on the authenticated router mTLS hop (`trusted_router == true`)
/// may override `peer_ip` with `X-Forwarded-For`. Public connections ALWAYS use
/// `peer_ip` and ignore any client-supplied `X-Forwarded-For` header.
#[must_use]
pub fn effective_client_ip(
    peer_ip: IpAddr,
    forwarded_for: Option<&str>,
    trusted_router: bool,
) -> IpAddr {
    if !trusted_router {
        return peer_ip;
    }
    forwarded_for
        .and_then(parse_forwarded_for)
        .unwrap_or(peer_ip)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_host_port_handles_ipv4_ipv6_and_hostnames() {
        assert_eq!(
            strip_host_port("alpha.intent.example:5191"),
            "alpha.intent.example"
        );
        assert_eq!(
            strip_host_port("alpha.intent.example"),
            "alpha.intent.example"
        );
        assert_eq!(strip_host_port("127.0.0.1:5191"), "127.0.0.1");
        assert_eq!(strip_host_port("[::1]:5191"), "::1");
        assert_eq!(strip_host_port("::1"), "::1");
    }

    #[test]
    fn extract_tenant_with_domain_matches_only_direct_subdomain() {
        let domain = Some("intent.example.com");
        assert_eq!(
            extract_tenant_from_host("alpha.intent.example.com:443", domain),
            HostTenant::Tenant("alpha".into())
        );
        assert_eq!(
            extract_tenant_from_host("ALPHA-1.INTENT.EXAMPLE.COM.", domain),
            HostTenant::Tenant("alpha-1".into())
        );
        assert_eq!(
            extract_tenant_from_host("intent.example.com", domain),
            HostTenant::Bare
        );
        assert_eq!(
            extract_tenant_from_host("127.0.0.1:5191", domain),
            HostTenant::Bare
        );
        assert_eq!(
            extract_tenant_from_host("localhost:5191", domain),
            HostTenant::Bare
        );
        assert_eq!(
            extract_tenant_from_host("a.b.intent.example.com", domain),
            HostTenant::Invalid
        );
        assert_eq!(
            extract_tenant_from_host("alpha.other.example.com", domain),
            HostTenant::Invalid
        );
        assert_eq!(
            extract_tenant_from_host("-bad.intent.example.com", domain),
            HostTenant::Invalid
        );
    }

    #[test]
    fn select_public_tenant_enforces_sni_host_agreement() {
        let domain = Some("intent.example.com");
        assert_eq!(
            select_public_tenant(
                Some("alpha.intent.example.com"),
                Some("alpha.intent.example.com:5191"),
                domain,
                None
            ),
            Ok("alpha".into())
        );
        assert_eq!(
            select_public_tenant(
                Some("alpha.intent.example.com"),
                Some("beta.intent.example.com:5191"),
                domain,
                None
            ),
            Err(TenantSelectionError::SniHostMismatch)
        );
        assert_eq!(
            select_public_tenant(
                Some("alpha.intent.example.com"),
                Some("127.0.0.1:5191"),
                domain,
                Some("default")
            ),
            Err(TenantSelectionError::SniHostMismatch)
        );
        assert_eq!(
            select_public_tenant(None, Some("127.0.0.1:5191"), domain, Some("default")),
            Ok("default".into())
        );
        assert_eq!(
            select_public_tenant(
                Some("localhost"),
                Some("127.0.0.1:5191"),
                None,
                Some("default")
            ),
            Ok("default".into())
        );
        assert_eq!(
            select_public_tenant(None, Some("127.0.0.1:5191"), domain, None),
            Err(TenantSelectionError::UnknownTenant)
        );
    }

    #[test]
    fn standalone_public_hosts_and_dot_local_route_to_default_tenant() {
        let public_hosts = vec!["server.example.com".to_owned()];
        assert_eq!(
            select_public_tenant_with_bare(
                Some("server.example.com"),
                Some("server.example.com:5191"),
                None,
                &public_hosts,
                Some("default"),
            ),
            Ok("default".into())
        );
        assert_eq!(
            select_public_tenant_with_bare(
                Some("mybox.local"),
                Some("mybox.local:5191"),
                None,
                &[],
                Some("default"),
            ),
            Ok("default".into())
        );
    }

    #[test]
    fn effective_client_ip_ignores_forwarded_for_on_public_hop() {
        let peer: IpAddr = "127.0.0.1".parse().unwrap();
        let forwarded = Some("203.0.113.42, 10.0.0.1");
        assert_eq!(effective_client_ip(peer, forwarded, false), peer);
        assert_eq!(
            effective_client_ip(peer, forwarded, true),
            "203.0.113.42".parse::<IpAddr>().unwrap()
        );
        assert_eq!(
            effective_client_ip(peer, Some("[2001:db8::9]:54321"), true),
            "2001:db8::9".parse::<IpAddr>().unwrap()
        );
        assert_eq!(effective_client_ip(peer, Some("not-an-ip"), true), peer);
    }
}
