//! `app.network.fetch` (PROTOCOL §5.60 M3): an HTTP request made by intentd
//! for an app, inside the granted origins and methods.
//!
//! The daemon resolves each host itself, refuses a private, loopback,
//! link-local or other blocked address (IPv4-mapped and IPv4-compatible
//! IPv6 forms included) unless `allowPrivateNet` is granted, and then
//! connects only to the checked addresses (the client is pinned to them),
//! so DNS rebinding cannot reach a blocked one. No proxy, no cookie jar, no
//! cache, TLS always verified. Redirects are followed by hand, at most 5,
//! and each hop is checked like the first request.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use base64::Engine as _;
use intent_core::apps::{app_invalid_params, AppError};
use intent_core::egress::EgressPolicy;
use intent_core::Error;
use serde_json::{json, Map, Value};

use super::scopes::{effective_binding, origin_matches, Scopes};

pub(crate) use intent_core::egress::is_blocked_ip;

pub(crate) const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
const MAX_URL_CHARS: usize = 8192;
const MAX_HEADERS: usize = 64;
const MAX_HEADER_BYTES: usize = 32 * 1024;
const MAX_SECRET_HEADERS: usize = 16;
const MAX_REDIRECTS: usize = 5;
pub(crate) const DEFAULT_TIMEOUT_MS: u64 = 30_000;
const FORBIDDEN_HEADERS: &[&str] = &[
    "host",
    "content-length",
    "connection",
    "keep-alive",
    "transfer-encoding",
    "te",
    "upgrade",
    "trailer",
];

pub(crate) fn scope_denied(detail: impl Into<String>) -> Error {
    let detail = detail.into();
    AppError::params(
        "scope-denied",
        format!("outside the granted scope: {detail}"),
        json!({ "detail": detail }),
    )
    .into_error()
}

pub(crate) fn secret_not_bound(name: &str) -> Error {
    AppError::params(
        "secret-not-bound",
        format!("secret {name} is not granted or not bound here"),
        json!({ "name": name }),
    )
    .into_error()
}

pub(crate) fn secret_missing(name: &str) -> Error {
    AppError::params(
        "secret-missing",
        format!("secret {name} has no provided value"),
        json!({ "name": name }),
    )
    .into_error()
}

fn network_error(detail: impl Into<String>) -> Error {
    let detail = detail.into();
    AppError::service(
        "network-error",
        format!("network error: {detail}"),
        json!({ "detail": detail }),
    )
    .into_error()
}

fn private_blocked(addr: IpAddr) -> Error {
    AppError::params(
        "private-network-blocked",
        format!("the address {addr} is on a blocked network"),
        json!({ "address": addr.to_string() }),
    )
    .into_error()
}

fn egress_blocked(reason: intent_core::egress::EgressBlockReason) -> Error {
    tracing::warn!(
        ip = %reason.ip(),
        category = reason.category(),
        "app.network.fetch blocked by egress policy"
    );
    AppError::params(
        "private-network-blocked",
        reason.to_string(),
        json!({ "reason": reason.category() }),
    )
    .into_error()
}

fn is_token(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|b| {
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

fn forbidden_header(lower: &str) -> bool {
    FORBIDDEN_HEADERS.contains(&lower) || lower.starts_with("proxy-")
}

fn clean_value(v: &str) -> bool {
    !v.contains(['\r', '\n', '\0'])
}

/// A validated fetch request.
pub(crate) struct FetchRequest {
    pub(crate) url: reqwest::Url,
    pub(crate) method: String,
    headers: Vec<(String, String)>,
    secret_headers: Vec<(String, String)>,
    body: Option<Vec<u8>>,
    pub(crate) timeout_ms: u64,
    max_response_bytes: usize,
}

pub(crate) fn parse_url(raw: &str) -> Result<reqwest::Url, Error> {
    if raw.chars().count() > MAX_URL_CHARS {
        return Err(app_invalid_params("url must be at most 8192 chars"));
    }
    let url =
        reqwest::Url::parse(raw).map_err(|_| app_invalid_params("url must be an absolute URL"))?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none_or(str::is_empty) {
        return Err(app_invalid_params(
            "url must be an absolute http or https URL",
        ));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(app_invalid_params("url must not have userinfo"));
    }
    Ok(url)
}

/// The URL without query and fragment, for the audit summary.
pub(crate) fn audit_url(raw: &str) -> String {
    match reqwest::Url::parse(raw) {
        Ok(mut u) => {
            u.set_query(None);
            u.set_fragment(None);
            let _ = u.set_password(None);
            let _ = u.set_username("");
            u.to_string()
        }
        Err(_) => raw.split(['?', '#']).next().unwrap_or("").to_owned(),
    }
}

pub(crate) fn parse_request(params: &Map<String, Value>) -> Result<FetchRequest, Error> {
    let raw = match params.get("url") {
        Some(Value::String(s)) => s,
        None | Some(Value::Null) => return Err(app_invalid_params("url is required")),
        Some(_) => return Err(app_invalid_params("url must be a string")),
    };
    let url = parse_url(raw)?;
    let method = match params.get("method") {
        None | Some(Value::Null) => "GET".to_owned(),
        Some(Value::String(m)) if is_token(m) => m.clone(),
        Some(_) => return Err(app_invalid_params("method must be an HTTP method")),
    };
    let mut headers: Vec<(String, String)> = Vec::new();
    let mut total = 0usize;
    match params.get("headers") {
        None | Some(Value::Null) => {}
        Some(Value::Object(h)) => {
            if h.len() > MAX_HEADERS {
                return Err(app_invalid_params("headers has more than 64 entries"));
            }
            for (k, v) in h {
                let Some(v) = v.as_str() else {
                    return Err(app_invalid_params("header values must be strings"));
                };
                let lower = k.to_ascii_lowercase();
                if !is_token(k) || !clean_value(v) {
                    return Err(app_invalid_params(format!("header {k:?} is malformed")));
                }
                if forbidden_header(&lower) {
                    return Err(app_invalid_params(format!("header {k:?} is not allowed")));
                }
                total += k.len() + v.len();
                headers.push((lower, v.to_owned()));
            }
            if total > MAX_HEADER_BYTES {
                return Err(app_invalid_params("headers are larger than 32 KiB"));
            }
        }
        Some(_) => return Err(app_invalid_params("headers must be an object")),
    }
    let mut secret_headers: Vec<(String, String)> = Vec::new();
    match params.get("secretHeaders") {
        None | Some(Value::Null) => {}
        Some(Value::Object(h)) => {
            if h.len() > MAX_SECRET_HEADERS {
                return Err(app_invalid_params("secretHeaders has more than 16 entries"));
            }
            for (k, v) in h {
                let Some(v) = v.as_str() else {
                    return Err(app_invalid_params("secretHeaders values must be strings"));
                };
                let lower = k.to_ascii_lowercase();
                if !is_token(k) || !clean_value(v) || forbidden_header(&lower) {
                    return Err(app_invalid_params(format!(
                        "secret header {k:?} is not allowed"
                    )));
                }
                if headers.iter().any(|(n, _)| *n == lower) {
                    return Err(app_invalid_params(format!(
                        "header {k:?} is in both headers and secretHeaders"
                    )));
                }
                secret_headers.push((lower, v.to_owned()));
            }
        }
        Some(_) => return Err(app_invalid_params("secretHeaders must be an object")),
    }
    let body = match (params.get("bodyText"), params.get("bodyBase64")) {
        (Some(t), Some(b)) if !t.is_null() && !b.is_null() => {
            return Err(app_invalid_params("give bodyText or bodyBase64, not both"))
        }
        (Some(Value::String(t)), _) => Some(t.as_bytes().to_vec()),
        (_, Some(Value::String(b))) => Some(
            base64::engine::general_purpose::STANDARD
                .decode(b)
                .map_err(|_| app_invalid_params("bodyBase64 is not base64"))?,
        ),
        (Some(Value::Null) | None, Some(Value::Null) | None) => None,
        _ => return Err(app_invalid_params("bodyText / bodyBase64 must be strings")),
    };
    if body.as_ref().is_some_and(|b| b.len() > MAX_BODY_BYTES) {
        return Err(app_invalid_params("the body is larger than 16 MiB"));
    }
    if body.is_some() && matches!(method.as_str(), "GET" | "HEAD") {
        return Err(app_invalid_params("a GET or HEAD request has no body"));
    }
    let timeout_ms = super::opt_u64(params, "timeoutMs")?.unwrap_or(DEFAULT_TIMEOUT_MS);
    if !(1000..=60_000).contains(&timeout_ms) {
        return Err(app_invalid_params("timeoutMs must be 1000–60000"));
    }
    let max_response_bytes =
        super::opt_u64(params, "maxResponseBytes")?.unwrap_or(MAX_BODY_BYTES as u64);
    if !(1..=MAX_BODY_BYTES as u64).contains(&max_response_bytes) {
        return Err(app_invalid_params("maxResponseBytes must be 1–16777216"));
    }
    Ok(FetchRequest {
        url,
        method,
        headers,
        secret_headers,
        body,
        timeout_ms,
        max_response_bytes: usize::try_from(max_response_bytes).unwrap_or(MAX_BODY_BYTES),
    })
}

/// The `{{NAME}}` names in a template.
fn template_names(template: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = template;
    while let Some(start) = rest.find("{{") {
        let after = &rest[start + 2..];
        let Some(end) = after.find("}}") else { break };
        out.push(after[..end].to_owned());
        rest = &after[end + 2..];
    }
    out
}

/// Fill the secret headers for `url`'s origin. `strict` (the first hop)
/// refuses an unbound or missing secret; a later hop drops the header.
fn secret_header_values(
    templates: &[(String, String)],
    grant: &Scopes,
    url: &reqwest::Url,
    secrets: &BTreeMap<String, zeroize::Zeroizing<String>>,
    strict: bool,
) -> Result<Vec<(String, String)>, Error> {
    let granted = grant
        .secrets
        .as_ref()
        .map(|s| s.names.clone())
        .unwrap_or_default();
    let mut out = Vec::new();
    'headers: for (name, template) in templates {
        let mut value = template.clone();
        for secret in template_names(template) {
            let bound = granted.contains(&secret)
                && effective_binding(grant, &secret)
                    .origins
                    .iter()
                    .any(|o| origin_matches(o, url));
            if !bound {
                if strict {
                    return Err(secret_not_bound(&secret));
                }
                continue 'headers;
            }
            let Some(v) = secrets.get(&secret) else {
                if strict {
                    return Err(secret_missing(&secret));
                }
                continue 'headers;
            };
            value = value.replace(&format!("{{{{{secret}}}}}"), v);
        }
        if !clean_value(&value) {
            return Err(app_invalid_params(format!(
                "secret header {name:?} has a CR, LF or NUL"
            )));
        }
        out.push((name.clone(), value));
    }
    Ok(out)
}

fn check_scope(grant: &Scopes, url: &reqwest::Url, method: &str) -> Result<(), Error> {
    let Some(net) = grant.network.as_ref() else {
        return Err(scope_denied("no network scope is granted"));
    };
    if !net.origins.iter().any(|o| origin_matches(o, url)) {
        return Err(scope_denied(format!(
            "origin {} is not granted",
            url.origin().ascii_serialization()
        )));
    }
    if !net.methods.iter().any(|m| m == method) {
        return Err(scope_denied(format!("method {method} is not granted")));
    }
    Ok(())
}

/// Check one resolved or literal `ip` for `host` under both the app's
/// `allow_private` grant and the daemon/server's [`EgressPolicy`].
fn check_egress_ip(
    host: Option<&str>,
    ip: IpAddr,
    port: u16,
    allow_private: bool,
    egress_policy: &EgressPolicy,
) -> Result<(), Error> {
    if egress_policy.is_restricted() {
        egress_policy
            .check_ip_port(host, ip, Some(port))
            .map_err(egress_blocked)?;
        if !allow_private && is_blocked_ip(ip) {
            tracing::warn!(
                ip = %ip,
                "app.network.fetch blocked: resolved address is on a private network without allowPrivateNet"
            );
            return Err(AppError::params(
                "private-network-blocked",
                "target resolved to a blocked network address",
                json!({ "reason": "private-network" }),
            )
            .into_error());
        }
        return Ok(());
    }
    if !allow_private && is_blocked_ip(ip) {
        return Err(private_blocked(ip));
    }
    Ok(())
}

/// Resolve the host of `url` and check every address. Returns the pinned
/// addresses for a domain host, or `None` for an IP literal.
async fn checked_addrs(
    url: &reqwest::Url,
    allow_private: bool,
    egress_policy: &EgressPolicy,
) -> Result<Option<Vec<SocketAddr>>, Error> {
    let port = url.port_or_known_default().unwrap_or(443);
    #[cfg(test)]
    if let Some(ip) = test_exempt(url, port) {
        let _ = ip;
        return Ok(None);
    }
    match url.host() {
        Some(url::Host::Ipv4(a)) => {
            let ip = IpAddr::V4(a);
            check_egress_ip(Some(&a.to_string()), ip, port, allow_private, egress_policy)?;
            Ok(None)
        }
        Some(url::Host::Ipv6(a)) => {
            let ip = IpAddr::V6(a);
            check_egress_ip(Some(&a.to_string()), ip, port, allow_private, egress_policy)?;
            Ok(None)
        }
        Some(url::Host::Domain(d)) => {
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((d, port))
                .await
                .map_err(|e| network_error(format!("DNS lookup failed: {e}")))?
                .collect();
            if addrs.is_empty() {
                return Err(network_error("DNS lookup returned no address"));
            }
            for addr in &addrs {
                check_egress_ip(Some(d), addr.ip(), port, allow_private, egress_policy)?;
            }
            Ok(Some(addrs))
        }
        None => Err(app_invalid_params("url has no host")),
    }
}

/// A sink that keeps at most `cap` bytes and records whether more came.
struct Capped {
    buf: Vec<u8>,
    cap: usize,
    truncated: bool,
}

impl std::io::Write for Capped {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let room = self.cap.saturating_sub(self.buf.len());
        if data.len() > room {
            self.truncated = true;
        }
        self.buf.extend_from_slice(&data[..data.len().min(room)]);
        Ok(data.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

enum Decoder {
    Identity(Capped),
    Gzip(flate2::write::MultiGzDecoder<Capped>),
    Deflate(flate2::write::ZlibDecoder<Capped>),
}

impl Decoder {
    fn new(encoding: Option<&str>, cap: usize) -> Result<Self, Error> {
        let sink = Capped {
            buf: Vec::new(),
            cap,
            truncated: false,
        };
        match encoding.map(|e| e.trim().to_ascii_lowercase()).as_deref() {
            None | Some("" | "identity") => Ok(Self::Identity(sink)),
            Some("gzip" | "x-gzip") => Ok(Self::Gzip(flate2::write::MultiGzDecoder::new(sink))),
            Some("deflate") => Ok(Self::Deflate(flate2::write::ZlibDecoder::new(sink))),
            Some(other) => Err(network_error(format!(
                "unsupported content encoding {other}"
            ))),
        }
    }
    fn sink(&self) -> &Capped {
        match self {
            Self::Identity(s) => s,
            Self::Gzip(d) => d.get_ref(),
            Self::Deflate(d) => d.get_ref(),
        }
    }
    fn write(&mut self, chunk: &[u8]) -> Result<(), Error> {
        let r = match self {
            Self::Identity(s) => s.write_all(chunk),
            Self::Gzip(d) => d.write_all(chunk),
            Self::Deflate(d) => d.write_all(chunk),
        };
        r.map_err(|e| network_error(format!("body decoding failed: {e}")))
    }
    fn finish(self) -> Result<Capped, Error> {
        let r = match self {
            Self::Identity(s) => Ok(s),
            Self::Gzip(d) => d.finish(),
            Self::Deflate(d) => d.finish(),
        };
        r.map_err(|e| network_error(format!("body decoding failed: {e}")))
    }
}

fn reqwest_error(e: &reqwest::Error) -> Error {
    let mut detail = e.to_string();
    let mut src = std::error::Error::source(e);
    while let Some(s) = src {
        detail = format!("{detail}: {s}");
        src = s.source();
    }
    network_error(detail)
}

/// Run a validated request under [`EgressPolicy::Unrestricted`] (desktop
/// behavior). Call [`run_with_egress`] from daemon/server paths so orchestrator
/// SSRF restrictions apply on every hop.
#[cfg(test)]
pub(crate) async fn run(
    app_id: &str,
    req: FetchRequest,
    grant: &Scopes,
    secrets: &BTreeMap<String, zeroize::Zeroizing<String>>,
) -> Result<Value, Error> {
    run_with_egress(app_id, req, grant, secrets, &EgressPolicy::Unrestricted).await
}

/// Run a validated request enforcing `egress_policy` on the initial request and
/// every redirect hop (with resolved `SocketAddr` pinning against DNS
/// rebinding). The caller applies `timeout_ms` around it.
pub(crate) async fn run_with_egress(
    app_id: &str,
    req: FetchRequest,
    grant: &Scopes,
    secrets: &BTreeMap<String, zeroize::Zeroizing<String>>,
    egress_policy: &EgressPolicy,
) -> Result<Value, Error> {
    let allow_private = grant.network.as_ref().is_some_and(|n| n.allow_private_net);
    let mut url = req.url.clone();
    let mut method = req.method.clone();
    let mut body = req.body;
    let mut headers = req.headers;
    if !headers.iter().any(|(n, _)| n == "user-agent") {
        headers.push(("user-agent".into(), format!("IntentApp/{app_id}")));
    }
    // The daemon decodes gzip and deflate only, so it names them itself.
    headers.retain(|(n, _)| n != "accept-encoding");
    headers.push(("accept-encoding".into(), "gzip, deflate".into()));
    let mut secret_values = secret_header_values(&req.secret_headers, grant, &url, secrets, true)?;
    let mut hops = 0usize;
    loop {
        check_scope(grant, &url, &method)?;
        let pinned = checked_addrs(&url, allow_private, egress_policy).await?;
        #[expect(
            clippy::disallowed_methods,
            reason = "enforces EgressPolicy per hop via checked_addrs, no_proxy, and resolve_to_addrs"
        )]
        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_millis(req.timeout_ms));
        if let (Some(addrs), Some(host)) = (&pinned, url.host_str()) {
            builder = builder.resolve_to_addrs(host, addrs);
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "enforces EgressPolicy per hop via checked_addrs, no_proxy, and resolve_to_addrs"
        )]
        let client = builder
            .build()
            .map_err(|e| network_error(format!("client setup failed: {e}")))?;
        let m = reqwest::Method::from_bytes(method.as_bytes())
            .map_err(|_| app_invalid_params("method is not an HTTP method"))?;
        let mut rb = client.request(m, url.clone());
        for (n, v) in headers.iter().chain(secret_values.iter()) {
            rb = rb.header(n.as_str(), v.as_str());
        }
        if let Some(b) = &body {
            rb = rb.body(b.clone());
        }
        let response = rb.send().await.map_err(|e| reqwest_error(&e))?;
        let status = response.status();
        let location = response
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        if status.is_redirection() && location.is_some() && status.as_u16() != 304 {
            hops += 1;
            if hops > MAX_REDIRECTS {
                return Err(network_error("too many redirects"));
            }
            let next = url
                .join(location.as_deref().unwrap_or(""))
                .map_err(|_| network_error("a redirect has an invalid Location"))?;
            if !matches!(next.scheme(), "http" | "https")
                || !next.username().is_empty()
                || next.password().is_some()
            {
                return Err(scope_denied("a redirect leaves http(s)"));
            }
            let code = status.as_u16();
            if code == 303 || ((code == 301 || code == 302) && method == "POST") {
                if method != "HEAD" {
                    method = "GET".into();
                }
                body = None;
                headers.retain(|(n, _)| n != "content-type");
            }
            if next.origin() != url.origin() {
                headers.retain(|(n, _)| n != "authorization" && n != "cookie");
                secret_values =
                    secret_header_values(&req.secret_headers, grant, &next, secrets, false)?;
            }
            url = next;
            continue;
        }
        let mut out_headers: BTreeMap<String, String> = BTreeMap::new();
        for (name, value) in response.headers() {
            let v = String::from_utf8_lossy(value.as_bytes()).into_owned();
            let key = name.as_str().to_ascii_lowercase();
            let sep = if key == "set-cookie" { "\n" } else { ", " };
            out_headers
                .entry(key)
                .and_modify(|e| {
                    e.push_str(sep);
                    e.push_str(&v);
                })
                .or_insert(v);
        }
        let encoding = response
            .headers()
            .get(reqwest::header::CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let mut decoder = Decoder::new(encoding.as_deref(), req.max_response_bytes)?;
        let mut response = response;
        while let Some(chunk) = response.chunk().await.map_err(|e| reqwest_error(&e))? {
            decoder.write(&chunk)?;
            if decoder.sink().truncated {
                break;
            }
        }
        let truncated_early = decoder.sink().truncated;
        let sink = if truncated_early {
            match decoder {
                Decoder::Identity(s) => s,
                Decoder::Gzip(d) => d.get_ref().clone_capped(),
                Decoder::Deflate(d) => d.get_ref().clone_capped(),
            }
        } else {
            decoder.finish()?
        };
        return Ok(json!({
            "status": status.as_u16(),
            "statusText": status.canonical_reason().unwrap_or(""),
            "headers": out_headers,
            "bodyBase64": base64::engine::general_purpose::STANDARD.encode(&sink.buf),
            "truncated": sink.truncated,
            "finalUrl": url.as_str(),
        }));
    }
}

// Test seam: the one local test server address a test may reach without
// `allowPrivateNet` (the first hop of the redirect test).
#[cfg(test)]
thread_local! {
    static EXEMPT: std::cell::RefCell<Option<SocketAddr>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn test_exempt(url: &reqwest::Url, port: u16) -> Option<IpAddr> {
    let host: IpAddr = url.host_str()?.trim_matches(['[', ']']).parse().ok()?;
    EXEMPT.with(|e| (*e.borrow() == Some(SocketAddr::new(host, port))).then_some(host))
}

impl Capped {
    fn clone_capped(&self) -> Self {
        Self {
            buf: self.buf.clone(),
            cap: self.cap,
            truncated: self.truncated,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_and_special_addresses_are_blocked() {
        for a in [
            "127.0.0.1",
            "10.1.2.3",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.1.1",
            "100.64.0.1",
            "169.254.169.254",
            "0.0.0.0",
            "224.0.0.1",
            "255.255.255.255",
            "::1",
            "::",
            "fc00::1",
            "fd12::1",
            "fe80::1",
            "ff02::1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "::ffff:10.0.0.1",
            "::127.0.0.1",
            "::10.0.0.1",
            "64:ff9b::7f00:1",
            "64:ff9b::a00:1",
            "64:ff9b:1::a9fe:a9fe",
            "64:ff9b:1::808:808",
            "2002:a00:1::",
            "2002:7f00:1::",
            "fec0::1",
        ] {
            assert!(is_blocked_ip(a.parse().unwrap()), "{a} must be blocked");
        }
        for a in [
            "8.8.8.8",
            "172.32.0.1",
            "100.128.0.1",
            "2606:4700::1111",
            "::ffff:8.8.8.8",
            "64:ff9b::808:808",
            "2002:808:808::",
        ] {
            assert!(!is_blocked_ip(a.parse().unwrap()), "{a} must be allowed");
        }
    }

    #[tokio::test]
    async fn ip_literal_hosts_are_checked_before_any_connect() {
        for u in [
            "http://127.0.0.1:9/",
            "http://[::1]/",
            "http://[::ffff:127.0.0.1]/",
            "https://169.254.169.254/latest",
        ] {
            let url = parse_url(u).unwrap();
            let e = checked_addrs(&url, false, &EgressPolicy::Unrestricted)
                .await
                .unwrap_err();
            assert!(e.to_string().contains("blocked network"), "{u}: {e}");
            assert!(checked_addrs(&url, true, &EgressPolicy::Unrestricted)
                .await
                .is_ok());
            // Restricted orchestrator policy blocks private/metadata even with allowPrivateNet: true.
            let restricted_err = checked_addrs(&url, true, &EgressPolicy::restricted_default())
                .await
                .unwrap_err();
            assert!(
                restricted_err.to_string().contains("blocked"),
                "{u} under restricted policy: {restricted_err}"
            );
        }
        // `localhost` resolves to loopback: refused after resolution, and under
        // a restricted orchestrator policy the resolved IP must NOT leak in the
        // error message or JSON `data`.
        let url = parse_url("http://localhost:9/").unwrap();
        assert!(checked_addrs(&url, false, &EgressPolicy::Unrestricted)
            .await
            .is_err());
        let restricted_local_err = checked_addrs(&url, true, &EgressPolicy::restricted_default())
            .await
            .unwrap_err();
        let err_str = restricted_local_err.to_string();
        assert!(
            !err_str.contains("127.0.0.1") && !err_str.contains("::1"),
            "restricted refusal must not leak resolved internal IP: {err_str}"
        );
        if let Error::App(app) = &restricted_local_err {
            let data_str = app.data.to_string();
            assert!(
                !data_str.contains("127.0.0.1") && !data_str.contains("::1"),
                "restricted refusal data must not leak resolved internal IP: {data_str}"
            );
            assert!(
                app.data.get("address").is_none(),
                "no address field: {}",
                app.data
            );
        } else {
            panic!("expected Error::App, got {restricted_local_err:?}");
        }

        // Port-scoped allowlist permits only the allowlisted port.
        let allow_port = intent_core::EgressAllowlist::parse(Some("127.0.0.1:8443")).unwrap();
        let port_policy = EgressPolicy::restricted_with_allowlist(allow_port);
        let ok_port_url = parse_url("http://127.0.0.1:8443/").unwrap();
        let bad_port_url = parse_url("http://127.0.0.1:9443/").unwrap();
        assert!(checked_addrs(&ok_port_url, true, &port_policy)
            .await
            .is_ok());
        assert!(checked_addrs(&bad_port_url, true, &port_policy)
            .await
            .is_err());

        // AWS IPv6 IMDS fd00:ec2::254 is blocked even with allowPrivateNet and wide CIDR.
        let imds_v6 = parse_url("http://[fd00:ec2::254]/latest/meta-data").unwrap();
        let wide = intent_core::EgressAllowlist::parse(Some("fc00::/7")).unwrap();
        let imds_err = checked_addrs(
            &imds_v6,
            true,
            &EgressPolicy::restricted_with_allowlist(wide),
        )
        .await
        .unwrap_err();
        assert!(
            imds_err.to_string().contains("cloud metadata"),
            "{imds_err}"
        );

        // Operator allowlist permits private CIDR when app also has allowPrivateNet: true.
        let allow_loopback = intent_core::EgressAllowlist::parse(Some("127.0.0.0/8")).unwrap();
        let policy = EgressPolicy::restricted_with_allowlist(allow_loopback);
        let loop_url = parse_url("http://127.0.0.1:9/").unwrap();
        assert!(checked_addrs(&loop_url, true, &policy).await.is_ok());
        // Still refused when app itself did not grant allowPrivateNet.
        assert!(checked_addrs(&loop_url, false, &policy).await.is_err());
    }

    #[test]
    fn request_params_follow_the_header_and_body_rules() {
        let p = |v: Value| parse_request(v.as_object().unwrap()).map(|_| ());
        assert!(p(json!({ "url": "https://a.com/x" })).is_ok());
        assert!(p(json!({ "url": "https://u:p@a.com/" })).is_err());
        assert!(p(json!({ "url": "ftp://a.com/" })).is_err());
        assert!(p(json!({ "url": "https://a.com/", "headers": { "Host": "b" } })).is_err());
        assert!(
            p(json!({ "url": "https://a.com/", "headers": { "Proxy-Authorization": "b" } }))
                .is_err()
        );
        assert!(p(json!({ "url": "https://a.com/", "headers": { "X": "a\r\nb" } })).is_err());
        assert!(p(json!({ "url": "https://a.com/", "bodyText": "x" })).is_err());
        assert!(p(json!({ "url": "https://a.com/", "method": "POST", "bodyText": "x", "bodyBase64": "eA==" })).is_err());
        assert!(p(json!({ "url": "https://a.com/", "headers": { "Authorization": "x" }, "secretHeaders": { "authorization": "{{T}}" } })).is_err());
        assert!(p(json!({ "url": "https://a.com/", "timeoutMs": 999 })).is_err());
        assert_eq!(audit_url("https://a.com/p?token=1#f"), "https://a.com/p");
    }

    #[test]
    fn secret_headers_need_a_bound_provided_secret() {
        let grant: Scopes = serde_json::from_value(json!({
            "network": { "origins": ["https://api.github.com", "https://b.com"], "methods": ["GET"], "allowPrivateNet": false },
            "secrets": { "names": ["GH", "OTHER"], "bindings": { "GH": { "origins": ["https://api.github.com"], "commands": [] } } }
        }))
        .unwrap();
        let mut secrets = BTreeMap::new();
        secrets.insert(
            "GH".to_owned(),
            zeroize::Zeroizing::new("s3cret".to_owned()),
        );
        let gh = parse_url("https://api.github.com/user").unwrap();
        let other = parse_url("https://b.com/").unwrap();
        let t = vec![("authorization".to_owned(), "Bearer {{GH}}".to_owned())];
        let v = secret_header_values(&t, &grant, &gh, &secrets, true).unwrap();
        assert_eq!(
            v,
            [("authorization".to_owned(), "Bearer s3cret".to_owned())]
        );
        let e = secret_header_values(&t, &grant, &other, &secrets, true).unwrap_err();
        assert!(e.to_string().contains("not bound"), "{e}");
        // A redirect hop to an unbound origin drops the header.
        assert!(secret_header_values(&t, &grant, &other, &secrets, false)
            .unwrap()
            .is_empty());
        let missing = vec![("x-k".to_owned(), "{{OTHER}}".to_owned())];
        let e = secret_header_values(&missing, &grant, &other, &secrets, true).unwrap_err();
        assert!(e.to_string().contains("no provided value"), "{e}");
    }

    /// A local server: the first request answers a redirect to `location`.
    async fn redirect_server(location: &'static str) -> SocketAddr {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });
        addr
    }

    fn any_origin() -> Scopes {
        serde_json::from_value(json!({
            "network": { "origins": ["*"], "methods": ["GET"], "allowPrivateNet": false }
        }))
        .unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_redirect_to_a_private_address_is_refused() {
        let addr = redirect_server("http://169.254.169.254/latest/meta-data").await;
        EXEMPT.with(|e| *e.borrow_mut() = Some(addr));
        let req = parse_request(
            json!({ "url": format!("http://{addr}/") })
                .as_object()
                .unwrap(),
        )
        .unwrap();
        let e = run("t", req, &any_origin(), &BTreeMap::new())
            .await
            .unwrap_err();
        assert!(e.to_string().contains("blocked network"), "{e}");
        let addr = redirect_server("http://[::ffff:10.0.0.1]/").await;
        EXEMPT.with(|e| *e.borrow_mut() = Some(addr));
        let req = parse_request(
            json!({ "url": format!("http://{addr}/") })
                .as_object()
                .unwrap(),
        )
        .unwrap();
        let e = run("t", req, &any_origin(), &BTreeMap::new())
            .await
            .unwrap_err();
        assert!(e.to_string().contains("blocked network"), "{e}");

        // Under a restricted orchestrator policy with an allowlist permitting the
        // first hop (127.0.0.1/32) AND allowPrivateNet: true, a redirect to AWS
        // IPv6 IMDS (`fd00:ec2::254`) or non-allowlisted private IP (`10.0.0.1`)
        // is STILL refused on the redirect hop.
        let allow_private_grant: Scopes = serde_json::from_value(json!({
            "network": { "origins": ["*"], "methods": ["GET"], "allowPrivateNet": true }
        }))
        .unwrap();
        let allow_127 = intent_core::EgressAllowlist::parse(Some("127.0.0.1/32")).unwrap();
        let orch_policy = EgressPolicy::restricted_with_allowlist(allow_127);
        for target in [
            "http://[fd00:ec2::254]/latest/meta-data",
            "http://169.254.169.254/latest/meta-data",
            "http://10.0.0.1/secret",
        ] {
            let addr = redirect_server(target).await;
            let req = parse_request(
                json!({ "url": format!("http://{addr}/") })
                    .as_object()
                    .unwrap(),
            )
            .unwrap();
            let err = run_with_egress(
                "t",
                req,
                &allow_private_grant,
                &BTreeMap::new(),
                &orch_policy,
            )
            .await
            .unwrap_err();
            assert!(
                err.to_string().contains("blocked"),
                "redirect to {target} must be blocked: {err}"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_redirect_out_of_the_granted_origins_is_scope_denied() {
        let addr = redirect_server("https://evil.example/").await;
        EXEMPT.with(|e| *e.borrow_mut() = Some(addr));
        let grant: Scopes = serde_json::from_value(json!({
            "network": { "origins": [format!("http://{addr}")], "methods": ["GET"], "allowPrivateNet": false }
        }))
        .unwrap();
        let req = parse_request(
            json!({ "url": format!("http://{addr}/") })
                .as_object()
                .unwrap(),
        )
        .unwrap();
        let e = run("t", req, &grant, &BTreeMap::new()).await.unwrap_err();
        assert!(e.to_string().contains("outside the granted scope"), "{e}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_sixth_redirect_is_a_network_error() {
        // The server redirects to itself forever.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 302 Found\r\nLocation: http://{addr}/again\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });
        EXEMPT.with(|e| *e.borrow_mut() = Some(addr));
        let req = parse_request(
            json!({ "url": format!("http://{addr}/") })
                .as_object()
                .unwrap(),
        )
        .unwrap();
        let e = run("t", req, &any_origin(), &BTreeMap::new())
            .await
            .unwrap_err();
        assert!(e.to_string().contains("too many redirects"), "{e}");
    }
}
