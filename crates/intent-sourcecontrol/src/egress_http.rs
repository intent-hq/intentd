//! Shared SSRF egress guard for outbound HTTP clients (`reqwest` and `hyper`).
//!
//! When an [`EgressPolicy`] is restricted (self-hosted orchestrators and cloud
//! tenants), every outbound HTTP connection:
//! 1. Validates the URL scheme (`http` or `https`) and host/port.
//! 2. Resolves domain hosts once with a bounded timeout and checks **every**
//!    returned address against [`EgressPolicy::check_ip_port`] (with `host = None`
//!    for IP literals so they never match `Host`/`HostSuffix` allow-list entries,
//!    and cloud metadata hard-blocked even when allow-listed).
//! 3. Disables ambient proxy environment variables (`.no_proxy()` on `reqwest`,
//!    bypassing `Matcher` on `hyper`) so `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`
//!    cannot route around the guard.
//! 4. Pins the connection to the validated [`SocketAddr`] list
//!    (`.resolve_to_addrs` on `reqwest`, direct `TcpStream::connect` on `hyper`)
//!    so DNS rebinding between check and connect is impossible.
//! 5. Logs the blocked IP server-side via `tracing::warn!` and returns a
//!    scrubbed error message without echoing internal resolved IPs to callers.
//!
//! Desktop daemons (`EgressPolicy::Unrestricted`) keep existing behavior
//! untouched (including ambient proxy support).

use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use intent_core::egress::{EgressBlockReason, EgressPolicy, EGRESS_ALLOWLIST_ENV};

/// Upper bound on a single DNS lookup before failing closed.
pub const DNS_TIMEOUT: Duration = Duration::from_secs(10);

/// Async DNS resolver hook (production uses `tokio::net::lookup_host`; tests
/// inject a deterministic resolver to exercise DNS rebinding).
pub type ResolverFn = Arc<
    dyn Fn(String, u16) -> Pin<Box<dyn Future<Output = std::io::Result<Vec<SocketAddr>>> + Send>>
        + Send
        + Sync,
>;

fn system_resolver() -> ResolverFn {
    Arc::new(|host, port| {
        Box::pin(async move {
            let addrs = tokio::net::lookup_host((host.as_str(), port)).await?;
            Ok(addrs.collect())
        })
    })
}

/// Outcome of validating an outbound HTTP URL against [`EgressPolicy`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PinnedTarget {
    /// Policy is [`EgressPolicy::Unrestricted`]: leave client config untouched.
    Unrestricted,
    /// URL host is an already-validated IP literal; disable proxies/redirects.
    IpLiteral,
    /// URL host is a domain pinned to its validated [`SocketAddr`] list.
    Domain {
        host: String,
        addrs: Vec<SocketAddr>,
    },
}

fn log_and_scrub(reason: EgressBlockReason, context: &str) -> String {
    tracing::warn!(
        ip = %reason.ip(),
        category = reason.category(),
        context,
        "outbound HTTP request blocked by egress policy"
    );
    match reason {
        EgressBlockReason::PrivateNetwork(_) => format!(
            "{reason} (configure {EGRESS_ALLOWLIST_ENV} to allow a trusted self-hosted target)"
        ),
        EgressBlockReason::CloudMetadata(_) | EgressBlockReason::UnspecifiedOrSpecial(_) => {
            reason.to_string()
        }
    }
}

fn is_static_blocked_hostname(host: &str) -> bool {
    let lower = host.trim_end_matches('.').to_ascii_lowercase();
    lower == "localhost"
        || lower.ends_with(".localhost")
        || lower == "metadata.google.internal"
        || lower == "metadata.goog"
        || lower == "instance-data"
}

fn port_for_url(url: &reqwest::Url) -> Result<u16, String> {
    match url.scheme() {
        "https" => Ok(url.port().unwrap_or(443)),
        "http" => Ok(url.port().unwrap_or(80)),
        other => Err(format!(
            "outbound HTTP scheme {other:?} is not permitted under restricted egress policy"
        )),
    }
}

/// Validate `url` against `policy` using the system DNS resolver and return
/// pinned [`SocketAddr`]s for domain hosts.
///
/// # Errors
/// Returns a scrubbed human-readable refusal (never containing resolved
/// internal IPs) when `policy` is restricted and the scheme, host, DNS
/// resolution, or any resolved IP is disallowed.
pub async fn validate_and_resolve_url(
    url: &reqwest::Url,
    policy: &EgressPolicy,
) -> Result<PinnedTarget, String> {
    validate_and_resolve_url_with_resolver(url, policy, &system_resolver()).await
}

/// [`validate_and_resolve_url`] with an injectable DNS resolver (for
/// deterministic DNS-rebinding tests).
///
/// # Errors
/// As [`validate_and_resolve_url`].
pub async fn validate_and_resolve_url_with_resolver(
    url: &reqwest::Url,
    policy: &EgressPolicy,
    resolver: &ResolverFn,
) -> Result<PinnedTarget, String> {
    if !policy.is_restricted() {
        return Ok(PinnedTarget::Unrestricted);
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("outbound HTTP URL must not embed userinfo credentials".into());
    }
    let port = port_for_url(url)?;
    let raw_host = url
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| "outbound HTTP URL has no host".to_owned())?;
    let unbracketed = raw_host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(raw_host);
    if let Ok(ip) = unbracketed.parse::<IpAddr>() {
        policy
            .check_ip_port(None, ip, Some(port))
            .map_err(|reason| log_and_scrub(reason, "http-ip-literal"))?;
        return Ok(PinnedTarget::IpLiteral);
    }
    let addrs = tokio::time::timeout(DNS_TIMEOUT, resolver(unbracketed.to_owned(), port))
        .await
        .map_err(|_| "outbound HTTP DNS resolution timed out".to_owned())?
        .map_err(|e| format!("outbound HTTP DNS resolution failed: {e}"))?;
    if addrs.is_empty() {
        return Err("outbound HTTP DNS resolution returned no addresses".into());
    }
    for addr in &addrs {
        policy
            .check_ip_port(Some(unbracketed), addr.ip(), Some(port))
            .map_err(|reason| log_and_scrub(reason, "http-dns"))?;
    }
    Ok(PinnedTarget::Domain {
        host: unbracketed.to_owned(),
        addrs,
    })
}

/// Apply `.no_proxy()`, `redirect(Policy::none())`, and `.resolve_to_addrs(...)`
/// onto `builder` when `policy` is restricted.
///
/// # Errors
/// Returns a scrubbed refusal when `url` is blocked by `policy`.
pub async fn apply_egress_pinning(
    builder: reqwest::ClientBuilder,
    url: &reqwest::Url,
    policy: &EgressPolicy,
) -> Result<reqwest::ClientBuilder, String> {
    match validate_and_resolve_url(url, policy).await? {
        PinnedTarget::Unrestricted => Ok(builder),
        PinnedTarget::IpLiteral => Ok(builder
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())),
        PinnedTarget::Domain { host, addrs } => Ok(builder
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .resolve_to_addrs(&host, &addrs)),
    }
}

/// Build a `reqwest::Client` targeting `raw_url` with bounded timeouts, no
/// redirects, and full `EgressPolicy` DNS pinning + `.no_proxy()` when `policy`
/// is restricted.
///
/// # Errors
/// Returns an error if `raw_url` is malformed, blocked by `policy`, or client
/// construction fails.
pub async fn build_pinned_client(
    raw_url: &str,
    policy: &EgressPolicy,
    connect_timeout: Option<Duration>,
    timeout: Duration,
    user_agent: Option<&str>,
) -> Result<reqwest::Client, String> {
    build_pinned_client_inner(raw_url, policy, connect_timeout, timeout, user_agent, false).await
}

/// Same as [`build_pinned_client`] with `reqwest::retry::never()` enabled
/// (matching `GitLabSourceControl`'s strict no-retry contract).
///
/// # Errors
/// As [`build_pinned_client`].
pub async fn build_pinned_client_no_retry(
    raw_url: &str,
    policy: &EgressPolicy,
    connect_timeout: Option<Duration>,
    timeout: Duration,
    user_agent: Option<&str>,
) -> Result<reqwest::Client, String> {
    build_pinned_client_inner(raw_url, policy, connect_timeout, timeout, user_agent, true).await
}

async fn build_pinned_client_inner(
    raw_url: &str,
    policy: &EgressPolicy,
    connect_timeout: Option<Duration>,
    timeout: Duration,
    user_agent: Option<&str>,
    no_retry: bool,
) -> Result<reqwest::Client, String> {
    let parsed =
        reqwest::Url::parse(raw_url).map_err(|_| "invalid outbound HTTP URL".to_owned())?;
    #[expect(
        clippy::disallowed_methods,
        reason = "pinned-client helper itself; applies egress pinning before build"
    )]
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none());
    if let Some(ct) = connect_timeout {
        builder = builder.connect_timeout(ct);
    }
    if let Some(ua) = user_agent {
        builder = builder.user_agent(ua);
    }
    if no_retry {
        builder = builder.retry(reqwest::retry::never());
    }
    let builder = apply_egress_pinning(builder, &parsed, policy).await?;
    #[expect(
        clippy::disallowed_methods,
        reason = "pinned-client helper itself; egress pinning was applied above"
    )]
    builder
        .build()
        .map_err(|e| format!("http client init failed: {e}"))
}

/// Resolve and validate an `http::Uri` for `hyper` connectors (used by
/// [`crate::github_transport`] on every connection and redirect hop).
///
/// # Errors
/// Returns a scrubbed refusal when `uri` has a disallowed scheme/host or any
/// resolved address is blocked by `policy`.
pub async fn resolve_and_check_uri(
    uri: &http::Uri,
    policy: &EgressPolicy,
) -> Result<Vec<SocketAddr>, String> {
    resolve_and_check_uri_with_resolver(uri, policy, &system_resolver()).await
}

/// [`resolve_and_check_uri`] with an injectable DNS resolver (for tests).
///
/// # Errors
/// As [`resolve_and_check_uri`].
pub async fn resolve_and_check_uri_with_resolver(
    uri: &http::Uri,
    policy: &EgressPolicy,
    resolver: &ResolverFn,
) -> Result<Vec<SocketAddr>, String> {
    if uri
        .authority()
        .is_some_and(|authority| authority.as_str().contains('@'))
    {
        return Err("outbound HTTP URL must not embed userinfo credentials".into());
    }
    // Parse through WHATWG `reqwest::Url` so non-canonical IPv4 literals
    // (`127.1`, `0x7f000001`, `0177.0.0.1`, integer IPv4) canonicalize to
    // standard `IpAddr`s before policy evaluation, and reject embedded userinfo.
    let parsed = reqwest::Url::parse(&uri.to_string())
        .map_err(|_| "invalid outbound HTTP URI".to_owned())?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("outbound HTTP URL must not embed userinfo credentials".into());
    }
    let port = port_for_url(&parsed)?;
    let raw_host = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| "outbound HTTP URI has no host".to_owned())?;
    let unbracketed = raw_host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(raw_host);
    if let Ok(ip) = unbracketed.parse::<IpAddr>() {
        policy
            .check_ip_port(None, ip, Some(port))
            .map_err(|reason| log_and_scrub(reason, "hyper-ip-literal"))?;
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let addrs = tokio::time::timeout(DNS_TIMEOUT, resolver(unbracketed.to_owned(), port))
        .await
        .map_err(|_| "outbound HTTP DNS resolution timed out".to_owned())?
        .map_err(|e| format!("outbound HTTP DNS resolution failed: {e}"))?;
    if addrs.is_empty() {
        return Err("outbound HTTP DNS resolution returned no addresses".into());
    }
    for addr in &addrs {
        policy
            .check_ip_port(Some(unbracketed), addr.ip(), Some(port))
            .map_err(|reason| log_and_scrub(reason, "hyper-dns"))?;
    }
    Ok(addrs)
}

/// Admission check for persisted configuration URLs (such as
/// `sourceControl.github.apiBaseUrl`, `sourceControl.gitlab.instanceBaseUrl`,
/// and `sourceControl.gitlab.apiBaseUrl` in `settings.update`).
///
/// Rejects non-`http`/`https` schemes, embedded userinfo, blocked IP literals,
/// well-known loopback/metadata hostnames, and any DNS-resolved blocked IP
/// under `policy`. When a non-metadata domain does not currently resolve in
/// DNS (e.g., offline environments), admission still permits saving while
/// request-time [`validate_and_resolve_url`] / [`resolve_and_check_uri`]
/// enforces fail-closed DNS + IP checks before any TCP connect.
///
/// # Errors
/// Returns a scrubbed refusal when `raw_url` is rejected by `policy`.
pub async fn validate_admission_url(raw_url: &str, policy: &EgressPolicy) -> Result<(), String> {
    if !policy.is_restricted() {
        return Ok(());
    }
    let parsed = reqwest::Url::parse(raw_url.trim())
        .map_err(|_| "invalid URL (expected absolute http/https URL)".to_owned())?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("URL must not embed userinfo credentials".into());
    }
    let port = port_for_url(&parsed)?;
    let raw_host = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| "URL has no host".to_owned())?;
    let unbracketed = raw_host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(raw_host);
    if let Ok(ip) = unbracketed.parse::<IpAddr>() {
        return policy
            .check_ip_port(None, ip, Some(port))
            .map_err(|reason| log_and_scrub(reason, "admission-ip-literal"));
    }
    if is_static_blocked_hostname(unbracketed) {
        let lower = unbracketed.trim_end_matches('.').to_ascii_lowercase();
        if lower == "metadata.google.internal"
            || lower == "metadata.goog"
            || lower == "instance-data"
        {
            return Err(format!(
                "cloud metadata host is blocked (configure {EGRESS_ALLOWLIST_ENV} does not override metadata blocks)"
            ));
        }
        // `localhost` / `*.localhost`: check loopback IP against allowlist.
        policy
            .check_ip_port(
                Some(unbracketed),
                IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
                Some(port),
            )
            .map_err(|reason| log_and_scrub(reason, "admission-localhost"))?;
    }
    if let Ok(Ok(addrs)) = tokio::time::timeout(
        Duration::from_secs(3),
        tokio::net::lookup_host((unbracketed, port)),
    )
    .await
    {
        for addr in addrs {
            policy
                .check_ip_port(Some(unbracketed), addr.ip(), Some(port))
                .map_err(|reason| log_and_scrub(reason, "admission-dns"))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_core::egress::EgressAllowlist;
    use std::net::Ipv4Addr;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn restricted_policy_blocks_private_loopback_metadata_and_scrubs_ips() {
        let policy = EgressPolicy::restricted_default();
        for raw in [
            "https://169.254.169.254/latest/meta-data",
            "https://[fd00:ec2::254]/latest/meta-data",
            "https://10.0.0.5/api/v4/user",
            "https://127.0.0.1:8443/mcp",
            "https://[::ffff:127.0.0.1]/mcp",
            "https://127.1/mcp",
            "https://0x7f000001/mcp",
            "https://user:pass@example.com/api",
            "https://user@example.com/api",
            "file:///etc/passwd",
        ] {
            let url = reqwest::Url::parse(raw).unwrap();
            let err = validate_and_resolve_url(&url, &policy).await.unwrap_err();
            assert!(
                !err.contains("169.254.169.254")
                    && !err.contains("10.0.0.5")
                    && !err.contains("127.0.0.1")
                    && !err.contains("fd00:ec2::254"),
                "{raw}: error must not echo internal IP: {err}"
            );
        }

        // `resolve_and_check_uri_with_resolver` must also reject embedded userinfo
        // and canonicalize non-canonical IPv4 literals before calling DNS.
        let dns_calls = Arc::new(AtomicUsize::new(0));
        let dns_calls_c = Arc::clone(&dns_calls);
        let resolver: ResolverFn = Arc::new(move |_host, _port| {
            dns_calls_c.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(vec![SocketAddr::new(
                    IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1)),
                    443,
                )])
            })
        });
        for raw_uri in [
            "https://user:pass@example.com/api",
            "https://127.1/api",
            "https://0x7f000001/api",
            "https://0177.0.0.1/api",
            "https://2130706433/api",
            "https://169.254.169.254/latest/meta-data",
        ] {
            let uri: http::Uri = raw_uri.parse().unwrap();
            let err = resolve_and_check_uri_with_resolver(&uri, &policy, &resolver)
                .await
                .unwrap_err();
            assert!(
                !err.contains("127.0.0.1") && !err.contains("169.254.169.254"),
                "{raw_uri}: error must not echo internal IP: {err}"
            );
        }
        assert_eq!(
            dns_calls.load(Ordering::SeqCst),
            0,
            "non-canonical IPv4 literals and userinfo URIs must be rejected before DNS lookup"
        );
    }

    #[tokio::test]
    async fn dns_rebinding_resolver_is_caught_and_allowlist_port_is_enforced() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_c = Arc::clone(&calls);
        let resolver: ResolverFn = Arc::new(move |_host, port| {
            let n = calls_c.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if n == 0 {
                    Ok(vec![SocketAddr::new(
                        IpAddr::V4(Ipv4Addr::new(140, 82, 112, 3)),
                        port,
                    )])
                } else {
                    Ok(vec![SocketAddr::new(
                        IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254)),
                        port,
                    )])
                }
            })
        });
        let policy = EgressPolicy::restricted_default();
        let url = reqwest::Url::parse("https://rebind.example/mcp").unwrap();
        let first = validate_and_resolve_url_with_resolver(&url, &policy, &resolver)
            .await
            .expect("first lookup sees public IP");
        assert!(matches!(first, PinnedTarget::Domain { .. }));

        let second = validate_and_resolve_url_with_resolver(&url, &policy, &resolver)
            .await
            .expect_err("rebound metadata IP must be blocked");
        assert!(
            second.contains("cloud metadata") && !second.contains("169.254.169.254"),
            "got: {second}"
        );

        // Port-scoped allowlist permits only the configured port.
        let allow = EgressAllowlist::parse(Some("10.20.0.5:8443")).unwrap();
        let port_policy = EgressPolicy::restricted_with_allowlist(allow);
        assert!(validate_and_resolve_url(
            &reqwest::Url::parse("https://10.20.0.5:8443/api/v4").unwrap(),
            &port_policy,
        )
        .await
        .is_ok());
        assert!(validate_and_resolve_url(
            &reqwest::Url::parse("https://10.20.0.5:9443/api/v4").unwrap(),
            &port_policy,
        )
        .await
        .is_err());
    }

    #[tokio::test]
    async fn admission_url_rejects_metadata_loopback_private_and_userinfo() {
        let policy = EgressPolicy::restricted_default();
        for bad in [
            "https://169.254.169.254/api/v4",
            "https://[fd00:ec2::254]/api/v4",
            "https://10.0.0.1/api/v4",
            "http://127.0.0.1:8080/api/v4",
            "http://localhost:8080/api/v4",
            "https://metadata.google.internal/computeMetadata/v1/",
            "https://user:pass@gitlab.example/api/v4",
            "file:///etc/hosts",
        ] {
            assert!(
                validate_admission_url(bad, &policy).await.is_err(),
                "{bad} must be refused at admission"
            );
        }
        // Unrestricted desktop policy stays permissive.
        assert!(validate_admission_url(
            "http://127.0.0.1:8080/api/v4",
            &EgressPolicy::Unrestricted
        )
        .await
        .is_ok());
    }

    #[tokio::test]
    async fn resolve_and_check_uri_blocks_private_and_enforces_port_allowlist() {
        let policy = EgressPolicy::restricted_default();
        let meta: http::Uri = "https://169.254.169.254/latest".parse().unwrap();
        assert!(resolve_and_check_uri(&meta, &policy).await.is_err());

        let allow = EgressAllowlist::parse(Some("127.0.0.1:8443")).unwrap();
        let port_policy = EgressPolicy::restricted_with_allowlist(allow);
        let ok_uri: http::Uri = "https://127.0.0.1:8443/user".parse().unwrap();
        let bad_uri: http::Uri = "https://127.0.0.1:9443/user".parse().unwrap();
        assert_eq!(
            resolve_and_check_uri(&ok_uri, &port_policy).await.unwrap(),
            vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8443)]
        );
        assert!(resolve_and_check_uri(&bad_uri, &port_policy).await.is_err());
    }
}
