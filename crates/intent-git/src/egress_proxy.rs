//! DNS-rebinding-safe egress validation and ephemeral loopback `CONNECT` proxy
//! for `git` subprocesses.
//!
//! `git` (`libcurl`) resolves hostnames inside the subprocess and does not
//! expose `CURLOPT_RESOLVE` via `-c http.*`. To prevent DNS-rebinding TOCTOU
//! attacks between admission validation and `git`'s TCP connect (and to ensure
//! submodules/fetches/pushes cannot bypass SSRF checks), restricted
//! orchestrators run `git` through [`EgressProxy`]:
//!
//! 1. `git` is invoked with `-c http.followRedirects=false`, ambient proxy env
//!    vars stripped, and `-c http.proxy=http://127.0.0.1:<ephemeral-port>`.
//! 2. `git-remote-https` sends `CONNECT <host>:<port> HTTP/1.1` to the proxy.
//! 3. The proxy resolves `<host>:<port>` once, validates **every** resolved IP
//!    against [`EgressPolicy::check_ip`], and connects directly to the validated
//!    `SocketAddr`s (`TcpStream::connect(&addrs[..])`), never re-resolving DNS.
//! 4. TLS SNI and server certificate verification remain end-to-end inside
//!    `git` against the original hostname.
//! 5. Plain HTTP proxy requests (`GET http://...`) are unconditionally refused
//!    with `403 Forbidden`.

use std::fmt;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

pub use intent_core::egress::{
    is_blocked_ip, is_cloud_metadata_ip, EgressAllowEntry, EgressAllowlist, EgressBlockReason,
    EgressPolicy, EGRESS_ALLOWLIST_ENV,
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};
use tokio::task::{JoinHandle, JoinSet};

const MAX_CONNECT_HEAD_BYTES: usize = 16 * 1024;
const CONNECT_HEAD_TIMEOUT: Duration = Duration::from_secs(10);
const DNS_RESOLVE_TIMEOUT: Duration = Duration::from_secs(10);
const UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const TUNNEL_MAX_DURATION: Duration = Duration::from_secs(900);
const DEFAULT_MAX_CONCURRENT_TUNNELS: usize = 32;

/// `GIT_*` environment variables preserved when isolating a restricted git
/// subprocess (only CA trust paths for private corporate/test CAs; never
/// config, proxy, protocol, hook, or SSH overrides).
const PRESERVED_GIT_ENV_VARS: &[&str] = &["GIT_SSL_CAINFO", "GIT_SSL_CAPATH"];

/// Ambient proxy environment variables cleared before injecting [`EgressProxy`]
/// so operator/host shell proxy settings cannot bypass SSRF enforcement.
pub const AMBIENT_PROXY_ENV_VARS: &[&str] = &[
    "HTTP_PROXY",
    "http_proxy",
    "HTTPS_PROXY",
    "https_proxy",
    "ALL_PROXY",
    "all_proxy",
    "NO_PROXY",
    "no_proxy",
];

/// Async DNS resolver hook (system `tokio::net::lookup_host` in production,
/// injectable in tests for deterministic DNS-rebinding coverage).
pub type ResolverFn = Arc<
    dyn Fn(String, u16) -> Pin<Box<dyn Future<Output = io::Result<Vec<SocketAddr>>> + Send>>
        + Send
        + Sync,
>;

fn system_resolver() -> ResolverFn {
    Arc::new(|host, port| {
        Box::pin(async move {
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), port))
                .await?
                .collect();
            Ok(addrs)
        })
    })
}

/// Why [`validate_https_url_with_dns`] refused a remote URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EgressUrlError {
    /// Invalid URL syntax.
    InvalidUrl,
    /// Scheme is not `https`.
    DisallowedScheme(String),
    /// Embedded `user:pass@` credentials in URL.
    EmbeddedCredentials,
    /// URL has no host component.
    MissingHost,
    /// DNS lookup failed or returned no addresses.
    DnsResolution(String),
    /// Resolved or literal IP is disallowed by [`EgressPolicy`].
    Blocked(EgressBlockReason),
}

impl fmt::Display for EgressUrlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUrl => write!(f, "not an https URL"),
            Self::DisallowedScheme(s) => write!(f, "scheme `{s}` (only https)"),
            Self::EmbeddedCredentials => write!(f, "credentials in the URL"),
            Self::MissingHost => write!(f, "no host"),
            Self::DnsResolution(detail) => write!(f, "{detail}"),
            Self::Blocked(reason) => write!(f, "{reason}"),
        }
    }
}

impl std::error::Error for EgressUrlError {}

/// Validate an `https://` remote URL against `policy` using the system DNS
/// resolver, refusing non-`https` schemes, embedded credentials, unresolvable
/// hosts, and any literal or resolved IP disallowed by `policy`.
///
/// # Errors
/// Returns [`EgressUrlError`] when the URL or any of its resolved IPs is
/// disallowed.
pub async fn validate_https_url_with_dns(
    raw: &str,
    policy: &EgressPolicy,
) -> std::result::Result<Vec<SocketAddr>, EgressUrlError> {
    validate_https_url_with_resolver(raw, policy, &system_resolver()).await
}

/// [`validate_https_url_with_dns`] with a caller-provided DNS resolver.
///
/// # Errors
/// Returns [`EgressUrlError`] when the URL or any of its resolved IPs is
/// disallowed.
pub async fn validate_https_url_with_resolver(
    raw: &str,
    policy: &EgressPolicy,
    resolver: &ResolverFn,
) -> std::result::Result<Vec<SocketAddr>, EgressUrlError> {
    let parsed = reqwest::Url::parse(raw.trim()).map_err(|_| EgressUrlError::InvalidUrl)?;
    if parsed.scheme() != "https" {
        return Err(EgressUrlError::DisallowedScheme(parsed.scheme().to_owned()));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(EgressUrlError::EmbeddedCredentials);
    }
    let port = parsed.port_or_known_default().unwrap_or(443);
    let (host_label, addrs): (String, Vec<SocketAddr>) = match parsed.host_str() {
        Some(raw_host) if !raw_host.is_empty() => {
            let unbracketed = raw_host
                .trim_start_matches('[')
                .trim_end_matches(']')
                .to_owned();
            if let Ok(ip) = unbracketed.parse::<IpAddr>() {
                (unbracketed, vec![SocketAddr::new(ip, port)])
            } else {
                let lookup_addrs =
                    tokio::time::timeout(DNS_RESOLVE_TIMEOUT, resolver(unbracketed.clone(), port))
                        .await
                        .map_err(|_| {
                            EgressUrlError::DnsResolution(format!(
                                "DNS resolution timed out for host `{unbracketed}`"
                            ))
                        })?
                        .map_err(|_| {
                            EgressUrlError::DnsResolution(format!(
                                "host `{unbracketed}` does not resolve"
                            ))
                        })?;
                (unbracketed, lookup_addrs)
            }
        }
        _ => return Err(EgressUrlError::MissingHost),
    };
    if addrs.is_empty() {
        return Err(EgressUrlError::DnsResolution(
            "host does not resolve".into(),
        ));
    }
    for addr in &addrs {
        policy
            .check_ip_port(Some(&host_label), addr.ip(), Some(port))
            .map_err(|reason| {
                tracing::warn!(
                    host = %host_label,
                    ip = %reason.ip(),
                    port,
                    category = reason.category(),
                    "egress URL validation blocked target"
                );
                EgressUrlError::Blocked(reason)
            })?;
    }
    Ok(addrs)
}

/// Ephemeral loopback HTTP `CONNECT` proxy enforcing [`EgressPolicy`] for a
/// single `git` operation (or short-lived scope).
///
/// - Authenticated with a per-proxy 256-bit random `Proxy-Authorization: Basic`
///   token (`407 Proxy Authentication Required` on missing/wrong credentials).
/// - Bounded by a concurrency semaphore (`503 Service Unavailable` when full)
///   and a per-tunnel wall-clock deadline.
/// - Cancels both its accept loop and every active tunnel on `Drop`.
pub struct EgressProxy {
    addr: SocketAddr,
    auth_token: String,
    #[cfg(test)]
    expected_auth_header: String,
    shutdown_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl fmt::Debug for EgressProxy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EgressProxy")
            .field("addr", &self.addr)
            .field("auth_token", &"<redacted>")
            .finish_non_exhaustive()
    }
}

impl EgressProxy {
    /// Bind and start an ephemeral loopback `CONNECT` proxy enforcing `policy`
    /// with the system DNS resolver.
    ///
    /// # Errors
    /// Returns [`io::Error`] if binding `127.0.0.1:0` fails.
    pub async fn start(policy: EgressPolicy) -> io::Result<Self> {
        Self::start_with_resolver(policy, system_resolver()).await
    }

    /// Bind and start an ephemeral loopback `CONNECT` proxy using a custom DNS
    /// resolver (used by tests to simulate DNS rebinding deterministically).
    ///
    /// # Errors
    /// Returns [`io::Error`] if binding `127.0.0.1:0` fails.
    pub async fn start_with_resolver(
        policy: EgressPolicy,
        resolver: ResolverFn,
    ) -> io::Result<Self> {
        Self::start_with_options(policy, resolver, DEFAULT_MAX_CONCURRENT_TUNNELS).await
    }

    async fn start_with_options(
        policy: EgressPolicy,
        resolver: ResolverFn,
        max_concurrent_tunnels: usize,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = listener.local_addr()?;
        let (auth_token, expected_auth_header) = intent_core::egress::random_proxy_basic_auth();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let policy = Arc::new(policy);
        let expected_auth = Arc::new(expected_auth_header.clone());
        let semaphore = Arc::new(Semaphore::new(max_concurrent_tunnels.max(1)));
        let task = tokio::spawn(async move {
            let mut active = JoinSet::new();
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    Some(_) = active.join_next(), if !active.is_empty() => {}
                    accepted = listener.accept() => {
                        let Ok((mut stream, _peer)) = accepted else {
                            break;
                        };
                        let Ok(permit) = Arc::clone(&semaphore).try_acquire_owned() else {
                            write_http_error(
                                &mut stream,
                                503,
                                "Service Unavailable",
                                "egress proxy concurrency limit reached",
                            )
                            .await;
                            continue;
                        };
                        let policy = Arc::clone(&policy);
                        let resolver = Arc::clone(&resolver);
                        let expected_auth = Arc::clone(&expected_auth);
                        let client_shutdown = shutdown_rx.clone();
                        active.spawn(async move {
                            let _permit = permit;
                            handle_client(stream, policy, resolver, expected_auth, client_shutdown)
                                .await;
                        });
                    }
                }
            }
            active.abort_all();
            while active.join_next().await.is_some() {}
        });
        Ok(Self {
            addr,
            auth_token,
            #[cfg(test)]
            expected_auth_header,
            shutdown_tx,
            task,
        })
    }

    /// Loopback socket address of the running proxy.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Authenticated proxy URL suitable for `http.proxy` (contains the
    /// per-proxy random token — never log this URL).
    #[must_use]
    pub fn proxy_url(&self) -> String {
        format!("http://intent:{}@{}", self.auth_token, self.addr)
    }

    /// Expected `Proxy-Authorization` header value (`Basic ...`) for tests.
    #[cfg(test)]
    #[must_use]
    pub fn auth_header(&self) -> &str {
        &self.expected_auth_header
    }

    /// Configure a `tokio::process::Command` running `git` to route all HTTPS
    /// traffic through this proxy with full git config/LFS isolation, redirects
    /// disabled, non-HTTPS protocols blocked, and ambient proxy/git env vars
    /// stripped.
    ///
    /// **Important:**
    /// - Call this **before** appending the git subcommand (`clone`, `fetch`,
    ///   `ls-remote`, `push`, etc.) so `-c` flags are process-scoped and never
    ///   written into a cloned repository's `.git/config`.
    /// - Do **not** pre-set `GIT_CONFIG_COUNT` / `GIT_CONFIG_KEY_*` /
    ///   `GIT_CONFIG_VALUE_*` on `cmd`: this method strips ambient `GIT_*` vars
    ///   and sets `GIT_CONFIG_COUNT=1` with slot `0` bound to `http.proxy`.
    ///   Pass any additional process-scoped git config via `-c key=value`
    ///   before the subcommand.
    pub fn configure_tokio_command(&self, cmd: &mut tokio::process::Command) {
        Self::configure_tokio_command_with_url(cmd, &self.proxy_url());
    }

    /// Configure a `tokio::process::Command` using an explicit authenticated
    /// proxy URL produced by [`Self::proxy_url`].
    ///
    /// Callers must call this **before** appending the git subcommand and must
    /// **not** pre-set `GIT_CONFIG_COUNT` / `GIT_CONFIG_KEY_*` /
    /// `GIT_CONFIG_VALUE_*` on `cmd` (overwritten with `GIT_CONFIG_COUNT=1`
    /// for `http.proxy`).
    pub fn configure_tokio_command_with_url(cmd: &mut tokio::process::Command, proxy_url: &str) {
        for var in AMBIENT_PROXY_ENV_VARS {
            cmd.env_remove(var);
        }
        for (key, _) in std::env::vars_os() {
            let name = key.to_string_lossy();
            if name.starts_with("GIT_") && !PRESERVED_GIT_ENV_VARS.contains(&name.as_ref()) {
                cmd.env_remove(key);
            }
        }
        cmd.env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_LFS_SKIP_SMUDGE", "1")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_ASKPASS", "")
            // Pass the authenticated proxy URL via git's environment config
            // (git >= 2.31) so the per-proxy token never appears in argv or
            // gets written to `.git/config`, and automatically inherits into
            // child git processes (`git submodule update`, `git-remote-https`).
            .env("GIT_CONFIG_COUNT", "1")
            .env("GIT_CONFIG_KEY_0", "http.proxy")
            .env("GIT_CONFIG_VALUE_0", proxy_url)
            .args([
                "-c",
                "protocol.allow=never",
                "-c",
                "protocol.https.allow=always",
                "-c",
                "http.followRedirects=false",
            ]);
    }

    /// Configure a `std::process::Command` running `git` to route all HTTPS
    /// traffic through this proxy with full git config/LFS isolation.
    ///
    /// **Important:** Call this **before** appending the git subcommand, and do
    /// **not** pre-set `GIT_CONFIG_COUNT` / `GIT_CONFIG_KEY_*` /
    /// `GIT_CONFIG_VALUE_*` on `cmd` (overwritten with `GIT_CONFIG_COUNT=1`
    /// for `http.proxy`).
    pub fn configure_std_command(&self, cmd: &mut std::process::Command) {
        Self::configure_std_command_with_url(cmd, &self.proxy_url());
    }

    /// Configure a `std::process::Command` using an explicit authenticated
    /// proxy URL produced by [`Self::proxy_url`].
    ///
    /// Callers must call this **before** appending the git subcommand and must
    /// **not** pre-set `GIT_CONFIG_COUNT` / `GIT_CONFIG_KEY_*` /
    /// `GIT_CONFIG_VALUE_*` on `cmd` (overwritten with `GIT_CONFIG_COUNT=1`
    /// for `http.proxy`).
    pub fn configure_std_command_with_url(cmd: &mut std::process::Command, proxy_url: &str) {
        for var in AMBIENT_PROXY_ENV_VARS {
            cmd.env_remove(var);
        }
        for (key, _) in std::env::vars_os() {
            let name = key.to_string_lossy();
            if name.starts_with("GIT_") && !PRESERVED_GIT_ENV_VARS.contains(&name.as_ref()) {
                cmd.env_remove(key);
            }
        }
        cmd.env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_LFS_SKIP_SMUDGE", "1")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_ASKPASS", "")
            .env("GIT_CONFIG_COUNT", "1")
            .env("GIT_CONFIG_KEY_0", "http.proxy")
            .env("GIT_CONFIG_VALUE_0", proxy_url)
            .args([
                "-c",
                "protocol.allow=never",
                "-c",
                "protocol.https.allow=always",
                "-c",
                "http.followRedirects=false",
            ]);
    }
}

impl Drop for EgressProxy {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        self.task.abort();
    }
}

fn parse_connect_authority(authority: &str) -> Option<(String, u16)> {
    let trimmed = authority.trim();
    if trimmed.is_empty()
        || trimmed.chars().any(|c| c.is_whitespace() || c.is_control())
        || trimmed.contains('/')
        || trimmed.contains('@')
    {
        return None;
    }
    let (host, port_str) = if let Some(rest) = trimmed.strip_prefix('[') {
        let (v6, port) = rest.split_once("]:")?;
        if v6.parse::<std::net::Ipv6Addr>().is_err() {
            return None;
        }
        (v6, port)
    } else {
        let (h, p) = trimmed.rsplit_once(':')?;
        if h.is_empty() || h.contains(':') || h.contains('[') || h.contains(']') {
            return None;
        }
        (h, p)
    };
    let port: u16 = port_str.parse().ok()?;
    if port == 0 {
        return None;
    }
    Some((host.to_owned(), port))
}

async fn write_http_error(stream: &mut TcpStream, status: u16, reason: &str, body: &str) {
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes()).await;
    let _ = stream.shutdown().await;
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

async fn write_proxy_auth_required(stream: &mut TcpStream) {
    let body = "proxy authentication required";
    let resp = format!(
        "HTTP/1.1 407 Proxy Authentication Required\r\n\
         Proxy-Authenticate: Basic realm=\"intent-egress\"\r\n\
         Content-Type: text/plain; charset=utf-8\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes()).await;
    let _ = stream.shutdown().await;
}

async fn handle_client(
    mut client: TcpStream,
    policy: Arc<EgressPolicy>,
    resolver: ResolverFn,
    expected_auth: Arc<String>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut buf = Vec::with_capacity(512);
    let mut chunk = [0u8; 1024];
    let Ok(Ok(header_end)) = tokio::time::timeout(CONNECT_HEAD_TIMEOUT, async {
        loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                return Ok::<usize, io::Error>(pos + 4);
            }
            if buf.len() >= MAX_CONNECT_HEAD_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "proxy request header too large",
                ));
            }
            let n = client.read(&mut chunk).await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "closed before request header completed",
                ));
            }
            buf.extend_from_slice(&chunk[..n]);
        }
    })
    .await
    else {
        return;
    };

    let Ok(head_str) = std::str::from_utf8(&buf[..header_end]) else {
        write_http_error(&mut client, 400, "Bad Request", "invalid UTF-8 request").await;
        return;
    };
    let mut lines = head_str.lines();
    let Some(request_line) = lines.next() else {
        write_http_error(&mut client, 400, "Bad Request", "empty request").await;
        return;
    };
    let authorized = lines.any(|line| {
        line.split_once(':').is_some_and(|(k, v)| {
            k.trim().eq_ignore_ascii_case("proxy-authorization")
                && ct_eq(v.trim().as_bytes(), expected_auth.as_bytes())
        })
    });
    if !authorized {
        write_proxy_auth_required(&mut client).await;
        return;
    }
    let mut parts = request_line.split_whitespace();
    let Some(method) = parts.next() else {
        write_http_error(&mut client, 400, "Bad Request", "missing method").await;
        return;
    };
    let Some(target) = parts.next() else {
        write_http_error(&mut client, 400, "Bad Request", "missing target").await;
        return;
    };
    if method != "CONNECT" {
        write_http_error(
            &mut client,
            403,
            "Forbidden",
            "egress blocked: only HTTPS CONNECT tunneling is permitted",
        )
        .await;
        return;
    }
    let Some((host, port)) = parse_connect_authority(target) else {
        write_http_error(&mut client, 400, "Bad Request", "invalid CONNECT authority").await;
        return;
    };

    let addrs = if let Ok(ip) = host.parse::<IpAddr>() {
        vec![SocketAddr::new(ip, port)]
    } else {
        match tokio::time::timeout(DNS_RESOLVE_TIMEOUT, resolver(host.clone(), port)).await {
            Ok(Ok(list)) if !list.is_empty() => list,
            _ => {
                write_http_error(&mut client, 502, "Bad Gateway", "DNS resolution failed").await;
                return;
            }
        }
    };

    for addr in &addrs {
        if let Err(reason) = policy.check_ip_port(Some(&host), addr.ip(), Some(port)) {
            tracing::warn!(
                host = %host,
                ip = %addr.ip(),
                port,
                category = reason.category(),
                "egress proxy refused outbound git CONNECT"
            );
            write_http_error(
                &mut client,
                403,
                "Forbidden",
                &format!("egress blocked: {reason}"),
            )
            .await;
            return;
        }
    }

    let Ok(Ok(mut upstream)) = tokio::time::timeout(
        UPSTREAM_CONNECT_TIMEOUT,
        TcpStream::connect(addrs.as_slice()),
    )
    .await
    else {
        write_http_error(
            &mut client,
            502,
            "Bad Gateway",
            "failed to connect to upstream host",
        )
        .await;
        return;
    };

    if client
        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        .await
        .is_err()
    {
        return;
    }

    // Forward any pipelined bytes that arrived immediately after the CONNECT headers.
    if header_end < buf.len() && upstream.write_all(&buf[header_end..]).await.is_err() {
        return;
    }

    if *shutdown_rx.borrow() {
        return;
    }
    tokio::select! {
        _ = shutdown_rx.changed() => {}
        _ = tokio::time::timeout(
            TUNNEL_MAX_DURATION,
            tokio::io::copy_bidirectional(&mut client, &mut upstream),
        ) => {}
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use intent_core::egress::EgressAllowlist;

    use super::*;

    async fn send_connect(
        proxy: &EgressProxy,
        authority: &str,
        auth_header: Option<&str>,
    ) -> (String, TcpStream) {
        let mut s = TcpStream::connect(proxy.local_addr()).await.unwrap();
        let req = match auth_header {
            Some(auth) => format!(
                "CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\nProxy-Authorization: {auth}\r\n\r\n"
            ),
            None => format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n\r\n"),
        };
        s.write_all(req.as_bytes()).await.unwrap();
        let mut resp = Vec::new();
        let mut byte = [0u8; 1];
        while !resp.ends_with(b"\r\n\r\n") {
            let n = s.read(&mut byte).await.unwrap();
            if n == 0 {
                break;
            }
            resp.push(byte[0]);
        }
        (String::from_utf8_lossy(&resp).into_owned(), s)
    }

    #[tokio::test]
    async fn proxy_requires_valid_auth_and_rejects_unauthenticated_connect_with_407() {
        let proxy = EgressProxy::start(EgressPolicy::restricted_default())
            .await
            .unwrap();
        let (no_auth, _) = send_connect(&proxy, "127.0.0.1:443", None).await;
        assert!(
            no_auth.starts_with("HTTP/1.1 407 Proxy Authentication Required"),
            "missing auth must get 407: {no_auth:?}"
        );
        let (bad_auth, _) =
            send_connect(&proxy, "127.0.0.1:443", Some("Basic d3Jvbmc6dG9rZW4=")).await;
        assert!(
            bad_auth.starts_with("HTTP/1.1 407 Proxy Authentication Required"),
            "wrong auth must get 407: {bad_auth:?}"
        );
    }

    #[tokio::test]
    async fn proxy_refuses_loopback_private_metadata_and_plain_http_without_dialing() {
        let sink = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let sink_addr = sink.local_addr().unwrap();
        let accepted = Arc::new(AtomicUsize::new(0));
        let accepted_c = Arc::clone(&accepted);
        let sink_task = tokio::spawn(async move {
            while sink.accept().await.is_ok() {
                accepted_c.fetch_add(1, Ordering::SeqCst);
            }
        });

        let proxy = EgressProxy::start(EgressPolicy::restricted_default())
            .await
            .unwrap();

        for target in [
            format!("127.0.0.1:{}", sink_addr.port()),
            "169.254.169.254:443".into(),
            "[fd00:ec2::254]:443".into(),
            "10.0.0.5:443".into(),
            "[::1]:443".into(),
            "[::ffff:169.254.169.254]:443".into(),
        ] {
            let (head, mut stream) = send_connect(&proxy, &target, Some(proxy.auth_header())).await;
            assert!(
                head.starts_with("HTTP/1.1 403 Forbidden"),
                "{target}: expected 403, got {head:?}"
            );
            let mut body = String::new();
            let _ = stream.read_to_string(&mut body).await;
            assert!(
                !body.contains("10.0.0.5") && !body.contains("169.254.169.254"),
                "403 body must not leak internal IP: {body:?}"
            );
        }

        // Plain HTTP GET proxy request (even authenticated) is refused with 403.
        let mut s = TcpStream::connect(proxy.local_addr()).await.unwrap();
        let plain_req = format!(
            "GET http://169.254.169.254/latest/meta-data HTTP/1.1\r\nHost: 169.254.169.254\r\nProxy-Authorization: {}\r\n\r\n",
            proxy.auth_header()
        );
        s.write_all(plain_req.as_bytes()).await.unwrap();
        let mut buf = [0u8; 256];
        let n = s.read(&mut buf).await.unwrap();
        let resp = String::from_utf8_lossy(&buf[..n]);
        assert!(resp.starts_with("HTTP/1.1 403 Forbidden"), "{resp:?}");

        assert_eq!(
            accepted.load(Ordering::SeqCst),
            0,
            "blocked target must never be dialed"
        );
        sink_task.abort();
    }

    #[tokio::test]
    async fn proxy_blocks_dns_rebinding_after_initial_public_validation() {
        let sink = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let sink_port = sink.local_addr().unwrap().port();
        let accepted = Arc::new(AtomicUsize::new(0));
        let accepted_c = Arc::clone(&accepted);
        let sink_task = tokio::spawn(async move {
            while sink.accept().await.is_ok() {
                accepted_c.fetch_add(1, Ordering::SeqCst);
            }
        });

        // Simulated DNS rebinding: 1st lookup (admission check) returns public IP;
        // 2nd lookup (CONNECT inside proxy) rebinds to loopback 127.0.0.1!
        let call_count = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&call_count);
        let resolver: ResolverFn = Arc::new(move |_host, port| {
            let n = counter.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if n == 0 {
                    Ok(vec![SocketAddr::new(
                        IpAddr::V4(Ipv4Addr::new(140, 82, 112, 3)),
                        port,
                    )])
                } else {
                    Ok(vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)])
                }
            })
        });

        let policy = EgressPolicy::restricted_default();
        validate_https_url_with_resolver("https://rebind.evil.test/o/r.git", &policy, &resolver)
            .await
            .expect("first lookup returns public IP");

        let proxy = EgressProxy::start_with_resolver(policy, resolver)
            .await
            .unwrap();
        let (head, mut stream) = send_connect(
            &proxy,
            &format!("rebind.evil.test:{sink_port}"),
            Some(proxy.auth_header()),
        )
        .await;
        assert!(
            head.starts_with("HTTP/1.1 403 Forbidden"),
            "DNS rebinding must be blocked at CONNECT: {head:?}"
        );
        let mut body = String::new();
        let _ = stream.read_to_string(&mut body).await;
        assert!(
            !body.contains("127.0.0.1"),
            "403 body must not leak resolved IP: {body:?}"
        );
        assert_eq!(accepted.load(Ordering::SeqCst), 0);
        sink_task.abort();
    }

    #[tokio::test]
    async fn proxy_allows_allowlisted_host_and_cidr_while_still_blocking_metadata() {
        let echo = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let echo_addr = echo.local_addr().unwrap();
        let echo_task = tokio::spawn(async move {
            if let Ok((mut s, _)) = echo.accept().await {
                let mut b = [0u8; 32];
                if let Ok(n) = s.read(&mut b).await {
                    let _ = s.write_all(&b[..n]).await;
                }
            }
        });

        let resolver: ResolverFn = Arc::new(move |host, port| {
            Box::pin(async move {
                match host.as_str() {
                    "ghe.corp.internal" => Ok(vec![SocketAddr::new(echo_addr.ip(), port)]),
                    "imds.corp.internal" => Ok(vec![SocketAddr::new(
                        IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254)),
                        port,
                    )]),
                    _ => Err(io::Error::new(io::ErrorKind::NotFound, "nxdomain")),
                }
            })
        });

        let allow = EgressAllowlist::parse(Some(&format!(
            "ghe.corp.internal:{},imds.corp.internal,169.254.0.0/16",
            echo_addr.port()
        )))
        .unwrap();
        let proxy = EgressProxy::start_with_resolver(
            EgressPolicy::restricted_with_allowlist(allow),
            resolver,
        )
        .await
        .unwrap();

        // Wrong port on allowlisted host:port is refused.
        let (wrong_port, _) =
            send_connect(&proxy, "ghe.corp.internal:443", Some(proxy.auth_header())).await;
        assert!(
            wrong_port.starts_with("HTTP/1.1 403 Forbidden"),
            "wrong port must be blocked: {wrong_port:?}"
        );

        // Exact allow-listed host:port tunnels cleanly end-to-end.
        let (head, mut stream) = send_connect(
            &proxy,
            &format!("ghe.corp.internal:{}", echo_addr.port()),
            Some(proxy.auth_header()),
        )
        .await;
        assert!(
            head.starts_with("HTTP/1.1 200 Connection Established"),
            "{head:?}"
        );
        stream.write_all(b"hello-ghe").await.unwrap();
        let mut reply = [0u8; 9];
        stream.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"hello-ghe");

        // Even though `imds.corp.internal` and `169.254.0.0/16` are in the allowlist,
        // cloud metadata 169.254.169.254 is STILL unconditionally blocked!
        let (meta_head, _) =
            send_connect(&proxy, "imds.corp.internal:443", Some(proxy.auth_header())).await;
        assert!(
            meta_head.starts_with("HTTP/1.1 403 Forbidden"),
            "cloud metadata must remain blocked: {meta_head:?}"
        );
        echo_task.abort();
    }

    #[tokio::test]
    async fn proxy_enforces_concurrency_cap_and_aborts_active_tunnels_on_drop() {
        let sink = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let sink_addr = sink.local_addr().unwrap();
        let _sink_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((s, _)) = sink.accept().await {
                held.push(s);
            }
        });

        let allow = EgressAllowlist::parse(Some("127.0.0.1")).unwrap();
        let proxy = EgressProxy::start_with_options(
            EgressPolicy::restricted_with_allowlist(allow),
            system_resolver(),
            1,
        )
        .await
        .unwrap();
        let auth = proxy.auth_header().to_owned();
        let target = format!("127.0.0.1:{}", sink_addr.port());

        // First tunnel fills the concurrency limit of 1.
        let (h1, mut active_tunnel) = send_connect(&proxy, &target, Some(&auth)).await;
        assert!(
            h1.starts_with("HTTP/1.1 200 Connection Established"),
            "{h1:?}"
        );

        // Second concurrent connection gets 503 Service Unavailable.
        let (h2, _) = send_connect(&proxy, &target, Some(&auth)).await;
        assert!(
            h2.starts_with("HTTP/1.1 503 Service Unavailable"),
            "expected 503 at concurrency cap, got {h2:?}"
        );

        // Dropping the proxy immediately terminates the active tunnel.
        drop(proxy);
        let mut buf = [0u8; 16];
        let read_res = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            active_tunnel.read(&mut buf),
        )
        .await
        .expect("active tunnel must close promptly on proxy Drop");
        assert!(
            matches!(read_res, Ok(0) | Err(_)),
            "expected EOF/error on dropped proxy tunnel, got {read_res:?}"
        );
    }

    #[tokio::test]
    async fn non_canonical_ipv4_literals_are_blocked_by_url_validation() {
        let policy = EgressPolicy::restricted_default();
        let noop: ResolverFn = Arc::new(|_, _| {
            Box::pin(async { Err(io::Error::new(io::ErrorKind::NotFound, "unused")) })
        });
        // Decimal, hex, octal, and shorthand IPv4 encodings of 127.0.0.1 and 169.254.169.254.
        for raw in [
            "https://2130706433/o/r.git",
            "https://0x7f000001/o/r.git",
            "https://0177.0.0.1/o/r.git",
            "https://127.1/o/r.git",
            "https://2852039166/latest/meta-data",
            "https://0xa9fea9fe/latest/meta-data",
        ] {
            let err = validate_https_url_with_resolver(raw, &policy, &noop)
                .await
                .expect_err(&format!("{raw} must be blocked"));
            assert!(
                matches!(err, EgressUrlError::Blocked(_)),
                "{raw}: expected Blocked, got {err:?}"
            );
        }
    }
}
