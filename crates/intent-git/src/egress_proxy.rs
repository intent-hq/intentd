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
use tokio::task::JoinHandle;

const MAX_CONNECT_HEAD_BYTES: usize = 16 * 1024;
const CONNECT_HEAD_TIMEOUT: Duration = Duration::from_secs(10);
const UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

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
                let lookup_addrs = resolver(unbracketed.clone(), port).await.map_err(|_| {
                    EgressUrlError::DnsResolution(format!("host `{unbracketed}` does not resolve"))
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
            .check_ip(Some(&host_label), addr.ip())
            .map_err(EgressUrlError::Blocked)?;
    }
    Ok(addrs)
}

/// Ephemeral loopback HTTP `CONNECT` proxy enforcing [`EgressPolicy`] for a
/// single `git` operation (or short-lived scope). Aborts its accept loop on
/// drop.
pub struct EgressProxy {
    addr: SocketAddr,
    task: JoinHandle<()>,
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
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = listener.local_addr()?;
        let policy = Arc::new(policy);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _peer)) = listener.accept().await else {
                    break;
                };
                let policy = Arc::clone(&policy);
                let resolver = Arc::clone(&resolver);
                tokio::spawn(async move {
                    handle_client(stream, policy, resolver).await;
                });
            }
        });
        Ok(Self { addr, task })
    }

    /// Loopback socket address of the running proxy.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Proxy URL suitable for git `-c http.proxy=...`.
    #[must_use]
    pub fn proxy_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Configure a `tokio::process::Command` running `git` to route all HTTPS
    /// traffic through this proxy with redirects disabled, non-HTTPS protocols
    /// blocked, and ambient proxy environment variables cleared.
    pub fn configure_tokio_command(&self, cmd: &mut tokio::process::Command) {
        for var in AMBIENT_PROXY_ENV_VARS {
            cmd.env_remove(var);
        }
        cmd.args([
            "-c",
            "protocol.allow=never",
            "-c",
            "protocol.https.allow=always",
            "-c",
            "http.followRedirects=false",
        ])
        .arg("-c")
        .arg(format!("http.proxy={}", self.proxy_url()));
    }

    /// Configure a `std::process::Command` running `git` to route all HTTPS
    /// traffic through this proxy with redirects disabled, non-HTTPS protocols
    /// blocked, and ambient proxy environment variables cleared.
    pub fn configure_std_command(&self, cmd: &mut std::process::Command) {
        for var in AMBIENT_PROXY_ENV_VARS {
            cmd.env_remove(var);
        }
        cmd.args([
            "-c",
            "protocol.allow=never",
            "-c",
            "protocol.https.allow=always",
            "-c",
            "http.followRedirects=false",
        ])
        .arg("-c")
        .arg(format!("http.proxy={}", self.proxy_url()));
    }
}

impl Drop for EgressProxy {
    fn drop(&mut self) {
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

async fn handle_client(mut client: TcpStream, policy: Arc<EgressPolicy>, resolver: ResolverFn) {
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
    let Some(request_line) = head_str.lines().next() else {
        write_http_error(&mut client, 400, "Bad Request", "empty request").await;
        return;
    };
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
        match resolver(host.clone(), port).await {
            Ok(list) if !list.is_empty() => list,
            _ => {
                write_http_error(&mut client, 502, "Bad Gateway", "DNS resolution failed").await;
                return;
            }
        }
    };

    for addr in &addrs {
        if let Err(reason) = policy.check_ip(Some(&host), addr.ip()) {
            tracing::warn!(
                host = %host,
                ip = %addr.ip(),
                %reason,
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

    let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use intent_core::egress::EgressAllowlist;

    use super::*;

    async fn send_connect(proxy_addr: SocketAddr, authority: &str) -> (String, TcpStream) {
        let mut s = TcpStream::connect(proxy_addr).await.unwrap();
        let req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n\r\n");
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
            let (head, _) = send_connect(proxy.local_addr(), &target).await;
            assert!(
                head.starts_with("HTTP/1.1 403 Forbidden"),
                "{target}: expected 403, got {head:?}"
            );
        }

        // Plain HTTP GET proxy request is also refused.
        let mut s = TcpStream::connect(proxy.local_addr()).await.unwrap();
        s.write_all(b"GET http://169.254.169.254/latest/meta-data HTTP/1.1\r\nHost: 169.254.169.254\r\n\r\n")
            .await
            .unwrap();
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
        // Admission check sees the initial public IP and passes.
        validate_https_url_with_resolver("https://rebind.evil.test/o/r.git", &policy, &resolver)
            .await
            .expect("first lookup returns public IP");

        // When git connects through EgressProxy, DNS rebinds to 127.0.0.1 -> blocked!
        let proxy = EgressProxy::start_with_resolver(policy, resolver)
            .await
            .unwrap();
        let (head, _) =
            send_connect(proxy.local_addr(), &format!("rebind.evil.test:{sink_port}")).await;
        assert!(
            head.starts_with("HTTP/1.1 403 Forbidden"),
            "DNS rebinding must be blocked at CONNECT: {head:?}"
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

        let allow =
            EgressAllowlist::parse(Some("ghe.corp.internal,imds.corp.internal,169.254.0.0/16"))
                .unwrap();
        let proxy = EgressProxy::start_with_resolver(
            EgressPolicy::restricted_with_allowlist(allow),
            resolver,
        )
        .await
        .unwrap();

        // Allow-listed private GHE tunnels cleanly end-to-end.
        let (head, mut stream) = send_connect(
            proxy.local_addr(),
            &format!("ghe.corp.internal:{}", echo_addr.port()),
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
        let (meta_head, _) = send_connect(proxy.local_addr(), "imds.corp.internal:443").await;
        assert!(
            meta_head.starts_with("HTTP/1.1 403 Forbidden"),
            "cloud metadata must remain blocked: {meta_head:?}"
        );
        echo_task.abort();
    }
}
