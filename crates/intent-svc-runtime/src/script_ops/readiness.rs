//! Service readiness contracts (`scriptReadiness: 1`, intent-hq/intent#4256).
//!
//! A service may carry one contract: a loopback `healthUrl` that must answer
//! 2xx, or a literal `readyPattern` in its output. Readiness is a latch per
//! process attempt and is never persisted. The published `ready` /
//! `readiness` fields are derived from the process status and the current
//! attempt's [`AttemptCheck`] at read-out, so every status transition resets
//! them without its own bookkeeping.
//!
//! HTTP checks are a hand-written HTTP/1.1 GET over a TCP connection pinned
//! to a loopback address: no DNS, no proxy, no redirects, a 2 s deadline, a
//! 16 KiB header limit, and the body is never collected.

use std::fmt::Write as _;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use intent_core::{
    Error, Result, Script, ScriptMode, ScriptReadiness, ScriptReadinessState, ScriptRuntimeState,
    ScriptStatus,
};
use intent_pty::PtyId;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub(crate) const HEALTH_URL_MAX_BYTES: usize = 2048;
pub(crate) const READY_PATTERN_MAX_BYTES: usize = 1024;
/// Total deadline of one HTTP attempt: connect, TLS and headers.
pub(crate) const PROBE_DEADLINE: Duration = Duration::from_millis(2000);
/// Least time between the end of one HTTP attempt and the next.
pub(crate) const PROBE_GAP: Duration = Duration::from_millis(1000);
/// How often a relative `healthUrl` looks again for a detected URL.
pub(crate) const URL_WAIT_POLL: Duration = Duration::from_millis(250);
const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_ACTIVE_PROBES: usize = 8;
/// Longest ANSI control sequence the matcher skips; longer ones are dropped
/// and the bytes after the limit read as text.
const ANSI_MAX_BYTES: usize = 4096;
/// Text bytes collected before an intermediate scan.
const SCAN_BATCH: usize = 4096;

pub(crate) const HTTP_STATUS: &str = "http-status";
pub(crate) const TIMEOUT: &str = "timeout";
pub(crate) const CONNECTION_FAILED: &str = "connection-failed";
pub(crate) const TLS_FAILED: &str = "tls-failed";
pub(crate) const UNSAFE_URL: &str = "unsafe-url";
pub(crate) const OUTPUT_GAP: &str = "output-gap";

/// Check results of one process attempt (`attempt` is its PTY).
#[derive(Debug, Clone, Default)]
pub(crate) struct AttemptCheck {
    pub(crate) attempt: Option<PtyId>,
    pub(crate) ready: bool,
    pub(crate) checked_at: Option<String>,
    pub(crate) last_status: Option<u16>,
    pub(crate) last_error: Option<&'static str>,
}

/// One check result to record for an attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CheckResult {
    /// A completed HTTP attempt (`error` is `None` on 2xx).
    Http {
        status: Option<u16>,
        error: Option<&'static str>,
    },
    /// The resolved URL is not a loopback HTTP(S) URL; no request was made.
    Unsafe,
    /// The pattern matched.
    Matched,
    /// Output was lost before the matcher saw it.
    OutputGap,
}

impl AttemptCheck {
    /// Apply `result`; returns whether the attempt became ready.
    pub(crate) fn apply(&mut self, result: &CheckResult, now: String) -> bool {
        if self.ready {
            return false;
        }
        match result {
            CheckResult::Http { status, error } => {
                self.checked_at = Some(now);
                self.last_status = *status;
                self.last_error = *error;
                self.ready = error.is_none();
            }
            CheckResult::Unsafe => self.last_error = Some(UNSAFE_URL),
            CheckResult::Matched => {
                self.checked_at = Some(now);
                self.last_error = None;
                self.ready = true;
            }
            CheckResult::OutputGap => self.last_error = Some(OUTPUT_GAP),
        }
        self.ready
    }
}

/// Whether `def` carries a readiness contract.
pub(crate) fn has_contract(def: &Script) -> bool {
    def.mode == ScriptMode::Service && (def.health_url.is_some() || def.ready_pattern.is_some())
}

/// Set `state.ready` / `state.readiness` from the process status and the
/// check record of the current attempt (`pty`). Scripts without a contract
/// carry neither field.
pub(crate) fn project(
    def: &Script,
    pty: Option<PtyId>,
    check: &AttemptCheck,
    state: &mut ScriptRuntimeState,
) {
    if !has_contract(def) {
        state.ready = None;
        state.readiness = None;
        return;
    }
    let pending = ScriptReadiness {
        state: ScriptReadinessState::Pending,
        ..ScriptReadiness::default()
    };
    let readiness = match state.status {
        ScriptStatus::Idle | ScriptStatus::Exited => ScriptReadiness::default(),
        ScriptStatus::Starting | ScriptStatus::Restarting => pending,
        ScriptStatus::Running if check.attempt.is_some() && check.attempt == pty => {
            ScriptReadiness {
                state: if check.ready {
                    ScriptReadinessState::Ready
                } else {
                    ScriptReadinessState::Pending
                },
                checked_at: check.checked_at.clone(),
                last_status: check.last_status,
                last_error: check.last_error.map(str::to_owned),
            }
        }
        ScriptStatus::Running => pending,
    };
    state.ready = Some(readiness.state == ScriptReadinessState::Ready);
    state.readiness = Some(readiness);
}

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidParams(format!("script.create: {}", message.into()))
}

/// Characters no health URL may carry: controls, space, backslash and `#`.
fn has_bad_url_chars(url: &str) -> bool {
    url.bytes()
        .any(|b| b <= 0x20 || b == 0x7f || b == b'\\' || b == b'#')
}

/// Create-time check of a `healthUrl`.
pub(crate) fn validate_health_url(url: &str) -> Result<()> {
    if url.is_empty() {
        return Err(invalid("`healthUrl` must not be empty"));
    }
    if url.len() > HEALTH_URL_MAX_BYTES {
        return Err(invalid(format!(
            "`healthUrl` is {} bytes; the limit is {HEALTH_URL_MAX_BYTES} bytes (UTF-8)",
            url.len()
        )));
    }
    if has_bad_url_chars(url) {
        return Err(invalid(
            "`healthUrl` must not contain spaces, control characters, backslashes or a fragment",
        ));
    }
    if url.starts_with("//") {
        return Err(invalid("`healthUrl` path must not start with `//`"));
    }
    if url.starts_with('/') {
        return Ok(());
    }
    parse_absolute(url).map(|_| ()).ok_or_else(|| {
        invalid(
            "`healthUrl` must be an http(s) URL on localhost, 127.0.0.0/8 or [::1] without \
             credentials, or a path starting with `/`",
        )
    })
}

/// Create-time check of a `readyPattern`.
pub(crate) fn validate_ready_pattern(pattern: &str) -> Result<()> {
    if pattern.is_empty() {
        return Err(invalid("`readyPattern` must not be empty"));
    }
    if pattern.len() > READY_PATTERN_MAX_BYTES {
        return Err(invalid(format!(
            "`readyPattern` is {} bytes; the limit is {READY_PATTERN_MAX_BYTES} bytes (UTF-8)",
            pattern.len()
        )));
    }
    if pattern.chars().any(char::is_control) {
        return Err(invalid(
            "`readyPattern` must not contain line breaks or control characters",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Host {
    Localhost,
    Ip(IpAddr),
}

/// A loopback HTTP(S) request target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Target {
    tls: bool,
    host: Host,
    port: u16,
    /// Path and query, starting with `/`.
    path: String,
}

/// What a `healthUrl` resolves to for one attempt.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Resolved {
    /// A relative path before URL detection: no request yet.
    Wait,
    Unsafe,
    Target(Target),
}

fn strip_prefix_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    let head = s.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix)
        .then(|| &s[prefix.len()..])
}

/// Parse an absolute loopback HTTP(S) URL. Anything else — other schemes,
/// credentials, DNS names, non-loopback or mapped addresses — is `None`.
fn parse_absolute(url: &str) -> Option<Target> {
    if has_bad_url_chars(url) {
        return None;
    }
    let (tls, rest) = if let Some(rest) = strip_prefix_ci(url, "http://") {
        (false, rest)
    } else {
        (true, strip_prefix_ci(url, "https://")?)
    };
    let end = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(end);
    if authority.is_empty() || authority.contains('@') {
        return None;
    }
    let (host, port) = split_host_port(authority)?;
    let port = match port {
        None => {
            if tls {
                443
            } else {
                80
            }
        }
        Some(p) if !p.is_empty() && p.len() <= 5 && p.bytes().all(|b| b.is_ascii_digit()) => {
            p.parse::<u16>().ok().filter(|&p| p != 0)?
        }
        Some(_) => return None,
    };
    let path = if tail.is_empty() {
        "/".to_owned()
    } else if tail.starts_with('?') {
        format!("/{tail}")
    } else {
        tail.to_owned()
    };
    Some(Target {
        tls,
        host,
        port,
        path,
    })
}

fn split_host_port(authority: &str) -> Option<(Host, Option<&str>)> {
    if let Some(rest) = authority.strip_prefix('[') {
        let close = rest.find(']')?;
        let ip: Ipv6Addr = rest[..close].parse().ok()?;
        if ip != Ipv6Addr::LOCALHOST {
            return None;
        }
        let after = &rest[close + 1..];
        let port = if after.is_empty() {
            None
        } else {
            Some(after.strip_prefix(':')?)
        };
        return Some((Host::Ip(IpAddr::V6(ip)), port));
    }
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (authority, None),
    };
    if host.eq_ignore_ascii_case("localhost") {
        return Some((Host::Localhost, port));
    }
    let ip: Ipv4Addr = host.parse().ok()?;
    (ip.octets()[0] == 127).then_some((Host::Ip(IpAddr::V4(ip)), port))
}

/// Resolve `health_url` for an attempt whose detected URL is `detected`.
/// A path resolves against the detected URL's origin.
pub(crate) fn resolve(health_url: &str, detected: Option<&str>) -> Resolved {
    if !health_url.starts_with('/') {
        return parse_absolute(health_url).map_or(Resolved::Unsafe, Resolved::Target);
    }
    if health_url.starts_with("//") || has_bad_url_chars(health_url) {
        return Resolved::Unsafe;
    }
    let Some(detected) = detected else {
        return Resolved::Wait;
    };
    match parse_absolute(detected) {
        Some(origin) => Resolved::Target(Target {
            path: health_url.to_owned(),
            ..origin
        }),
        None => Resolved::Unsafe,
    }
}

impl Target {
    fn addrs(&self) -> Vec<SocketAddr> {
        match self.host {
            Host::Localhost => vec![
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), self.port),
                SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), self.port),
            ],
            Host::Ip(ip) => vec![SocketAddr::new(ip, self.port)],
        }
    }

    fn request(&self) -> Vec<u8> {
        let host = match self.host {
            Host::Localhost => format!("localhost:{}", self.port),
            Host::Ip(IpAddr::V4(ip)) => format!("{ip}:{}", self.port),
            Host::Ip(IpAddr::V6(ip)) => format!("[{ip}]:{}", self.port),
        };
        let mut path = String::with_capacity(self.path.len());
        for b in self.path.bytes() {
            if b.is_ascii() {
                path.push(char::from(b));
            } else {
                let _ = write!(path, "%{b:02X}");
            }
        }
        format!(
            "GET {path} HTTP/1.1\r\nHost: {host}\r\nUser-Agent: intentd-readiness\r\n\
             Accept: */*\r\nConnection: close\r\n\r\n"
        )
        .into_bytes()
    }

    fn server_name(&self) -> rustls_pki_types::ServerName<'static> {
        match self.host {
            Host::Localhost => rustls_pki_types::ServerName::DnsName(
                rustls_pki_types::DnsName::try_from("localhost")
                    .expect("localhost is a DNS name")
                    .to_owned(),
            ),
            Host::Ip(ip) => rustls_pki_types::ServerName::IpAddress(ip.into()),
        }
    }
}

/// The daemon-wide slots for HTTP attempts. Tokio's semaphore is FIFO, so
/// waiting services are served in arrival order.
pub(crate) fn probe_slots() -> Arc<tokio::sync::Semaphore> {
    static SLOTS: OnceLock<Arc<tokio::sync::Semaphore>> = OnceLock::new();
    SLOTS
        .get_or_init(|| Arc::new(tokio::sync::Semaphore::new(MAX_ACTIVE_PROBES)))
        .clone()
}

fn tls_connector() -> tokio_rustls::TlsConnector {
    static CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    let config = CONFIG.get_or_init(|| {
        let mut roots = rustls::RootCertStore::empty();
        for cert in rustls_native_certs::load_native_certs().certs {
            let _ = roots.add(cert);
        }
        #[expect(
            deprecated,
            reason = "ring is pinned because aws-lc-sys needs NASM and breaks Windows GNU cross lint"
        )]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        Arc::new(
            rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .expect("ring supports the default TLS versions")
                .with_root_certificates(roots)
                .with_no_client_auth(),
        )
    });
    tokio_rustls::TlsConnector::from(config.clone())
}

/// One HTTP attempt within [`PROBE_DEADLINE`].
pub(crate) async fn probe(target: &Target) -> CheckResult {
    tokio::time::timeout(PROBE_DEADLINE, attempt(target))
        .await
        .unwrap_or(CheckResult::Http {
            status: None,
            error: Some(TIMEOUT),
        })
}

fn failed(code: &'static str) -> CheckResult {
    CheckResult::Http {
        status: None,
        error: Some(code),
    }
}

async fn attempt(target: &Target) -> CheckResult {
    let mut stream = None;
    for addr in target.addrs() {
        if let Ok(tcp) = tokio::net::TcpStream::connect(addr).await {
            stream = Some(tcp);
            break;
        }
    }
    let Some(tcp) = stream else {
        return failed(CONNECTION_FAILED);
    };
    let _ = tcp.set_nodelay(true);
    let request = target.request();
    if target.tls {
        match tls_connector().connect(target.server_name(), tcp).await {
            Ok(tls) => exchange(tls, &request).await,
            Err(_) => failed(TLS_FAILED),
        }
    } else {
        exchange(tcp, &request).await
    }
}

/// Send `request` and read only the response head; the body is dropped
/// with the connection.
async fn exchange<S: AsyncRead + AsyncWrite + Unpin>(mut stream: S, request: &[u8]) -> CheckResult {
    if stream.write_all(request).await.is_err() || stream.flush().await.is_err() {
        return failed(CONNECTION_FAILED);
    }
    let mut head = Vec::with_capacity(1024);
    let mut chunk = [0u8; 4096];
    loop {
        let n = match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => return failed(CONNECTION_FAILED),
            Ok(n) => n,
        };
        let from = head.len().saturating_sub(3);
        head.extend_from_slice(&chunk[..n]);
        if let Some(pos) = find(&head[from..], b"\r\n\r\n") {
            if from + pos + 4 > MAX_HEADER_BYTES {
                return failed(CONNECTION_FAILED);
            }
            return parse_status(&head);
        }
        if head.len() > MAX_HEADER_BYTES {
            return failed(CONNECTION_FAILED);
        }
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn parse_status(head: &[u8]) -> CheckResult {
    let line_end = find(head, b"\r\n").unwrap_or(head.len());
    let line = &head[..line_end];
    let status = line
        .strip_prefix(b"HTTP/1.")
        .filter(|rest| rest.len() >= 5 && rest[1] == b' ')
        .and_then(|rest| std::str::from_utf8(&rest[2..5]).ok())
        .filter(|code| code.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|code| code.parse::<u16>().ok())
        .filter(|code| (100..=599).contains(code));
    match status {
        Some(code) if (200..=299).contains(&code) => CheckResult::Http {
            status: Some(code),
            error: None,
        },
        Some(code) => CheckResult::Http {
            status: Some(code),
            error: Some(HTTP_STATUS),
        },
        None => failed(CONNECTION_FAILED),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ansi {
    Ground,
    Esc,
    /// `ESC [` … final byte.
    Csi,
    /// OSC/DCS/SOS/PM/APC string, ended by BEL or `ESC \`.
    Str,
    StrEsc,
    /// `ESC` intermediate bytes … final byte.
    EscInter,
}

/// Incremental literal matcher over one attempt's PTY output: ANSI control
/// sequences are skipped (also when split across chunks), CR and LF end a
/// line, and at most `pattern.len() - 1` text bytes are kept between scans.
pub(crate) struct ReadyMatcher {
    pattern: Vec<u8>,
    line: Vec<u8>,
    ansi: Ansi,
    ansi_len: usize,
}

impl ReadyMatcher {
    pub(crate) fn new(pattern: &str) -> Self {
        Self {
            pattern: pattern.as_bytes().to_vec(),
            line: Vec::new(),
            ansi: Ansi::Ground,
            ansi_len: 0,
        }
    }

    /// Forget partial matches and decoder state (lost output).
    pub(crate) fn reset(&mut self) {
        self.line.clear();
        self.ansi = Ansi::Ground;
        self.ansi_len = 0;
    }

    /// Feed output bytes; `true` once the pattern matched.
    pub(crate) fn feed(&mut self, bytes: &[u8]) -> bool {
        let mut i = 0;
        while i < bytes.len() {
            let b = bytes[i];
            if self.ansi != Ansi::Ground {
                self.ansi_len += 1;
                if self.ansi_len > ANSI_MAX_BYTES {
                    self.ansi = Ansi::Ground;
                }
            }
            match self.ansi {
                Ansi::Ground => match b {
                    0x1b => {
                        self.ansi = Ansi::Esc;
                        self.ansi_len = 0;
                    }
                    b'\r' | b'\n' => {
                        if self.scan() {
                            return true;
                        }
                        self.line.clear();
                    }
                    _ => {
                        self.line.push(b);
                        if self.line.len() >= SCAN_BATCH + self.pattern.len() && self.scan() {
                            return true;
                        }
                    }
                },
                Ansi::Esc => match b {
                    b'[' => self.ansi = Ansi::Csi,
                    b']' | b'P' | b'X' | b'^' | b'_' => self.ansi = Ansi::Str,
                    0x20..=0x2f => self.ansi = Ansi::EscInter,
                    0x00..=0x1f => {
                        self.ansi = Ansi::Ground;
                        continue;
                    }
                    _ => self.ansi = Ansi::Ground,
                },
                Ansi::Csi => match b {
                    0x40..=0x7e => self.ansi = Ansi::Ground,
                    0x20..=0x3f => {}
                    _ => {
                        self.ansi = Ansi::Ground;
                        continue;
                    }
                },
                Ansi::Str => match b {
                    0x07 => self.ansi = Ansi::Ground,
                    0x1b => self.ansi = Ansi::StrEsc,
                    _ => {}
                },
                Ansi::StrEsc => {
                    if b == b'\\' {
                        self.ansi = Ansi::Ground;
                    } else {
                        self.ansi = Ansi::Esc;
                        continue;
                    }
                }
                Ansi::EscInter => match b {
                    0x20..=0x2f => {}
                    0x30..=0x7e => self.ansi = Ansi::Ground,
                    _ => {
                        self.ansi = Ansi::Ground;
                        continue;
                    }
                },
            }
            i += 1;
        }
        self.scan()
    }

    /// Search the collected text, then keep only the tail a later match
    /// could still start in.
    fn scan(&mut self) -> bool {
        let m = self.pattern.len();
        if self.line.len() >= m && find(&self.line, &self.pattern).is_some() {
            return true;
        }
        let keep = m.saturating_sub(1);
        if self.line.len() > keep {
            self.line.drain(..self.line.len() - keep);
        }
        false
    }
}

#[cfg(test)]
#[path = "readiness_tests.rs"]
mod tests;
