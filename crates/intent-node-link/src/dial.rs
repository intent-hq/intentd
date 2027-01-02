//! Head side: dial a configured node.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::{self, http, Message};
use tokio_tungstenite::WebSocketStream;

use intent_core::link_traffic::{LinkTap, TrafficDirection};
use intent_core::node_link::{
    ensure_protocol, LeaseBinding, LinkFrame, LinkHello, LinkWelcome, NODE_LINK_PROTOCOLS,
};
use intent_core::{Error, Result};

use super::link::Tuning;
use super::pin::{self, CertificatePin, PIN_MISMATCH};
use super::{
    codes, ExecutorToken, GitConnection, LinkEvents, NodeLink, GIT_PATH, LINK_PATH, MEDIA_PATH,
};

/// Bound on connecting, the TLS and WebSocket handshakes and the bind
/// exchange.
pub(super) const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Headers naming the binding a git connection belongs to.
pub(super) const HEADER_HEAD: &str = "x-intent-head-id";
pub(super) const HEADER_NODE: &str = "x-intent-node-id";
pub(super) const HEADER_LEASE: &str = "x-intent-lease-id";
pub(super) const HEADER_GENERATION: &str = "x-intent-generation";

/// Headers naming the target home and file for `/node/media` (PROTOCOL §1.5).
pub const HEADER_HOME_ID: &str = "x-intent-home-id";
pub const HEADER_MEDIA_PATH: &str = "x-intent-path";
pub const HEADER_MEDIA_GIT_ROOT: &str = "x-intent-git-root";

/// Outcome of dialing an executor's binary HTTP `Range` endpoint (`/node/media`).
pub struct DialedMediaResponse {
    pub status: u16,
    pub mime_type: String,
    pub total_size: u64,
    pub content_length: u64,
    pub etag: String,
    pub body: Option<Box<dyn tokio::io::AsyncRead + Unpin + Send>>,
}

impl std::fmt::Debug for DialedMediaResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DialedMediaResponse")
            .field("status", &self.status)
            .field("mime_type", &self.mime_type)
            .field("total_size", &self.total_size)
            .field("content_length", &self.content_length)
            .field("etag", &self.etag)
            .field("has_body", &self.body.is_some())
            .finish()
    }
}

/// Failure dialing `/node/media` on a remote executor.
#[derive(Debug)]
pub enum NodeMediaError {
    /// Executor returned `404` on `/node/media` (older executor — caller falls
    /// back to `homeCall("file.readChunk")`) or missing resource.
    NotFound,
    /// Executor returned `415 Unsupported Media Type`.
    UnsupportedMediaType,
    /// Executor returned `416 Range Not Satisfiable`.
    RangeNotSatisfiable { total_size: Option<u64> },
    /// Executor returned `413 Payload Too Large`.
    PayloadTooLarge,
    /// Transport, TLS pin, auth, or protocol failure.
    Transport(Error),
}

/// How head reaches one node: its `wss://host:port` base URL, the pinned
/// certificate and the lease token. `Debug` never shows the token.
///
/// With `tailcat` set the TCP hop is replaced by a tailcat pipe client
/// (`tailcat <address> <port>`, the port taken from `url`); the TLS pin and
/// the token work exactly as on a direct route.
#[derive(Debug, Clone)]
pub struct NodeEndpoint {
    pub url: String,
    pub pin: CertificatePin,
    pub token: ExecutorToken,
    pub tailcat: Option<TailcatRoute>,
    /// Records the link's frames, handshake included, while the daemon's
    /// link traffic capture is on.
    pub tap: Option<LinkTap>,
}

/// A tailcat route to a machine: the sitter-shipped tailcat binary run in
/// pipe-client mode, one child per connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TailcatRoute {
    /// The tailcat binary.
    pub bin: std::path::PathBuf,
    /// The machine's `tc...` address.
    pub address: String,
}

impl NodeEndpoint {
    /// A direct route to `wss://host:port`.
    #[must_use]
    pub fn direct(url: impl Into<String>, pin: CertificatePin, token: ExecutorToken) -> Self {
        Self {
            url: url.into(),
            pin,
            token,
            tailcat: None,
            tap: None,
        }
    }

    /// A tailcat route to the machine's listener `port` at `address`.
    #[must_use]
    pub fn via_tailcat(
        route: TailcatRoute,
        port: u16,
        pin: CertificatePin,
        token: ExecutorToken,
    ) -> Self {
        Self {
            url: format!("wss://localhost:{port}"),
            pin,
            token,
            tailcat: Some(route),
            tap: None,
        }
    }

    /// This endpoint with `tap` recording its link's frames.
    #[must_use]
    pub fn with_tap(mut self, tap: Option<LinkTap>) -> Self {
        self.tap = tap;
        self
    }
}

/// A link head dialed, with the node's welcome.
#[derive(Debug)]
pub struct DialedLink {
    pub link: NodeLink,
    pub events: LinkEvents,
    pub welcome: LinkWelcome,
}

type Socket = WebSocketStream<TlsStream<DialStream>>;

/// Dial `endpoint`'s `/ws` JSON-RPC WebSocket endpoint with pinned TLS and
/// bearer token auth (direct host or Tailcat pipe client).
pub struct WssRpcClient {
    socket: Socket,
    next_id: u64,
}

impl WssRpcClient {
    /// Connect to `endpoint`'s `/ws` endpoint.
    ///
    /// # Errors
    ///
    /// Link/TLS/auth errors if the endpoint cannot be reached or rejects the token.
    pub async fn connect(endpoint: &NodeEndpoint) -> Result<Self> {
        let socket =
            tokio::time::timeout(HANDSHAKE_TIMEOUT, connect_with(endpoint, "/ws", &[], true))
                .await
                .map_err(|_| super::unavailable())??;
        Ok(Self { socket, next_id: 1 })
    }

    /// Send one JSON-RPC request and await its matching response.
    ///
    /// # Errors
    ///
    /// Transport, timeout, or JSON-RPC errors.
    pub async fn call(
        &mut self,
        method: &str,
        params: serde_json::Value,
        timeout: Duration,
    ) -> Result<serde_json::Value> {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1).max(1);
        let req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        let text = serde_json::to_string(&req)
            .map_err(|e| Error::Internal(format!("encode rpc request: {e}")))?;
        self.socket
            .send(Message::Text(text.into()))
            .await
            .map_err(|_| super::unavailable())?;
        tokio::time::timeout(timeout, async {
            loop {
                match self.socket.next().await {
                    Some(Ok(Message::Text(body))) => {
                        let parsed: serde_json::Value = serde_json::from_str(&body)
                            .map_err(|e| Error::Internal(format!("invalid rpc response: {e}")))?;
                        if parsed.get("id").and_then(serde_json::Value::as_u64) == Some(id) {
                            return Ok(parsed);
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        let _ = self.socket.send(Message::Pong(payload)).await;
                    }
                    Some(Ok(Message::Pong(_) | Message::Binary(_) | Message::Frame(_))) => {}
                    Some(Ok(Message::Close(_)) | Err(_)) | None => {
                        return Err(super::unavailable());
                    }
                }
            }
        })
        .await
        .map_err(|_| Error::Internal(format!("{}: request timed out", codes::TIMEOUT)))?
    }

    /// Split into a full-duplex pair of async channels carrying JSON-RPC text
    /// frames over the established `/ws` connection.
    ///
    /// A background driver forwards outbound text frames, answers incoming
    /// WebSocket pings automatically, and emits each inbound text frame until
    /// the peer closes or the outbound sender drops.
    #[must_use]
    pub fn into_text_channels(
        self,
    ) -> (
        tokio::sync::mpsc::UnboundedSender<String>,
        tokio::sync::mpsc::UnboundedReceiver<String>,
    ) {
        let (out_tx, mut out_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let (in_tx, in_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let mut socket = self.socket;
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    outbound = out_rx.recv() => {
                        let Some(text) = outbound else {
                            let _ = socket.close(None).await;
                            break;
                        };
                        if socket.send(Message::Text(text.into())).await.is_err() {
                            break;
                        }
                    }
                    inbound = socket.next() => {
                        match inbound {
                            Some(Ok(Message::Text(body))) => {
                                if in_tx.send(body.to_string()).is_err() {
                                    break;
                                }
                            }
                            Some(Ok(Message::Ping(payload))) => {
                                if socket.send(Message::Pong(payload)).await.is_err() {
                                    break;
                                }
                            }
                            Some(Ok(Message::Pong(_) | Message::Binary(_) | Message::Frame(_))) => {}
                            Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                        }
                    }
                }
            }
        });
        (out_tx, in_rx)
    }
}

/// Dial the control/journal/RPC connection and bind with `hello`. Head must
/// have durably advanced `hello.binding.generation` before calling, and
/// uses a new generation for every dial.
///
/// # Errors
///
/// A link error whose code says why: unreachable, certificate mismatch,
/// unauthorized, stale generation, other head, wrong node or version
/// mismatch.
pub async fn dial_link(endpoint: &NodeEndpoint, hello: LinkHello) -> Result<DialedLink> {
    dial_link_with(endpoint, hello, Tuning::default()).await
}

/// [`dial_link`] with `tuning`.
///
/// # Errors
///
/// As [`dial_link`].
#[doc(hidden)]
pub async fn dial_link_with(
    endpoint: &NodeEndpoint,
    hello: LinkHello,
    tuning: Tuning,
) -> Result<DialedLink> {
    let binding = hello.binding.clone();
    let tap = endpoint.tap.as_ref();
    let (socket, welcome) = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        let mut socket = connect(endpoint, LINK_PATH, &[]).await?;
        let frame = LinkFrame::Hello(hello);
        let bytes = frame.encode()?;
        if let Some(tap) = tap {
            tap.observe(TrafficDirection::Out, &frame, bytes.len());
        }
        socket
            .send(Message::Binary(bytes.into()))
            .await
            .map_err(|_| super::unavailable())?;
        let welcome = read_welcome(&mut socket, &binding).await?;
        if let Some(tap) = tap.filter(|tap| tap.is_active()) {
            let frame = LinkFrame::Welcome(welcome.clone());
            let bytes = frame.encode().map_or(0, |bytes| bytes.len());
            tap.observe(TrafficDirection::In, &frame, bytes);
        }
        Ok::<_, Error>((socket, welcome))
    })
    .await
    .map_err(|_| super::unavailable())??;
    let (link, events) = NodeLink::start_with(
        socket,
        binding,
        tuning,
        false,
        endpoint.tap.clone(),
        welcome.protocol,
    );
    Ok(DialedLink {
        link,
        events,
        welcome,
    })
}

/// Dial the git connection for `binding`, which must be the node's current
/// binding.
///
/// # Errors
///
/// As [`dial_link`]; `node-link-stale` when the binding is not current.
pub async fn dial_git(endpoint: &NodeEndpoint, binding: &LeaseBinding) -> Result<GitConnection> {
    let generation = binding.generation.0.to_string();
    let headers = [
        (HEADER_HEAD, binding.head_id.as_str()),
        (HEADER_NODE, binding.node_id.as_str()),
        (HEADER_LEASE, binding.lease_id.as_str()),
        (HEADER_GENERATION, generation.as_str()),
    ];
    let socket = tokio::time::timeout(HANDSHAKE_TIMEOUT, connect(endpoint, GIT_PATH, &headers))
        .await
        .map_err(|_| super::unavailable())??;
    Ok(GitConnection::start(socket, binding.clone(), None))
}

/// Dial `/node/media` over pinned TLS (or tailcat) to stream a workspace home
/// file as raw HTTP `Range` bytes without base64 inflation (PROTOCOL §1.5).
///
/// # Errors
///
/// Returns [`NodeMediaError::NotFound`] when the executor lacks `/node/media`
/// (older executor) or does not hold the requested file, or a typed status /
/// transport error.
pub async fn dial_media_http(
    endpoint: &NodeEndpoint,
    method: &str,
    home_id: &str,
    rel_path: &str,
    git_root_rel: Option<&str>,
    range_header: Option<&str>,
    if_range: Option<&str>,
) -> std::result::Result<DialedMediaResponse, NodeMediaError> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let (host, port) = parse_endpoint_host_port(endpoint).map_err(NodeMediaError::Transport)?;
    let mut tls = tokio::time::timeout(HANDSHAKE_TIMEOUT, connect_tls(endpoint, &host, port))
        .await
        .map_err(|_| NodeMediaError::Transport(super::unavailable()))?
        .map_err(NodeMediaError::Transport)?;

    let encoded_path = percent_encode_header(rel_path);
    let mut req = format!(
        "{method} {MEDIA_PATH} HTTP/1.1\r\nHost: {host}:{port}\r\nAuthorization: Bearer {}\r\n{HEADER_HOME_ID}: {home_id}\r\n{HEADER_MEDIA_PATH}: {encoded_path}\r\nConnection: close\r\n",
        endpoint.token.expose()
    );
    if let Some(root) = git_root_rel {
        let encoded_root = percent_encode_header(root);
        let _ = write!(req, "{HEADER_MEDIA_GIT_ROOT}: {encoded_root}\r\n");
    }
    if let Some(range) = range_header {
        let _ = write!(req, "Range: {range}\r\n");
    }
    if let Some(ir) = if_range {
        let _ = write!(req, "If-Range: {ir}\r\n");
    }
    req.push_str("\r\n");

    tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        tls.write_all(req.as_bytes()).await?;
        tls.flush().await
    })
    .await
    .map_err(|_| NodeMediaError::Transport(super::unavailable()))?
    .map_err(|_| NodeMediaError::Transport(super::unavailable()))?;

    // Read HTTP response head up to `\r\n\r\n` (capped at 16 KiB).
    let mut head_buf = Vec::with_capacity(1024);
    let mut byte = [0u8; 1];
    tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        loop {
            let n = tls.read(&mut byte).await?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "eof before media response head",
                ));
            }
            head_buf.push(byte[0]);
            if head_buf.ends_with(b"\r\n\r\n") {
                return Ok(());
            }
            if head_buf.len() > 16 * 1024 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "media response head too large",
                ));
            }
        }
    })
    .await
    .map_err(|_| NodeMediaError::Transport(super::unavailable()))?
    .map_err(|_| NodeMediaError::Transport(super::unavailable()))?;

    let head_str = std::str::from_utf8(&head_buf)
        .map_err(|_| NodeMediaError::Transport(super::protocol("invalid media response head")))?;
    let mut lines = head_str.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| NodeMediaError::Transport(super::protocol("empty media response")))?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| NodeMediaError::Transport(super::protocol("invalid media status line")))?;

    let mut mime_type = String::new();
    let mut content_length: Option<u64> = None;
    let mut content_range: Option<String> = None;
    let mut etag = String::new();
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((name, val)) = line.split_once(':') {
            let val = val.trim();
            if name.eq_ignore_ascii_case("content-type") {
                val.clone_into(&mut mime_type);
            } else if name.eq_ignore_ascii_case("content-length") {
                content_length = val.parse().ok();
            } else if name.eq_ignore_ascii_case("content-range") {
                content_range = Some(val.to_owned());
            } else if name.eq_ignore_ascii_case("etag") {
                val.clone_into(&mut etag);
            }
        }
    }

    match status {
        200 | 206 => {
            let cl = content_length.unwrap_or(0);
            let total_size = content_range
                .as_deref()
                .and_then(parse_content_range_total)
                .unwrap_or(cl);
            let body = if method.eq_ignore_ascii_case("HEAD") || cl == 0 {
                None
            } else {
                Some(Box::new(tls) as Box<dyn tokio::io::AsyncRead + Unpin + Send>)
            };
            Ok(DialedMediaResponse {
                status,
                mime_type,
                total_size,
                content_length: cl,
                etag,
                body,
            })
        }
        404 => Err(NodeMediaError::NotFound),
        413 => Err(NodeMediaError::PayloadTooLarge),
        415 => Err(NodeMediaError::UnsupportedMediaType),
        416 => Err(NodeMediaError::RangeNotSatisfiable {
            total_size: content_range.as_deref().and_then(parse_content_range_total),
        }),
        401 | 403 => Err(NodeMediaError::Transport(Error::Forbidden(format!(
            "{}: the node rejected the media request",
            codes::UNAUTHORIZED
        )))),
        _ => Err(NodeMediaError::Transport(super::unavailable())),
    }
}

fn parse_content_range_total(header: &str) -> Option<u64> {
    let (_, total) = header.rsplit_once('/')?;
    total.trim().parse().ok()
}

fn percent_encode_header(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.as_bytes() {
        let safe = byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~' | b'/');
        if safe {
            out.push(*byte as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

fn parse_endpoint_host_port(endpoint: &NodeEndpoint) -> Result<(String, u16)> {
    let base = endpoint.url.trim_end_matches('/');
    let request = format!("{base}{LINK_PATH}")
        .into_client_request()
        .map_err(|_| super::config("node endpoint must be wss://host:port"))?;
    let uri = request.uri();
    if uri.scheme_str() != Some("wss")
        || uri.authority().is_none_or(|a| a.as_str().contains('@'))
        || uri.query().is_some()
    {
        return Err(super::config("node endpoint must be wss://host:port"));
    }
    let host = uri
        .host()
        .ok_or_else(|| super::config("node endpoint must be wss://host:port"))?
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();
    let port = uri.port_u16().unwrap_or(443);
    Ok((host, port))
}

async fn connect_tls(
    endpoint: &NodeEndpoint,
    host: &str,
    port: u16,
) -> Result<TlsStream<DialStream>> {
    let server_name = rustls_pki_types::ServerName::try_from(host.to_owned())
        .map_err(|_| super::config("node endpoint host is invalid"))?;
    let tls = TlsConnector::from(Arc::new(pin::client_config(endpoint.pin)?));
    let transport = match &endpoint.tailcat {
        None => {
            let tcp = TcpStream::connect((host, port))
                .await
                .map_err(|_| super::unavailable())?;
            let _ = tcp.set_nodelay(true);
            DialStream::Tcp(tcp)
        }
        Some(route) => DialStream::tailcat(route, port)?,
    };
    tls.connect(server_name, transport)
        .await
        .map_err(|e| tls_error(&e))
}

/// Read the node's welcome for `binding` from `socket`.
///
/// # Errors
///
/// A link error when the node closes, rejects the binding or breaks the
/// protocol.
#[doc(hidden)]
pub async fn read_welcome<S>(
    socket: &mut WebSocketStream<S>,
    binding: &LeaseBinding,
) -> Result<LinkWelcome>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    loop {
        match socket.next().await {
            Some(Ok(Message::Binary(bytes))) => {
                let Ok(LinkFrame::Welcome(welcome)) = LinkFrame::decode(&bytes) else {
                    return Err(super::protocol("expected welcome"));
                };
                ensure_protocol(welcome.protocol)?;
                if welcome.node_id != binding.node_id {
                    return Err(Error::InvalidParams(format!(
                        "{}: the node answered with a different node id",
                        codes::WRONG_NODE
                    )));
                }
                return Ok(welcome);
            }
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
            Some(Ok(Message::Close(Some(frame)))) => return Err(decode_rejection(&frame.reason)),
            _ => return Err(super::unavailable()),
        }
    }
}

/// Turn a node's close reason into a link error. Only known codes are
/// recognized, and only a generation number is taken from the text, so a
/// peer cannot inject arbitrary text into head's errors.
#[doc(hidden)]
#[must_use]
pub fn decode_rejection(reason: &str) -> Error {
    let (code, detail) = reason.split_once(':').unwrap_or((reason, ""));
    let number = || {
        let digits: String = detail.chars().filter(char::is_ascii_digit).collect();
        digits.parse::<u64>().ok()
    };
    match code {
        codes::STALE => match number() {
            Some(current) => Error::InvalidParams(format!(
                "{}: the node is bound at generation {current}",
                codes::STALE
            )),
            None => Error::InvalidParams(format!("{}: generation is not newer", codes::STALE)),
        },
        codes::OTHER_HEAD => Error::InvalidParams(format!(
            "{}: the node is bound to another head; reset its binding to move it",
            codes::OTHER_HEAD
        )),
        codes::UNAUTHORIZED => Error::Forbidden(format!(
            "{}: the machine no longer accepts this credential",
            codes::UNAUTHORIZED
        )),
        codes::WRONG_NODE => Error::InvalidParams(format!(
            "{}: the endpoint serves a different node",
            codes::WRONG_NODE
        )),
        codes::VERSION_MISMATCH => match number() {
            Some(peer) => Error::InvalidParams(format!(
                "{}: node speaks {peer}, this daemon {NODE_LINK_PROTOCOLS}",
                codes::VERSION_MISMATCH
            )),
            None => Error::InvalidParams(format!(
                "{}: this daemon speaks {NODE_LINK_PROTOCOLS}",
                codes::VERSION_MISMATCH
            )),
        },
        codes::BINDING_STORE => Error::Internal(format!(
            "{}: the node cannot read or persist its binding",
            codes::BINDING_STORE
        )),
        codes::ORCHESTRATOR_MODE => Error::InvalidParams(format!(
            "{}: the machine runs as an orchestrator",
            codes::ORCHESTRATOR_MODE
        )),
        _ => super::protocol("node closed the link during the handshake"),
    }
}

/// How a claim on `/node/claim` failed: `sent` once the `claim` frame was
/// written, after which the invite may be spent.
#[derive(Debug)]
pub struct ClaimDialError {
    pub sent: bool,
    pub error: Error,
}

/// Claim a node invite on `endpoint`'s `/node/claim`: pinned TLS, the
/// upgrade (no bearer token), one `claim` frame and its reply. The pin is
/// checked before the secret is written. A `404` upgrade is
/// `node-link-version-mismatch` (the machine predates node invites).
///
/// # Errors
///
/// [`ClaimDialError`], with the link code of what failed.
pub async fn dial_claim(
    endpoint: &NodeEndpoint,
    frame: &intent_core::node_invite::ClaimFrame,
) -> std::result::Result<intent_core::node_invite::ClaimReply, ClaimDialError> {
    let unsent = |error| ClaimDialError { sent: false, error };
    let mut socket = tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        connect_with(endpoint, intent_core::node_invite::CLAIM_PATH, &[], false),
    )
    .await
    .map_err(|_| unsent(super::unavailable()))?
    .map_err(|error| match error {
        Error::NotFound(_) => unsent(Error::InvalidParams(format!(
            "{}: the machine does not serve node invites",
            codes::VERSION_MISMATCH
        ))),
        other => unsent(other),
    })?;
    let text = frame
        .encode()
        .map_err(|_| unsent(super::protocol("claim frame")))?;
    let sent = |error| ClaimDialError { sent: true, error };
    tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        socket
            .send(Message::Text(text.into()))
            .await
            .map_err(|_| sent(super::unavailable()))?;
        loop {
            match socket.next().await {
                Some(Ok(Message::Text(reply))) => {
                    return serde_json::from_str(&reply)
                        .map_err(|_| sent(super::protocol("expected a claim reply")));
                }
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                _ => return Err(sent(super::unavailable())),
            }
        }
    })
    .await
    .map_err(|_| sent(super::unavailable()))?
}

async fn connect(
    endpoint: &NodeEndpoint,
    path: &str,
    headers: &[(&'static str, &str)],
) -> Result<Socket> {
    connect_with(endpoint, path, headers, true).await
}

async fn connect_with(
    endpoint: &NodeEndpoint,
    path: &str,
    headers: &[(&'static str, &str)],
    bearer: bool,
) -> Result<Socket> {
    let base = endpoint.url.trim_end_matches('/');
    let mut request = format!("{base}{path}")
        .into_client_request()
        .map_err(|_| super::config("node endpoint must be wss://host:port"))?;
    let uri = request.uri();
    if uri.scheme_str() != Some("wss")
        || uri.authority().is_none_or(|a| a.as_str().contains('@'))
        || uri.query().is_some()
    {
        return Err(super::config("node endpoint must be wss://host:port"));
    }
    let host = uri
        .host()
        .ok_or_else(|| super::config("node endpoint must be wss://host:port"))?
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();
    let port = uri.port_u16().unwrap_or(443);
    let server_name = rustls_pki_types::ServerName::try_from(host.clone())
        .map_err(|_| super::config("node endpoint host is invalid"))?;
    let tls = TlsConnector::from(Arc::new(pin::client_config(endpoint.pin)?));

    let transport = match &endpoint.tailcat {
        None => {
            let tcp = TcpStream::connect((host.as_str(), port))
                .await
                .map_err(|_| super::unavailable())?;
            let _ = tcp.set_nodelay(true);
            DialStream::Tcp(tcp)
        }
        Some(route) => DialStream::tailcat(route, port)?,
    };
    // The pin is checked here, before any HTTP byte (and so the token) is
    // written.
    let stream = tls
        .connect(server_name, transport)
        .await
        .map_err(|e| tls_error(&e))?;

    let headers_mut = request.headers_mut();
    if bearer {
        let auth = format!("Bearer {}", endpoint.token.expose());
        headers_mut.insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_str(&auth).map_err(|_| super::config("invalid lease token"))?,
        );
    }
    for (name, value) in headers {
        headers_mut.insert(
            *name,
            http::HeaderValue::from_str(value)
                .map_err(|_| super::config("binding ids must be header-safe"))?,
        );
    }
    let (socket, _) =
        tokio_tungstenite::client_async_with_config(request, stream, Some(socket_config()))
            .await
            .map_err(|e| match &e {
                // Only the claim path is new enough for a 404 to mean "older machine".
                tungstenite::Error::Http(response)
                    if !bearer && response.status() == http::StatusCode::NOT_FOUND =>
                {
                    Error::NotFound("node path".into())
                }
                _ => upgrade_error(&e),
            })?;
    Ok(socket)
}

#[doc(hidden)]
#[must_use]
pub fn socket_config() -> tungstenite::protocol::WebSocketConfig {
    tungstenite::protocol::WebSocketConfig::default()
        .max_message_size(Some(intent_core::node_link::MAX_FRAME_BYTES))
        .max_frame_size(Some(intent_core::node_link::MAX_FRAME_BYTES))
}

fn tls_error(error: &std::io::Error) -> Error {
    let pin_mismatch = error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<rustls::Error>())
        .is_some_and(|e| matches!(e, rustls::Error::General(m) if m == PIN_MISMATCH));
    if pin_mismatch {
        Error::InvalidParams(format!(
            "{}: the node's certificate does not match the configured pin",
            codes::CERTIFICATE_MISMATCH
        ))
    } else {
        super::unavailable()
    }
}

fn upgrade_error(error: &tungstenite::Error) -> Error {
    match error {
        tungstenite::Error::Http(response) => match response.status() {
            http::StatusCode::UNAUTHORIZED => Error::Forbidden(format!(
                "{}: the node rejected the lease token",
                codes::UNAUTHORIZED
            )),
            http::StatusCode::CONFLICT => Error::InvalidParams(format!(
                "{}: the binding is no longer current on the node",
                codes::STALE
            )),
            _ => super::protocol("unexpected upgrade response"),
        },
        _ => super::unavailable(),
    }
}

/// The byte stream under TLS: a direct TCP connection or a tailcat pipe
/// client's stdio. The child is killed when the stream is dropped.
pub(super) enum DialStream {
    Tcp(TcpStream),
    Tailcat(Box<TailcatPipe>),
}

/// A tailcat pipe client's stdio; the child dies with it.
pub(super) struct TailcatPipe {
    _child: tokio::process::Child,
    stdout: tokio::process::ChildStdout,
    stdin: tokio::process::ChildStdin,
}

impl DialStream {
    fn tailcat(route: &TailcatRoute, port: u16) -> Result<Self> {
        if route.address.is_empty() || route.address.starts_with('-') {
            return Err(super::config("tailcat address is invalid"));
        }
        let mut child = tokio::process::Command::new(&route.bin)
            .arg(&route.address)
            .arg(port.to_string())
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| super::unavailable())?;
        let (Some(stdout), Some(stdin)) = (child.stdout.take(), child.stdin.take()) else {
            return Err(super::unavailable());
        };
        Ok(Self::Tailcat(Box::new(TailcatPipe {
            _child: child,
            stdout,
            stdin,
        })))
    }
}

impl tokio::io::AsyncRead for DialStream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            Self::Tailcat(pipe) => std::pin::Pin::new(&mut pipe.stdout).poll_read(cx, buf),
        }
    }
}

impl tokio::io::AsyncWrite for DialStream {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(s) => std::pin::Pin::new(s).poll_write(cx, buf),
            Self::Tailcat(pipe) => std::pin::Pin::new(&mut pipe.stdin).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => std::pin::Pin::new(s).poll_flush(cx),
            Self::Tailcat(pipe) => std::pin::Pin::new(&mut pipe.stdin).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => std::pin::Pin::new(s).poll_shutdown(cx),
            Self::Tailcat(pipe) => std::pin::Pin::new(&mut pipe.stdin).poll_shutdown(cx),
        }
    }
}
