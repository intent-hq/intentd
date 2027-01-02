//! Full-duplex multiplexed JSON-RPC 2.0 client for `intentd`.
//!
//! Supports:
//! - Local Unix domain sockets (Unix) and named pipes (Windows).
//! - Remote pinned-TLS `WebSockets` (`wss://<host>:<port>/ws`) with Bearer auth.
//! - Tailcat-tunneled WSS (`tailcat <tc-address> <port>` pipe client).
//! - Saved host resolution via the local daemon's `savedHosts.exportSecrets`.
//! - Dev-only plaintext `WebSockets` (`ws://<host>:<port>/ws`).
//!
//! Outgoing RPC requests and incoming server pushes (`subscription.push` and
//! `events.event`) run concurrently over one connection. Early push frames that
//! arrive before the caller finishes claiming a newly created `subscriptionId`
//! are buffered so seq-0 snapshots are never dropped.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use futures_util::{SinkExt as _, StreamExt as _};
use intent_node_link::{CertificatePin, ExecutorToken, NodeEndpoint, TailcatRoute, WssRpcClient};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;

use crate::connection::{ConnectionTarget, RemoteWssTarget};

/// Default timeout for a single daemon JSON-RPC request.
pub const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(60);

/// Total wait budget when `intentd` answers `client.hello` with `-32012`
/// (`daemon-not-ready`, `retryable: true`) during startup indexing.
const STARTUP_RETRY_BUDGET: Duration = Duration::from_secs(20);

/// JSON-RPC error code returned by `intentd` while still starting up.
const DAEMON_NOT_READY_CODE: i64 = -32012;

/// Maximum number of buffered push frames retained per unclaimed subscription.
const MAX_EARLY_FRAMES_PER_SUB: usize = 256;

/// A JSON-RPC error returned by `intentd`.
#[derive(Debug, Clone)]
pub struct DaemonRpcError {
    pub code: i64,
    pub message: String,
    pub data: Option<Value>,
}

impl std::fmt::Display for DaemonRpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "intentd RPC error {}: {}", self.code, self.message)
    }
}

impl std::error::Error for DaemonRpcError {}

struct PendingSubscriptions {
    active: HashMap<String, mpsc::UnboundedSender<Value>>,
    early: HashMap<String, VecDeque<Value>>,
}

impl PendingSubscriptions {
    fn new() -> Self {
        Self {
            active: HashMap::new(),
            early: HashMap::new(),
        }
    }

    fn dispatch(&mut self, sub_id: &str, frame: Value) {
        if let Some(tx) = self.active.get(sub_id) {
            if tx.send(frame).is_err() {
                self.active.remove(sub_id);
            }
            return;
        }
        let queue = self.early.entry(sub_id.to_owned()).or_default();
        if queue.len() >= MAX_EARLY_FRAMES_PER_SUB {
            queue.pop_front();
        }
        queue.push_back(frame);
    }

    fn claim(&mut self, sub_id: &str) -> mpsc::UnboundedReceiver<Value> {
        let (tx, rx) = mpsc::unbounded_channel();
        if let Some(early) = self.early.remove(sub_id) {
            for frame in early {
                let _ = tx.send(frame);
            }
        }
        self.active.insert(sub_id.to_owned(), tx);
        rx
    }

    fn remove(&mut self, sub_id: &str) {
        self.active.remove(sub_id);
        self.early.remove(sub_id);
    }
}

struct DaemonInner {
    outbound: mpsc::UnboundedSender<String>,
    next_id: AtomicU64,
    pending: Mutex<HashMap<u64, oneshot::Sender<Result<Value, DaemonRpcError>>>>,
    subscriptions: Mutex<PendingSubscriptions>,
}

impl DaemonInner {
    fn lock_pending(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<u64, oneshot::Sender<Result<Value, DaemonRpcError>>>>
    {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn lock_subscriptions(&self) -> std::sync::MutexGuard<'_, PendingSubscriptions> {
        self.subscriptions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Active subscription handle that receives `subscription.push` or `events.event`
/// frames from `intentd`.
pub struct DaemonSubscription {
    pub id: String,
    pub frames: mpsc::UnboundedReceiver<Value>,
}

/// Multiplexed async JSON-RPC client connected to one `intentd` instance.
#[derive(Clone)]
pub struct DaemonClient {
    inner: Arc<DaemonInner>,
    server_capabilities: Arc<Value>,
    server_version: Option<String>,
}

impl DaemonClient {
    /// Connect to `target` and complete the `client.hello` handshake.
    ///
    /// Automatically retries with fresh connections when `intentd` replies
    /// with `-32012` (`daemon-not-ready`, `retryable: true`) during daemon
    /// startup.
    ///
    /// # Errors
    ///
    /// Returns an error if the transport cannot connect, TLS pin/auth fails,
    /// saved host lookup fails, or `client.hello` fails.
    pub async fn connect(target: &ConnectionTarget) -> Result<Self> {
        let deadline = tokio::time::Instant::now() + STARTUP_RETRY_BUDGET;
        loop {
            match Self::connect_once(target).await {
                Ok(client) => return Ok(client),
                Err(err) => {
                    let retry_ms = retryable_not_ready_ms(&err);
                    let Some(wait_ms) = retry_ms else {
                        return Err(err);
                    };
                    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                    if remaining.is_zero() {
                        return Err(err);
                    }
                    let sleep_for = Duration::from_millis(wait_ms.clamp(100, 2000)).min(remaining);
                    tracing::debug!(
                        wait_ms = sleep_for.as_millis(),
                        "intentd not ready yet (-32012); retrying connect"
                    );
                    tokio::time::sleep(sleep_for).await;
                }
            }
        }
    }

    async fn connect_once(target: &ConnectionTarget) -> Result<Self> {
        match target {
            ConnectionTarget::Local { socket_path } => Self::connect_local(socket_path).await,
            ConnectionTarget::RemoteWss(remote) => Self::connect_remote_wss(remote).await,
            ConnectionTarget::SavedHost {
                local_socket,
                selector,
                tailcat_bin,
            } => {
                let remote =
                    resolve_saved_host(local_socket, selector, tailcat_bin.clone()).await?;
                Self::connect_remote_wss(&remote).await
            }
            ConnectionTarget::InsecureWs { url } => Self::connect_insecure_ws(url).await,
        }
    }

    /// Server capabilities advertised by `client.hello`.
    #[must_use]
    pub fn server_capabilities(&self) -> &Value {
        &self.server_capabilities
    }

    /// Whether the daemon advertised integer capability `name == 1`.
    #[must_use]
    pub fn has_capability(&self, name: &str) -> bool {
        self.server_capabilities.get(name).and_then(Value::as_u64) == Some(1)
    }

    /// Daemon version reported by `client.hello`, if present.
    #[must_use]
    pub fn server_version(&self) -> Option<&str> {
        self.server_version.as_deref()
    }

    /// Send one JSON-RPC request with the default timeout and return its `result`.
    ///
    /// # Errors
    ///
    /// Returns an error on transport failure, timeout, or JSON-RPC error reply.
    pub async fn call(&self, method: &str, params: Value) -> Result<Value> {
        self.call_with_timeout(method, params, DEFAULT_RPC_TIMEOUT)
            .await
    }

    /// Send one JSON-RPC request with an explicit timeout and return its `result`.
    ///
    /// # Errors
    ///
    /// Returns an error on transport failure, timeout, or JSON-RPC error reply.
    pub async fn call_with_timeout(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value> {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let request = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        let encoded = serde_json::to_string(&request)
            .with_context(|| format!("failed to serialize {method} request"))?;

        let (tx, rx) = oneshot::channel();
        self.inner.lock_pending().insert(id, tx);

        if self.inner.outbound.send(encoded).is_err() {
            self.inner.lock_pending().remove(&id);
            bail!("intentd connection closed before sending {method}");
        }

        let reply = match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => bail!("intentd connection closed while waiting for {method}"),
            Err(_) => {
                self.inner.lock_pending().remove(&id);
                bail!(
                    "intentd RPC {method} timed out after {}s",
                    timeout.as_secs()
                );
            }
        };

        reply.map_err(anyhow::Error::from)
    }

    /// Subscribe to an agent's structured live transcript (`chat.subscribe`).
    ///
    /// # Errors
    ///
    /// Returns an error if `chat.subscribe` fails or omits `subscriptionId`.
    pub async fn subscribe_chat(
        &self,
        agent_id: &str,
        workspace_id: &str,
        limit: u32,
    ) -> Result<DaemonSubscription> {
        let result = self
            .call(
                "chat.subscribe",
                json!({
                    "agentId": agent_id,
                    "workspaceId": workspace_id,
                    "limit": limit,
                    "deltaEncoding": "incremental",
                }),
            )
            .await?;
        let sub_id = result["subscriptionId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow::anyhow!("chat.subscribe did not return subscriptionId"))?
            .to_owned();
        let frames = self.inner.lock_subscriptions().claim(&sub_id);
        Ok(DaemonSubscription { id: sub_id, frames })
    }

    /// Cancel a `chat.subscribe` subscription cleanly.
    pub async fn unsubscribe_chat(&self, subscription_id: &str, workspace_id: &str) {
        self.inner.lock_subscriptions().remove(subscription_id);
        let _ = self
            .call(
                "chat.unsubscribe",
                json!({
                    "subscriptionId": subscription_id,
                    "workspaceId": workspace_id,
                }),
            )
            .await;
    }

    /// Subscribe to daemon events (`events.subscribe`).
    ///
    /// # Errors
    ///
    /// Returns an error if `events.subscribe` fails or omits `subscriptionId`.
    pub async fn subscribe_events(
        &self,
        event_types: &[&str],
        workspace_id: Option<&str>,
    ) -> Result<DaemonSubscription> {
        let mut params = json!({ "eventTypes": event_types });
        if let Some(ws) = workspace_id {
            params["workspaceId"] = json!(ws);
        }
        let result = self.call("events.subscribe", params).await?;
        let sub_id = result["subscriptionId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow::anyhow!("events.subscribe did not return subscriptionId"))?
            .to_owned();
        let frames = self.inner.lock_subscriptions().claim(&sub_id);
        Ok(DaemonSubscription { id: sub_id, frames })
    }

    /// Cancel an `events.subscribe` subscription cleanly.
    pub async fn unsubscribe_events(&self, subscription_id: &str, workspace_id: Option<&str>) {
        self.inner.lock_subscriptions().remove(subscription_id);
        let mut params = json!({ "subscriptionId": subscription_id });
        if let Some(ws) = workspace_id {
            params["workspaceId"] = json!(ws);
        }
        let _ = self.call("events.unsubscribe", params).await;
    }

    async fn connect_local(socket_path: &Path) -> Result<Self> {
        let (out_tx, in_rx) = open_local_channels(socket_path).await?;
        Self::from_channels(out_tx, in_rx).await
    }

    async fn connect_remote_wss(target: &RemoteWssTarget) -> Result<Self> {
        let pin = CertificatePin::parse(&target.fingerprint)
            .map_err(|e| anyhow::anyhow!("invalid certificate fingerprint: {e}"))?;
        let token = ExecutorToken::new(target.token.clone())
            .map_err(|e| anyhow::anyhow!("invalid bearer token: {e}"))?;
        let mut last_error = None;

        for host in &target.hosts {
            let formatted_host = if host.contains(':') && !host.starts_with('[') {
                format!("[{host}]")
            } else {
                host.clone()
            };
            let url = format!("wss://{formatted_host}:{}", target.port);
            let endpoint = NodeEndpoint::direct(url, pin, token.clone());
            match WssRpcClient::connect(&endpoint).await {
                Ok(client) => {
                    let (out_tx, in_rx) = client.into_text_channels();
                    return Self::from_channels(out_tx, in_rx).await;
                }
                Err(err) => {
                    tracing::debug!(
                        host = %host,
                        port = target.port,
                        error = %err,
                        "direct WSS dial failed"
                    );
                    last_error = Some(format!("{host}:{}: {err}", target.port));
                }
            }
        }

        if let Some(tc_address) = &target.tailcat_address {
            let endpoint = NodeEndpoint::via_tailcat(
                TailcatRoute {
                    bin: target.tailcat_bin.clone(),
                    address: tc_address.clone(),
                },
                target.port,
                pin,
                token,
            );
            match WssRpcClient::connect(&endpoint).await {
                Ok(client) => {
                    let (out_tx, in_rx) = client.into_text_channels();
                    return Self::from_channels(out_tx, in_rx).await;
                }
                Err(err) => {
                    tracing::debug!(
                        tc = %tc_address,
                        port = target.port,
                        error = %err,
                        "tailcat WSS dial failed"
                    );
                    last_error = Some(format!("tailcat({tc_address}): {err}"));
                }
            }
        }

        bail!(
            "could not connect to intentd \"{}\": {}",
            target.label,
            last_error.unwrap_or_else(|| "no reachable route".to_owned())
        )
    }

    async fn connect_insecure_ws(url: &str) -> Result<Self> {
        let (mut socket, _) = tokio_tungstenite::connect_async(url)
            .await
            .with_context(|| format!("failed to connect to {url}"))?;
        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
        let (in_tx, in_rx) = mpsc::unbounded_channel::<String>();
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
        Self::from_channels(out_tx, in_rx).await
    }

    async fn from_channels(
        outbound: mpsc::UnboundedSender<String>,
        mut inbound: mpsc::UnboundedReceiver<String>,
    ) -> Result<Self> {
        let inner = Arc::new(DaemonInner {
            outbound,
            next_id: AtomicU64::new(1),
            pending: Mutex::new(HashMap::new()),
            subscriptions: Mutex::new(PendingSubscriptions::new()),
        });

        let reader_inner = Arc::clone(&inner);
        tokio::spawn(async move {
            while let Some(raw) = inbound.recv().await {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(frame) = serde_json::from_str::<Value>(trimmed) else {
                    tracing::warn!("ignoring malformed JSON-RPC frame from intentd");
                    continue;
                };
                if let Some(id) = frame.get("id").and_then(Value::as_u64) {
                    let waiter = reader_inner.lock_pending().remove(&id);
                    if let Some(tx) = waiter {
                        let outcome = if let Some(err) = frame.get("error") {
                            Err(DaemonRpcError {
                                code: err["code"].as_i64().unwrap_or(-32603),
                                message: err["message"]
                                    .as_str()
                                    .unwrap_or("unknown daemon error")
                                    .to_owned(),
                                data: err.get("data").cloned(),
                            })
                        } else {
                            Ok(frame.get("result").cloned().unwrap_or(Value::Null))
                        };
                        let _ = tx.send(outcome);
                    }
                    continue;
                }

                if let Some(sub_id) = frame
                    .get("params")
                    .and_then(|p| p.get("subscriptionId"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                {
                    reader_inner.lock_subscriptions().dispatch(&sub_id, frame);
                }
            }

            let pending = std::mem::take(&mut *reader_inner.lock_pending());
            for (_, tx) in pending {
                let _ = tx.send(Err(DaemonRpcError {
                    code: -32000,
                    message: "intentd connection closed".to_owned(),
                    data: None,
                }));
            }
            let mut subs = reader_inner.lock_subscriptions();
            subs.active.clear();
            subs.early.clear();
        });

        let mut client = Self {
            inner,
            server_capabilities: Arc::new(json!({})),
            server_version: None,
        };

        let hello = client
            .call(
                "client.hello",
                json!({
                    "clientName": "intentd-acp",
                    "clientVersion": env!("CARGO_PKG_VERSION"),
                    "protocolVersion": intent_transport::PROTOCOL_VERSION,
                }),
            )
            .await
            .context("client.hello handshake with intentd failed")?;

        client.server_capabilities = Arc::new(
            hello
                .pointer("/server/capabilities")
                .cloned()
                .unwrap_or_else(|| json!({})),
        );
        client.server_version = hello
            .pointer("/server/version")
            .and_then(Value::as_str)
            .map(str::to_owned);

        Ok(client)
    }
}

fn retryable_not_ready_ms(err: &anyhow::Error) -> Option<u64> {
    let rpc = err
        .chain()
        .find_map(|e| e.downcast_ref::<DaemonRpcError>())?;
    if rpc.code != DAEMON_NOT_READY_CODE {
        return None;
    }
    let data = rpc.data.as_ref()?;
    if data["retryable"].as_bool() != Some(true) {
        return None;
    }
    Some(data["retryAfterMs"].as_u64().unwrap_or(500))
}

async fn resolve_saved_host(
    local_socket: &Path,
    selector: &str,
    tailcat_bin: PathBuf,
) -> Result<RemoteWssTarget> {
    let local = DaemonClient::connect_local(local_socket)
        .await
        .with_context(|| {
            format!(
                "cannot connect to local intentd at {} to resolve saved host \"{selector}\"",
                local_socket.display()
            )
        })?;
    let exported = local.call("savedHosts.exportSecrets", json!({})).await?;
    let hosts_arr = exported
        .get("hosts")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            anyhow::anyhow!("savedHosts.exportSecrets returned an unexpected payload")
        })?;

    let needle = selector.trim();
    let Some(row) = hosts_arr.iter().find(|row| {
        row["id"].as_str() == Some(needle)
            || row["label"]
                .as_str()
                .is_some_and(|l| l.eq_ignore_ascii_case(needle))
    }) else {
        bail!(
            "no saved host matches \"{needle}\"; run `intentd machines list` to see saved hosts or pass --pair-uri"
        );
    };

    let mut hosts: Vec<String> = row["hosts"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    if let Some(primary) = row["host"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !hosts.iter().any(|h| h.eq_ignore_ascii_case(primary)) {
            hosts.insert(0, primary.to_owned());
        }
    }
    let port = row["port"]
        .as_u64()
        .and_then(|p| u16::try_from(p).ok())
        .filter(|p| *p > 0)
        .ok_or_else(|| anyhow::anyhow!("saved host \"{needle}\" has no valid port"))?;
    let fingerprint = row["fingerprint"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow::anyhow!("saved host \"{needle}\" has no certificate fingerprint"))?
        .to_owned();
    let token = row["token"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow::anyhow!("saved host \"{needle}\" has no stored bearer token"))?
        .to_owned();
    let tailcat_address = row["tcAddress"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    if hosts.is_empty() && tailcat_address.is_none() {
        bail!("saved host \"{needle}\" has neither host nor tailcat route");
    }

    Ok(RemoteWssTarget {
        label: row["label"].as_str().unwrap_or(needle).to_owned(),
        hosts,
        port,
        fingerprint,
        token,
        tailcat_address,
        tailcat_bin,
    })
}

fn spawn_line_stream<S>(
    stream: S,
) -> (
    mpsc::UnboundedSender<String>,
    mpsc::UnboundedReceiver<String>,
)
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let (read_half, mut write_half) = tokio::io::split(stream);
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
    let (in_tx, in_rx) = mpsc::unbounded_channel::<String>();

    tokio::spawn(async move {
        while let Some(mut line) = out_rx.recv().await {
            if !line.ends_with('\n') {
                line.push('\n');
            }
            if write_half.write_all(line.as_bytes()).await.is_err() {
                break;
            }
            if write_half.flush().await.is_err() {
                break;
            }
        }
    });

    tokio::spawn(async move {
        let mut reader = BufReader::new(read_half);
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    if in_tx.send(line.clone()).is_err() {
                        break;
                    }
                }
            }
        }
    });

    (out_tx, in_rx)
}

#[cfg(unix)]
async fn open_local_channels(
    socket_path: &Path,
) -> Result<(
    mpsc::UnboundedSender<String>,
    mpsc::UnboundedReceiver<String>,
)> {
    let stream = tokio::net::UnixStream::connect(socket_path)
        .await
        .with_context(|| format!("cannot connect to intentd at {}", socket_path.display()))?;
    Ok(spawn_line_stream(stream))
}

#[cfg(windows)]
async fn open_local_channels(
    socket_path: &Path,
) -> Result<(
    mpsc::UnboundedSender<String>,
    mpsc::UnboundedReceiver<String>,
)> {
    use tokio::net::windows::named_pipe::ClientOptions;

    const ERROR_PIPE_BUSY: i32 = 231;

    let pipe = intent_transport::pipe_name_for_socket_path(socket_path).map_err(|e| {
        anyhow::anyhow!("cannot derive pipe name for {}: {e}", socket_path.display())
    })?;
    let mut attempts = 0u32;
    let stream = loop {
        match ClientOptions::new().open(&pipe) {
            Ok(s) => break s,
            Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY) && attempts < 10 => {
                attempts += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => bail!(
                "cannot connect to intentd at {pipe} (socket {}): {e}",
                socket_path.display()
            ),
        }
    };
    Ok(spawn_line_stream(stream))
}

#[cfg(not(any(unix, windows)))]
async fn open_local_channels(
    _socket_path: &Path,
) -> Result<(
    mpsc::UnboundedSender<String>,
    mpsc::UnboundedReceiver<String>,
)> {
    bail!("local IPC transport is not supported on this platform")
}
