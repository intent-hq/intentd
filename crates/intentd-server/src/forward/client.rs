//! Pooled `/internal/forward` mTLS client and [`ServerForwarder`] (replica side, P1).

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use futures_util::{SinkExt as _, StreamExt as _};
use intent_core::caller::WireCredential;
use intent_core::{BoxFuture, Caller};
use intent_transport::forward_deadline::{holder_budget, FORWARD_DEADLINE_MARGIN};
use intent_transport::http_head::{strip_host_port, HEADER_PEER_INSTANCE, HEADER_PEER_PROTOCOL};
use intent_transport::replica_resource::{extract_resource_key, ResourceKey};
use intent_transport::{
    build_internal_client_tls_config, ForwardAppAttachOutcome, ForwardAppFrameSender,
    ForwardAppSessionHandle, ForwardChannelDropGuard, ForwardChannelHandle, ForwardChannelOutcome,
    ForwardStreamHandle, ForwardStreamKind, ForwardStreamOutcome, ForwardTunnelOutcome,
    ForwardTunnelRequest, ForwardUnaryOutcome, ForwardUnaryRequest, ReplicaForwarder,
    PEER_PROTOCOL_VERSION,
};
use rustls::ClientConfig;
use rustls_pki_types::ServerName;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Semaphore};
use tokio_rustls::TlsConnector;
use tokio_tungstenite::client_async_with_config;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::http::header::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::protocol::{Message, WebSocketConfig};

use super::channel_client::{build_app_frame_envelope, ReplicaChannelTable};
use super::envelope::{
    forward_timeout_frame, holder_changed_frame, holder_unavailable_frame, server_overloaded_frame,
    ForwardChannelKey, ForwardEnvelope, ForwardKind, ForwardReply, ForwardReplyFrame,
    ForwardedCaller, ForwardedDesktopConnection, TunnelOpenRequest, MAX_PEER_FRAME_BYTES,
};
use super::resolver::ResourceHolderResolver;
use super::{
    DEFAULT_FORWARD_MAX_INFLIGHT, DEFAULT_FORWARD_TIMEOUT, DEFAULT_HOLDER_GAP_GRACE,
    DEFAULT_HOLDER_GAP_POLL, DEFAULT_PEER_HEARTBEAT_INTERVAL, DEFAULT_PEER_HEARTBEAT_TIMEOUT,
    INTERNAL_FORWARD_PATH, PEER_OUTBOUND_QUEUE_CAPACITY,
};

/// Error returned by [`PeerLinkPool::send_reverse_call`], separating
/// pre-send failures (guaranteed non-execution; caller may fall back to
/// another candidate) from post-send link drops (outcome unknown; caller must
/// NOT retry on another desktop, §13.4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReverseCallSendError {
    /// Failed before the envelope entered the peer link outbound queue:
    /// nothing was sent to the receiving process or desktop.
    NotSent(String),
    /// Peer link dropped (or call was cancelled) after the envelope was sent:
    /// the desktop may already have executed the request.
    PostSendDrop(String),
}

impl std::fmt::Display for ReverseCallSendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotSent(msg) | Self::PostSendDrop(msg) => f.write_str(msg),
        }
    }
}

/// Resolved target peer `intentd-server` for forwarding.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PeerTarget {
    pub instance_id: String,
    pub internal_addr: String,
}

/// Async lookup resolving a `tenant_id` to its live holder [`PeerTarget`].
pub type HolderLookupFn =
    Arc<dyn Fn(String) -> BoxFuture<'static, Result<Option<PeerTarget>, String>> + Send + Sync>;

/// Configuration for [`PeerLinkPool`].
#[derive(Clone)]
pub struct PeerPoolConfig {
    pub source_instance_id: String,
    pub client_tls: Arc<ClientConfig>,
    pub server_name_override: Option<String>,
    pub heartbeat_interval: Duration,
    pub heartbeat_timeout: Duration,
}

impl PeerPoolConfig {
    /// Build a [`PeerPoolConfig`] from PEM strings (server's own `urn:intent:peer:server`
    /// cert/key + cluster/peer CA).
    ///
    /// # Errors
    /// When the PEM material cannot be parsed into a rustls [`ClientConfig`].
    pub fn from_pem(
        source_instance_id: String,
        server_cert_pem: &str,
        server_key_pem: &str,
        ca_pem: &str,
        server_name_override: Option<String>,
    ) -> Result<Self, String> {
        let client_tls = build_internal_client_tls_config(server_cert_pem, server_key_pem, ca_pem)
            .map_err(|e| format!("server peer mTLS client config: {e}"))?;
        Ok(Self {
            source_instance_id,
            client_tls,
            server_name_override,
            heartbeat_interval: DEFAULT_PEER_HEARTBEAT_INTERVAL,
            heartbeat_timeout: DEFAULT_PEER_HEARTBEAT_TIMEOUT,
        })
    }
}

enum PendingOutcome {
    Reply(ForwardReply),
    ClientDropped,
}

struct PendingCall {
    tenant_id: String,
    parent_conn_id: u64,
    reply_tx: oneshot::Sender<PendingOutcome>,
}

struct PeerLink {
    tx: mpsc::Sender<ForwardEnvelope>,
    pending: Arc<Mutex<HashMap<u64, PendingCall>>>,
    /// Set (under the `pending` lock) once the peer's `Goaway` arrived: the
    /// peer reads nothing more, so no call may be registered on this link.
    goaway: Arc<AtomicBool>,
    channels: Arc<ReplicaChannelTable>,
}

struct ReverseCallGuard {
    link: Arc<PeerLink>,
    stream_id: u64,
    tenant_id: String,
    source_instance_id: String,
    sent: bool,
    armed: bool,
}

impl Drop for ReverseCallGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.link
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.stream_id);
        if self.sent {
            let cancel = ForwardEnvelope {
                tenant_id: std::mem::take(&mut self.tenant_id),
                source_instance_id: std::mem::take(&mut self.source_instance_id),
                stream_id: self.stream_id,
                parent_conn_id: 0,
                kind: ForwardKind::Cancel,
                caller: ForwardedCaller::UnauthenticatedInvite,
                client_id: None,
                device_name: None,
                hello: None,
                is_tcp: true,
                desktop: None,
                client_ip: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
                rpc_id: None,
                method: String::new(),
                params: serde_json::Value::Null,
                deadline_ms: 0,
            };
            let _ = self.link.tx.try_send(cancel);
        }
    }
}

impl PeerLink {
    fn is_closed(&self) -> bool {
        self.tx.is_closed() || self.goaway.load(Ordering::Acquire)
    }

    /// Register a call waiting for its reply on `stream_id`. Refused (nothing
    /// was sent) once the peer said `Goaway`: the caller treats the link as
    /// closed before send.
    fn register_pending(&self, stream_id: u64, call: PendingCall) -> bool {
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.goaway.load(Ordering::Acquire) {
            return false;
        }
        pending.insert(stream_id, call);
        true
    }
}

/// Apply the peer's `Goaway`: every pending call it does not name was never
/// read by the peer, so it never ran and is answered `NotHolder` (the caller
/// may retry it). A named call stays pending and is lost with the link
/// (`HolderChanged`, outcome unknown). Nothing registers on the link after.
fn apply_goaway(
    pending: &Mutex<HashMap<u64, PendingCall>>,
    goaway: &AtomicBool,
    may_have_run: &[u64],
) -> usize {
    let may_have_run: HashSet<u64> = may_have_run.iter().copied().collect();
    let never_ran: Vec<PendingCall> = {
        let mut guard = pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        goaway.store(true, Ordering::Release);
        let ids: Vec<u64> = guard
            .keys()
            .filter(|id| !may_have_run.contains(id))
            .copied()
            .collect();
        ids.into_iter().filter_map(|id| guard.remove(&id)).collect()
    };
    let refused = never_ran.len();
    for call in never_ran {
        let _ = call
            .reply_tx
            .send(PendingOutcome::Reply(ForwardReply::NotHolder));
    }
    refused
}

/// Pool of persistent `/internal/forward` mTLS WebSocket mux links keyed by
/// `(instance_id, internal_addr)`.
pub struct PeerLinkPool {
    config: PeerPoolConfig,
    links: Arc<Mutex<HashMap<PeerTarget, Arc<PeerLink>>>>,
    /// Per-target dial locks so a slow or unreachable peer never blocks dials
    /// to other healthy peers.
    connect_locks: Mutex<HashMap<PeerTarget, Arc<tokio::sync::Mutex<()>>>>,
    next_stream_id: AtomicU64,
}

impl PeerLinkPool {
    /// Create a new [`PeerLinkPool`].
    #[must_use]
    pub fn new(config: PeerPoolConfig) -> Self {
        Self {
            config,
            links: Arc::new(Mutex::new(HashMap::new())),
            connect_locks: Mutex::new(HashMap::new()),
            next_stream_id: AtomicU64::new(1),
        }
    }

    pub(crate) fn config(&self) -> &PeerPoolConfig {
        &self.config
    }

    /// The local `instance_id` advertised by this pool in `X-Intent-Peer-Instance`.
    #[must_use]
    pub fn source_instance_id(&self) -> &str {
        &self.config.source_instance_id
    }

    fn next_stream_id(&self) -> u64 {
        self.next_stream_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Send one `ForwardKind::ReverseCall` envelope to `target` over the pooled
    /// `/internal/forward` mTLS link and await its [`ForwardReply`].
    ///
    /// # Errors
    /// Returns [`ReverseCallSendError::NotSent`] when the envelope never
    /// entered the peer link (guaranteed non-execution), or
    /// [`ReverseCallSendError::PostSendDrop`] when the peer link dropped after
    /// send (outcome unknown).
    pub async fn send_reverse_call(
        &self,
        target: &PeerTarget,
        mut envelope: ForwardEnvelope,
        timeout: Duration,
    ) -> Result<ForwardReply, ReverseCallSendError> {
        let deadline = tokio::time::Instant::now() + timeout;
        let remaining_before_connect = deadline
            .checked_duration_since(tokio::time::Instant::now())
            .ok_or_else(|| {
                ReverseCallSendError::NotSent("reverse call timed out before connect".to_owned())
            })?;
        let link = tokio::time::timeout(remaining_before_connect, self.get_or_connect(target))
            .await
            .map_err(|_| {
                ReverseCallSendError::NotSent(
                    "reverse call timed out connecting to peer".to_owned(),
                )
            })?
            .inspect_err(|_| {
                self.evict(target);
            })
            .map_err(ReverseCallSendError::NotSent)?;

        let stream_id = self.next_stream_id();
        envelope.stream_id = stream_id;
        let (reply_tx, reply_rx) = oneshot::channel();
        if !link.register_pending(
            stream_id,
            PendingCall {
                tenant_id: envelope.tenant_id.clone(),
                parent_conn_id: 0,
                reply_tx,
            },
        ) {
            self.evict_if_same(target, &link);
            return Err(ReverseCallSendError::NotSent(
                "peer link closing before send".to_owned(),
            ));
        }

        let mut guard = ReverseCallGuard {
            link: link.clone(),
            stream_id,
            tenant_id: envelope.tenant_id.clone(),
            source_instance_id: self.config.source_instance_id.clone(),
            sent: false,
            armed: true,
        };

        match tokio::time::timeout_at(deadline, link.tx.send(envelope)).await {
            Ok(Ok(())) => {
                guard.sent = true;
            }
            Ok(Err(_)) => {
                self.evict_if_same(target, &link);
                return Err(ReverseCallSendError::NotSent(
                    "peer link closed before send".to_owned(),
                ));
            }
            Err(_) => {
                return Err(ReverseCallSendError::NotSent(
                    "reverse call timed out queuing on peer link".to_owned(),
                ));
            }
        }

        // Allow a small grace past the inner reverse timeout so a clean
        // `ReverseErr { timed_out: true }` reply from the replica wins over
        // an abrupt outer cancellation.
        let outer_deadline = deadline + Duration::from_secs(2);
        match tokio::time::timeout_at(outer_deadline, reply_rx).await {
            Ok(Ok(PendingOutcome::Reply(ForwardReply::NotHolder))) => {
                // The receiving process closed the link before reading the
                // call (its `Goaway` did not name it): nothing ran.
                guard.armed = false;
                self.evict_if_same(target, &link);
                Err(ReverseCallSendError::NotSent(
                    "peer link closed before the call was read".to_owned(),
                ))
            }
            Ok(Ok(PendingOutcome::Reply(reply))) => {
                guard.armed = false;
                Ok(reply)
            }
            Ok(Ok(PendingOutcome::ClientDropped)) => {
                guard.armed = false;
                Err(ReverseCallSendError::PostSendDrop(
                    "reverse call cancelled after send".to_owned(),
                ))
            }
            Ok(Err(_)) => {
                guard.armed = false;
                self.evict_if_same(target, &link);
                Err(ReverseCallSendError::PostSendDrop(
                    "peer link dropped during reverse call".to_owned(),
                ))
            }
            Err(_) => {
                // Dropping `guard` removes `stream_id` from `link.pending` and
                // sends `ForwardKind::Cancel`.
                drop(guard);
                Ok(ForwardReply::ReverseErr {
                    code: 0,
                    message: "reverse call timed out waiting for peer".to_owned(),
                    data: None,
                    timed_out: true,
                })
            }
        }
    }

    fn target_connect_lock(&self, target: &PeerTarget) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self
            .connect_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        locks
            .entry(target.clone())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// Return a live pooled link to `target`, dialing a new mTLS `/internal/forward`
    /// WebSocket if none exists (or if the previous one closed).
    async fn get_or_connect(&self, target: &PeerTarget) -> Result<Arc<PeerLink>, String> {
        if let Some(existing) = self.live_link(target) {
            return Ok(existing);
        }
        let target_lock = self.target_connect_lock(target);
        let _guard = target_lock.lock().await;
        if let Some(existing) = self.live_link(target) {
            return Ok(existing);
        }
        // Evict any stale link for the same instance_id at an old internal_addr.
        {
            let mut map = self
                .links
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            map.retain(|k, v| {
                !(v.is_closed() || k.instance_id == target.instance_id && k != target)
            });
        }
        let link = self.dial_peer(target).await?;
        self.links
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(target.clone(), link.clone());
        Ok(link)
    }

    fn live_link(&self, target: &PeerTarget) -> Option<Arc<PeerLink>> {
        let map = self
            .links
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.get(target).filter(|link| !link.is_closed()).cloned()
    }

    /// Evict a peer link from the pool.
    pub fn evict(&self, target: &PeerTarget) {
        self.links
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(target);
    }

    /// Evict `target` only if the pool still points to `link` (prevents a late
    /// failure or task exit on an old link from evicting a newer healthy link).
    fn evict_if_same(&self, target: &PeerTarget, link: &Arc<PeerLink>) {
        let mut map = self
            .links
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if map
            .get(target)
            .is_some_and(|existing| Arc::ptr_eq(existing, link))
        {
            map.remove(target);
        }
    }

    async fn dial_peer(&self, target: &PeerTarget) -> Result<Arc<PeerLink>, String> {
        let tcp = TcpStream::connect(&target.internal_addr)
            .await
            .map_err(|e| format!("connect peer {}: {e}", target.internal_addr))?;
        let _ = tcp.set_nodelay(true);

        let host = self
            .config
            .server_name_override
            .as_deref()
            .unwrap_or_else(|| strip_host_port(&target.internal_addr));
        let server_name = ServerName::try_from(host.to_owned())
            .map_err(|e| format!("peer TLS server name {host:?}: {e}"))?;
        let connector = TlsConnector::from(self.config.client_tls.clone());
        let tls = connector
            .connect(server_name, tcp)
            .await
            .map_err(|e| format!("peer mTLS handshake {}: {e}", target.internal_addr))?;

        let uri = format!("ws://{}{INTERNAL_FORWARD_PATH}", target.internal_addr);
        let mut req = uri
            .into_client_request()
            .map_err(|e| format!("peer WS request: {e}"))?;
        req.headers_mut().insert(
            HeaderName::from_static(HEADER_PEER_PROTOCOL),
            HeaderValue::from_str(&PEER_PROTOCOL_VERSION.to_string())
                .map_err(|e| format!("peer protocol header: {e}"))?,
        );
        req.headers_mut().insert(
            HeaderName::from_static(HEADER_PEER_INSTANCE),
            HeaderValue::from_str(&self.config.source_instance_id)
                .map_err(|e| format!("peer instance header: {e}"))?,
        );

        let mut ws_cfg = WebSocketConfig::default();
        ws_cfg.max_message_size = Some(MAX_PEER_FRAME_BYTES);
        ws_cfg.max_frame_size = Some(MAX_PEER_FRAME_BYTES);

        let (ws, _resp) = client_async_with_config(req, tls, Some(ws_cfg))
            .await
            .map_err(|e| format!("peer WS upgrade {}: {e}", target.internal_addr))?;

        let (tx, mut rx) = mpsc::channel::<ForwardEnvelope>(PEER_OUTBOUND_QUEUE_CAPACITY);
        let pending: Arc<Mutex<HashMap<u64, PendingCall>>> = Arc::new(Mutex::new(HashMap::new()));
        let goaway = Arc::new(AtomicBool::new(false));
        let channels = Arc::new(ReplicaChannelTable::default());
        let peer_tx_for_reader = tx.clone();
        let link = Arc::new(PeerLink {
            tx,
            pending: pending.clone(),
            goaway: goaway.clone(),
            channels: channels.clone(),
        });

        let links_map = self.links.clone();
        let target_key = target.clone();
        let hb_interval = self.config.heartbeat_interval;
        let hb_timeout = self.config.heartbeat_timeout;

        tokio::spawn(async move {
            let (mut sink, mut stream) = ws.split();
            let mut ping_interval = tokio::time::interval(hb_interval);
            ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut last_activity = Instant::now();

            loop {
                tokio::select! {
                    _ = ping_interval.tick() => {
                        if last_activity.elapsed() > hb_timeout {
                            tracing::warn!(
                                target_instance = %target_key.instance_id,
                                "peer /internal/forward heartbeat timed out; evicting link"
                            );
                            break;
                        }
                        if sink.send(Message::Ping(Vec::new().into())).await.is_err() {
                            break;
                        }
                    }
                    maybe_env = rx.recv() => match maybe_env {
                        Some(env) => {
                            let Ok(text) = serde_json::to_string(&env) else {
                                continue;
                            };
                            if sink.send(Message::Text(text.into())).await.is_err() {
                                break;
                            }
                        }
                        None => break,
                    },
                    incoming = stream.next() => match incoming {
                        Some(Ok(Message::Text(text))) => {
                            last_activity = Instant::now();
                            let Ok(reply) = serde_json::from_str::<ForwardReplyFrame>(&text) else {
                                tracing::warn!(
                                    target_instance = %target_key.instance_id,
                                    "malformed ForwardReplyFrame on /internal/forward; closing link"
                                );
                                break;
                            };
                            if let ForwardReply::Goaway { may_have_run } = &reply.outcome {
                                let refused = apply_goaway(&pending, &goaway, may_have_run);
                                tracing::info!(
                                    target_instance = %target_key.instance_id,
                                    refused,
                                    may_have_run = may_have_run.len(),
                                    "peer closed /internal/forward link (Goaway)"
                                );
                                break;
                            }
                            if channels.dispatch_streaming_reply(
                                reply.stream_id,
                                &reply.outcome,
                                &peer_tx_for_reader,
                            ) {
                                continue;
                            }
                            let waiter = pending
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .remove(&reply.stream_id);
                            if let Some(call) = waiter {
                                let _ = call.reply_tx.send(PendingOutcome::Reply(reply.outcome));
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            last_activity = Instant::now();
                            if sink.send(Message::Pong(payload)).await.is_err() {
                                break;
                            }
                        }
                        Some(Ok(Message::Pong(_) | Message::Binary(_) | Message::Frame(_))) => {
                            last_activity = Instant::now();
                        }
                        Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                    }
                }
            }

            // Evict from pool (only if this exact link is still the active entry)
            // and fail every in-flight waiter (drops reply_tx -> RecvError ->
            // replica surfaces `holder-changed` with `retryable: false,
            // outcome: "unknown"` and NEVER retries).
            {
                let mut map = links_map
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if map
                    .get(&target_key)
                    .is_some_and(|existing| Arc::ptr_eq(&existing.pending, &pending))
                {
                    map.remove(&target_key);
                }
            }
            pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
            channels.fail_all_holder_changed();
        });

        Ok(link)
    }

    fn notify_conn_dropped(&self, tenant_id: &str, parent_conn_id: u64) {
        let targets_and_links: Vec<Arc<PeerLink>> = {
            let map = self
                .links
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            map.values().cloned().collect()
        };
        for link in targets_and_links {
            let removed_calls: Vec<PendingCall> = {
                let mut guard = link
                    .pending
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let to_remove: Vec<u64> = guard
                    .iter()
                    .filter_map(|(sid, call)| {
                        (call.tenant_id == tenant_id && call.parent_conn_id == parent_conn_id)
                            .then_some(*sid)
                    })
                    .collect();
                to_remove
                    .into_iter()
                    .filter_map(|sid| guard.remove(&sid))
                    .collect()
            };
            let had_streams = !removed_calls.is_empty();
            // Wake any still-awaiting forward_unary task with ClientDropped so
            // it exits cleanly without evicting the healthy shared PeerLink.
            for call in removed_calls {
                let _ = call.reply_tx.send(PendingOutcome::ClientDropped);
            }
            link.channels.drop_parent_conn(tenant_id, parent_conn_id);
            let _ = had_streams;
            if !link.is_closed() {
                let env = ForwardEnvelope {
                    tenant_id: tenant_id.to_owned(),
                    source_instance_id: self.config.source_instance_id.clone(),
                    stream_id: 0,
                    parent_conn_id,
                    kind: ForwardKind::ParentConnDropped,
                    caller: ForwardedCaller::UnauthenticatedInvite,
                    client_id: None,
                    device_name: None,
                    hello: None,
                    is_tcp: true,
                    desktop: None,
                    client_ip: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
                    rpc_id: None,
                    method: String::new(),
                    params: serde_json::Value::Null,
                    deadline_ms: 0,
                };
                if let Err(mpsc::error::TrySendError::Full(env)) = link.tx.try_send(env) {
                    let tx = link.tx.clone();
                    if let Ok(handle) = tokio::runtime::Handle::try_current() {
                        handle.spawn(async move {
                            let _ = tx.send(env).await;
                        });
                    }
                }
            }
        }
    }
}

/// Per-connection stream-to-holder pin so follow-up calls (`host.execStream.write`/
/// `cancel`, `terminal.write`/`resize`/`kill`/`readOutput`/`getBuffer`,
/// `remoteLinkTraffic.stop`/`snapshot`) route to the exact holder that opened
/// the stream (P0 §5).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct StreamBindingKey {
    parent_conn_id: u64,
    kind: ForwardStreamKind,
    resource_id: String,
}

fn stream_followup_key(
    parent_conn_id: u64,
    method: &str,
    params: &serde_json::Value,
) -> Option<StreamBindingKey> {
    match method {
        "host.execStream.write" | "host.execStream.cancel" => {
            let id = params
                .get("requestId")
                .and_then(serde_json::Value::as_str)?;
            Some(StreamBindingKey {
                parent_conn_id,
                kind: ForwardStreamKind::HostExecStream,
                resource_id: id.to_owned(),
            })
        }
        "terminal.write"
        | "terminal.resize"
        | "terminal.kill"
        | "terminal.readOutput"
        | "terminal.getBuffer" => {
            let id = params
                .get("terminalId")
                .and_then(serde_json::Value::as_str)?;
            Some(StreamBindingKey {
                parent_conn_id,
                kind: ForwardStreamKind::Terminal,
                resource_id: id.to_owned(),
            })
        }
        "remoteLinkTraffic.stop" | "remoteLinkTraffic.snapshot" => Some(StreamBindingKey {
            parent_conn_id,
            kind: ForwardStreamKind::RemoteLinkTraffic,
            resource_id: String::new(),
        }),
        _ => None,
    }
}

/// Per-tenant unary, channel, stream, and `/tunnel` forwarder installed on a
/// replica's [`intent_transport::WsApiServer`].
pub struct ServerForwarder {
    tenant_id: String,
    source_instance_id: String,
    pool: Arc<PeerLinkPool>,
    holder_lookup: HolderLookupFn,
    resource_resolver: Option<Arc<dyn ResourceHolderResolver>>,
    holder_cache: RwLock<Option<(PeerTarget, Instant)>>,
    cache_ttl: Duration,
    inflight_permits: Arc<Semaphore>,
    default_timeout: Duration,
    holder_gap_grace: Duration,
    holder_gap_poll: Duration,
    stream_bindings: Arc<Mutex<HashMap<StreamBindingKey, (u64, PeerTarget)>>>,
}

impl ServerForwarder {
    /// Deadline of a forwarded unary `method`: its holder-side budget plus
    /// [`FORWARD_DEADLINE_MARGIN`] when the holder may take longer than the
    /// configured default, otherwise the default
    /// (`intent_transport::forward_deadline`).
    fn unary_deadline(&self, method: &str) -> Duration {
        holder_budget(method).map_or(self.default_timeout, |budget| {
            budget
                .duration()
                .saturating_add(FORWARD_DEADLINE_MARGIN)
                .max(self.default_timeout)
        })
    }

    fn clear_stale_stream_pin(&self, pin: Option<&StreamBindingKey>, instance_id: &str) {
        let Some(pin) = pin else {
            return;
        };
        let mut guard = self
            .stream_bindings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard
            .get(pin)
            .is_some_and(|(_, t)| t.instance_id == instance_id)
        {
            guard.remove(pin);
        }
    }
}

impl ServerForwarder {
    /// Create a new [`ServerForwarder`] with default P0 §9 limits.
    #[must_use]
    pub fn new(
        tenant_id: String,
        source_instance_id: String,
        pool: Arc<PeerLinkPool>,
        holder_lookup: HolderLookupFn,
    ) -> Self {
        Self::with_limits(
            tenant_id,
            source_instance_id,
            pool,
            holder_lookup,
            DEFAULT_FORWARD_MAX_INFLIGHT,
            DEFAULT_FORWARD_TIMEOUT,
            DEFAULT_HOLDER_GAP_GRACE,
            DEFAULT_HOLDER_GAP_POLL,
        )
    }

    /// Create a [`ServerForwarder`] with explicit limits (for config or tests).
    #[must_use]
    #[expect(clippy::too_many_arguments)]
    pub fn with_limits(
        tenant_id: String,
        source_instance_id: String,
        pool: Arc<PeerLinkPool>,
        holder_lookup: HolderLookupFn,
        max_inflight: usize,
        default_timeout: Duration,
        holder_gap_grace: Duration,
        holder_gap_poll: Duration,
    ) -> Self {
        Self {
            tenant_id,
            source_instance_id,
            pool,
            holder_lookup,
            resource_resolver: None,
            holder_cache: RwLock::new(None),
            cache_ttl: Duration::from_secs(2),
            inflight_permits: Arc::new(Semaphore::new(max_inflight.max(1))),
            default_timeout,
            holder_gap_grace,
            holder_gap_poll,
            stream_bindings: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Install a per-resource [`ResourceHolderResolver`] (P2). When installed,
    /// each forwarded call resolves its target peer by `(method, params)`
    /// resource class rather than always routing to the tenant holder.
    #[must_use]
    pub fn with_resource_resolver(mut self, resolver: Arc<dyn ResourceHolderResolver>) -> Self {
        self.resource_resolver = Some(resolver);
        self
    }

    fn invalidate_for(&self, key: &ResourceKey) {
        self.invalidate_cache();
        if let Some(resolver) = &self.resource_resolver {
            resolver.invalidate(&self.tenant_id, key);
        }
    }

    fn invalidate_cache(&self) {
        *self
            .holder_cache
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }

    async fn resolve_holder(
        &self,
        key: &ResourceKey,
        bypass_cache: bool,
        exclude_instance: Option<&str>,
    ) -> Option<PeerTarget> {
        if let Some(resolver) = &self.resource_resolver {
            return match resolver
                .resolve(&self.tenant_id, key, bypass_cache, exclude_instance)
                .await
            {
                Ok(Some(target)) if target.instance_id != self.source_instance_id => Some(target),
                Ok(_) => None,
                Err(err) => {
                    tracing::debug!(
                        tenant = %self.tenant_id,
                        error = %err,
                        "resource holder resolution failed"
                    );
                    None
                }
            };
        }
        if !bypass_cache {
            let cached = self
                .holder_cache
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            if let Some((target, fetched_at)) = cached {
                if fetched_at.elapsed() < self.cache_ttl
                    && target.instance_id != self.source_instance_id
                {
                    return Some(target);
                }
            }
        }
        match (self.holder_lookup)(self.tenant_id.clone()).await {
            Ok(Some(target)) if target.instance_id != self.source_instance_id => {
                *self
                    .holder_cache
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    Some((target.clone(), Instant::now()));
                Some(target)
            }
            Ok(_) | Err(_) => {
                self.invalidate_cache();
                None
            }
        }
    }

    async fn resolve_with_grace(
        &self,
        key: &ResourceKey,
        grace_deadline: tokio::time::Instant,
        call_deadline: tokio::time::Instant,
        bypass_cache_first: bool,
        exclude_instance: Option<&str>,
    ) -> Result<Option<PeerTarget>, ()> {
        let mut bypass = bypass_cache_first;
        loop {
            let now = tokio::time::Instant::now();
            if now >= call_deadline {
                return Err(());
            }
            let lookup_deadline = call_deadline.min(grace_deadline);
            let Ok(resolved) = tokio::time::timeout_at(
                lookup_deadline,
                self.resolve_holder(key, bypass, exclude_instance),
            )
            .await
            else {
                return if tokio::time::Instant::now() >= call_deadline {
                    Err(())
                } else {
                    Ok(None)
                };
            };
            if let Some(target) = resolved {
                return Ok(Some(target));
            }
            bypass = true;
            let now = tokio::time::Instant::now();
            if now >= call_deadline {
                return Err(());
            }
            if now >= grace_deadline {
                return Ok(None);
            }
            let sleep_until = (now + self.holder_gap_poll)
                .min(grace_deadline)
                .min(call_deadline);
            tokio::time::sleep_until(sleep_until).await;
        }
    }
}

fn build_forwarded_caller(
    caller: Option<&Caller>,
    credential: Option<&WireCredential>,
) -> Option<ForwardedCaller> {
    let credential = credential?;
    match credential {
        WireCredential::Legacy {
            principal_id,
            authority,
        } => {
            let token_hash = authority.token_hash()?;
            Some(ForwardedCaller::LegacyOwner {
                principal_id: principal_id.clone(),
                token_hash,
            })
        }
        WireCredential::Principal {
            principal_id,
            token_hash,
        } => {
            let Some(Caller::Wire { host_role, .. }) = caller else {
                return None;
            };
            Some(ForwardedCaller::Principal {
                principal_id: principal_id.clone(),
                host_role: *host_role,
                token_hash: token_hash.clone(),
            })
        }
        WireCredential::Cloud {
            principal_id,
            session,
        } => {
            let Some(Caller::Wire { host_role, .. }) = caller else {
                return None;
            };
            Some(ForwardedCaller::Cloud {
                principal_id: principal_id.clone(),
                host_role: *host_role,
                session: session.clone(),
            })
        }
    }
}

impl ReplicaForwarder for ServerForwarder {
    fn forward_unary(&self, req: ForwardUnaryRequest) -> BoxFuture<'_, ForwardUnaryOutcome> {
        Box::pin(async move {
            let Some(forwarded_caller) =
                build_forwarded_caller(req.caller.as_ref(), req.credential.as_ref())
            else {
                return ForwardUnaryOutcome::AuthRevoked;
            };

            let Ok(_permit) = self.inflight_permits.clone().try_acquire_owned() else {
                return ForwardUnaryOutcome::Response(
                    req.rpc_id.as_ref().map(server_overloaded_frame),
                );
            };

            let started = tokio::time::Instant::now();
            // The method's holder budget covers only the wait for the reply.
            // Resolving, dialling and queueing keep the default timeout, so a
            // holder that never finishes the handshake cannot hold a call (and
            // the target's connect lock) for a long method's deadline.
            let call_deadline = started + self.unary_deadline(&req.method);
            let send_deadline = (started + self.default_timeout).min(call_deadline);
            let resource_key = extract_resource_key(&req.method, &req.params);
            let stream_pin_key = stream_followup_key(req.parent_conn_id, &req.method, &req.params);
            let pinned_target = stream_pin_key.as_ref().and_then(|k| {
                self.stream_bindings
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(k)
                    .map(|(_, t)| t.clone())
            });
            let desktop = req.desktop.map(|d| ForwardedDesktopConnection {
                client_id: d.client_id.0,
                principal_id: d.principal_id,
                connection_epoch: d.connection_epoch,
            });

            // At most 2 attempts: initial + 1 retry ONLY on pre-dispatch `NotHolder` (§13.3).
            // Each attempt gets a fresh bounded holder-gap grace window, always clamped
            // by the overall `call_deadline` so a slow first attempt never starves the
            // single fresh-lookup retry on `NotHolder`.
            let mut rejected_instance: Option<String> = None;
            for attempt in 0..2 {
                let grace_deadline =
                    (tokio::time::Instant::now() + self.holder_gap_grace).min(send_deadline);
                let target = if attempt == 0 {
                    if let Some(pinned) = pinned_target.clone() {
                        pinned
                    } else {
                        match self
                            .resolve_with_grace(
                                &resource_key,
                                grace_deadline,
                                send_deadline,
                                false,
                                rejected_instance.as_deref(),
                            )
                            .await
                        {
                            Ok(Some(target)) => target,
                            Ok(None) => {
                                return ForwardUnaryOutcome::Response(
                                    req.rpc_id.as_ref().map(holder_unavailable_frame),
                                );
                            }
                            Err(()) => {
                                // Timed out BEFORE sending any frame (`retryable: true`, §13.4).
                                return ForwardUnaryOutcome::Response(
                                    req.rpc_id
                                        .as_ref()
                                        .map(|id| forward_timeout_frame(id, false)),
                                );
                            }
                        }
                    }
                } else {
                    match self
                        .resolve_with_grace(
                            &resource_key,
                            grace_deadline,
                            send_deadline,
                            true,
                            rejected_instance.as_deref(),
                        )
                        .await
                    {
                        Ok(Some(target)) => target,
                        Ok(None) => {
                            return ForwardUnaryOutcome::Response(
                                req.rpc_id.as_ref().map(holder_unavailable_frame),
                            );
                        }
                        Err(()) => {
                            // Timed out BEFORE sending any frame (`retryable: true`, §13.4).
                            return ForwardUnaryOutcome::Response(
                                req.rpc_id
                                    .as_ref()
                                    .map(|id| forward_timeout_frame(id, false)),
                            );
                        }
                    }
                };

                let Some(remaining_before_connect) =
                    send_deadline.checked_duration_since(tokio::time::Instant::now())
                else {
                    return ForwardUnaryOutcome::Response(
                        req.rpc_id
                            .as_ref()
                            .map(|id| forward_timeout_frame(id, false)),
                    );
                };

                let link = match tokio::time::timeout(
                    remaining_before_connect,
                    self.pool.get_or_connect(&target),
                )
                .await
                {
                    Ok(Ok(link)) => link,
                    Ok(Err(err)) => {
                        tracing::debug!(
                            tenant = %self.tenant_id,
                            target_instance = %target.instance_id,
                            error = %err,
                            "failed to connect to holder before send"
                        );
                        self.clear_stale_stream_pin(stream_pin_key.as_ref(), &target.instance_id);
                        self.invalidate_for(&resource_key);
                        self.pool.evict(&target);
                        if attempt == 0 && tokio::time::Instant::now() < grace_deadline {
                            rejected_instance = Some(target.instance_id.clone());
                            continue;
                        }
                        return ForwardUnaryOutcome::Response(
                            req.rpc_id.as_ref().map(holder_unavailable_frame),
                        );
                    }
                    Err(_) => {
                        // Timed out BEFORE send (`retryable: true`, §13.4).
                        return ForwardUnaryOutcome::Response(
                            req.rpc_id
                                .as_ref()
                                .map(|id| forward_timeout_frame(id, false)),
                        );
                    }
                };

                let stream_id = self.pool.next_stream_id();
                let remaining_ms = call_deadline
                    .saturating_duration_since(tokio::time::Instant::now())
                    .as_millis();
                let deadline_ms = u64::try_from(remaining_ms).unwrap_or(u64::MAX).max(1);

                let (reply_tx, reply_rx) = oneshot::channel();
                if !link.register_pending(
                    stream_id,
                    PendingCall {
                        tenant_id: self.tenant_id.clone(),
                        parent_conn_id: req.parent_conn_id,
                        reply_tx,
                    },
                ) {
                    // The holder said `Goaway` before this call was sent.
                    self.clear_stale_stream_pin(stream_pin_key.as_ref(), &target.instance_id);
                    self.invalidate_for(&resource_key);
                    self.pool.evict_if_same(&target, &link);
                    if attempt == 0 && tokio::time::Instant::now() < grace_deadline {
                        rejected_instance = Some(target.instance_id.clone());
                        continue;
                    }
                    return ForwardUnaryOutcome::Response(
                        req.rpc_id.as_ref().map(holder_unavailable_frame),
                    );
                }

                let env = ForwardEnvelope {
                    tenant_id: self.tenant_id.clone(),
                    source_instance_id: self.source_instance_id.clone(),
                    stream_id,
                    parent_conn_id: req.parent_conn_id,
                    kind: ForwardKind::Unary,
                    caller: forwarded_caller.clone(),
                    client_id: req.client_id.as_ref().map(|c| c.0.clone()),
                    device_name: None,
                    hello: req.hello.clone().map(Into::into),
                    is_tcp: req.is_tcp,
                    desktop: desktop.clone(),
                    client_ip: req.client_ip,
                    rpc_id: req.rpc_id.clone(),
                    method: req.method.clone(),
                    params: req.params.clone(),
                    deadline_ms,
                };

                match tokio::time::timeout_at(send_deadline, link.tx.send(env)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => {
                        // Peer link died before the envelope could be queued.
                        link.pending
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .remove(&stream_id);
                        self.clear_stale_stream_pin(stream_pin_key.as_ref(), &target.instance_id);
                        self.invalidate_for(&resource_key);
                        self.pool.evict_if_same(&target, &link);
                        if attempt == 0 && tokio::time::Instant::now() < grace_deadline {
                            rejected_instance = Some(target.instance_id.clone());
                            continue;
                        }
                        return ForwardUnaryOutcome::Response(
                            req.rpc_id.as_ref().map(holder_unavailable_frame),
                        );
                    }
                    Err(_) => {
                        // Timed out BEFORE the envelope entered the outbound queue
                        // (`retryable: true`, §13.4).
                        link.pending
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .remove(&stream_id);
                        return ForwardUnaryOutcome::Response(
                            req.rpc_id
                                .as_ref()
                                .map(|id| forward_timeout_frame(id, false)),
                        );
                    }
                }

                // From this point on, the envelope has been handed to the peer
                // link (`sent = true`). Only an explicit pre-dispatch `NotHolder`
                // reply may trigger the single retry.
                let awaited = tokio::time::timeout_at(call_deadline, reply_rx).await;
                match awaited {
                    Ok(Ok(PendingOutcome::ClientDropped)) => {
                        // Client WS disconnected while call was in flight; do not
                        // evict the healthy shared PeerLink or invalidate cache.
                        return ForwardUnaryOutcome::Response(None);
                    }
                    Ok(Ok(PendingOutcome::Reply(ForwardReply::RpcResponse(frame)))) => {
                        return ForwardUnaryOutcome::Response(frame.map(|v| v.to_string()));
                    }
                    Ok(Ok(PendingOutcome::Reply(ForwardReply::AuthRevoked { .. }))) => {
                        return ForwardUnaryOutcome::AuthRevoked;
                    }
                    Ok(Ok(PendingOutcome::Reply(ForwardReply::NotHolder))) => {
                        self.clear_stale_stream_pin(stream_pin_key.as_ref(), &target.instance_id);
                        self.invalidate_for(&resource_key);
                        if attempt == 0 {
                            rejected_instance = Some(target.instance_id.clone());
                            continue;
                        }
                        return ForwardUnaryOutcome::Response(
                            req.rpc_id.as_ref().map(holder_unavailable_frame),
                        );
                    }
                    Ok(Ok(PendingOutcome::Reply(ForwardReply::HolderChanged))) => {
                        // Holder changed after dispatch: NEVER auto-retry; outcome
                        // is unknown (§13.4). Peer is still alive for other tenants,
                        // so only invalidate this tenant's holder cache.
                        self.clear_stale_stream_pin(stream_pin_key.as_ref(), &target.instance_id);
                        self.invalidate_for(&resource_key);
                        return ForwardUnaryOutcome::Response(
                            req.rpc_id.as_ref().map(holder_changed_frame),
                        );
                    }
                    Ok(Ok(PendingOutcome::Reply(_))) => {
                        // Unexpected non-unary reply on a unary stream; treat as
                        // protocol mismatch / unknown outcome without retry.
                        self.clear_stale_stream_pin(stream_pin_key.as_ref(), &target.instance_id);
                        self.invalidate_for(&resource_key);
                        self.pool.evict_if_same(&target, &link);
                        return ForwardUnaryOutcome::Response(
                            req.rpc_id.as_ref().map(holder_changed_frame),
                        );
                    }
                    Ok(Err(_)) => {
                        // Peer link dropped after send: NEVER auto-retry; outcome
                        // is unknown (§13.4).
                        self.clear_stale_stream_pin(stream_pin_key.as_ref(), &target.instance_id);
                        self.invalidate_for(&resource_key);
                        self.pool.evict_if_same(&target, &link);
                        return ForwardUnaryOutcome::Response(
                            req.rpc_id.as_ref().map(holder_changed_frame),
                        );
                    }
                    Err(_) => {
                        // Timed out AFTER send: cancel on holder, return
                        // `retryable: false, outcome: "unknown"` (§13.4).
                        link.pending
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .remove(&stream_id);
                        let cancel = ForwardEnvelope {
                            tenant_id: self.tenant_id.clone(),
                            source_instance_id: self.source_instance_id.clone(),
                            stream_id,
                            parent_conn_id: req.parent_conn_id,
                            kind: ForwardKind::Cancel,
                            caller: ForwardedCaller::UnauthenticatedInvite,
                            client_id: None,
                            device_name: None,
                            hello: None,
                            is_tcp: true,
                            desktop: None,
                            client_ip: req.client_ip,
                            rpc_id: None,
                            method: String::new(),
                            params: serde_json::Value::Null,
                            deadline_ms: 0,
                        };
                        let _ = link.tx.try_send(cancel);
                        return ForwardUnaryOutcome::Response(
                            req.rpc_id
                                .as_ref()
                                .map(|id| forward_timeout_frame(id, true)),
                        );
                    }
                }
            }

            ForwardUnaryOutcome::Response(req.rpc_id.as_ref().map(holder_unavailable_frame))
        })
    }

    fn open_channel(&self, req: ForwardUnaryRequest) -> BoxFuture<'_, ForwardChannelOutcome> {
        let rpc_id = req.rpc_id.clone();
        Box::pin(async move {
            match self
                .open_streaming_channel(req, ForwardKind::ChannelOpen)
                .await
            {
                OpenStreamResult::Reply(opened) => {
                    let OpenStreamReply {
                        link,
                        key,
                        registered,
                        reply,
                        ..
                    } = *opened;
                    match reply {
                        ForwardReply::ChannelOpened {
                            tenant_id,
                            parent_conn_id,
                            ack,
                            subscription_id,
                        } if tenant_id == key.tenant_id && parent_conn_id == key.parent_conn_id => {
                            let drop_guard = link.channels.drop_guard(
                                key,
                                self.source_instance_id.clone(),
                                link.tx.clone(),
                            );
                            ForwardChannelOutcome::Opened(ForwardChannelHandle {
                                ack: ack.to_string(),
                                subscription_id,
                                frames: registered.frames_rx,
                                closed: registered.closed_rx,
                                drop_guard,
                            })
                        }
                        _ => {
                            link.channels.remove(&key);
                            super::channel_client::send_channel_close_nonblocking(
                                &link.tx,
                                &key,
                                &self.source_instance_id,
                            );
                            ForwardChannelOutcome::Response(
                                rpc_id.as_ref().map(holder_changed_frame),
                            )
                        }
                    }
                }
                OpenStreamResult::Response(frame) => ForwardChannelOutcome::Response(frame),
                OpenStreamResult::AuthRevoked => ForwardChannelOutcome::AuthRevoked,
            }
        })
    }

    fn attach_app_session(
        &self,
        req: ForwardUnaryRequest,
    ) -> BoxFuture<'_, ForwardAppAttachOutcome> {
        let rpc_id = req.rpc_id.clone();
        Box::pin(async move {
            match self
                .open_streaming_channel(req, ForwardKind::AppSessionAttach)
                .await
            {
                OpenStreamResult::Reply(opened) => {
                    let OpenStreamReply {
                        link,
                        key,
                        registered,
                        reply,
                        ..
                    } = *opened;
                    match reply {
                        ForwardReply::AppSessionAttached {
                            tenant_id,
                            parent_conn_id,
                            ack,
                        } if tenant_id == key.tenant_id && parent_conn_id == key.parent_conn_id => {
                            let send_key = key.clone();
                            let send_tx = link.tx.clone();
                            let source_id = self.source_instance_id.clone();
                            let send_frame: ForwardAppFrameSender = Arc::new(move |raw: String| {
                                let env = build_app_frame_envelope(&send_key, &source_id, raw);
                                let tx = send_tx.clone();
                                Box::pin(async move { tx.send(env).await.map_err(|_| ()) })
                            });
                            let drop_guard = link.channels.drop_guard(
                                key,
                                self.source_instance_id.clone(),
                                link.tx.clone(),
                            );
                            ForwardAppAttachOutcome::Attached(ForwardAppSessionHandle {
                                ack: ack.to_string(),
                                frames: registered.frames_rx,
                                closed: registered.closed_rx,
                                send_frame,
                                drop_guard,
                            })
                        }
                        _ => {
                            link.channels.remove(&key);
                            super::channel_client::send_channel_close_nonblocking(
                                &link.tx,
                                &key,
                                &self.source_instance_id,
                            );
                            ForwardAppAttachOutcome::Rejected(
                                rpc_id.as_ref().map(holder_changed_frame),
                            )
                        }
                    }
                }
                OpenStreamResult::Response(frame) => ForwardAppAttachOutcome::Rejected(frame),
                OpenStreamResult::AuthRevoked => ForwardAppAttachOutcome::AuthRevoked,
            }
        })
    }

    fn open_stream(&self, req: ForwardUnaryRequest) -> BoxFuture<'_, ForwardStreamOutcome> {
        let Some(kind) = ForwardStreamKind::from_open_method(&req.method) else {
            return Box::pin(async { ForwardStreamOutcome::Response(None) });
        };
        let workspace_id = req
            .params
            .get("workspaceId")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .to_owned();
        let rpc_id = req.rpc_id.clone();
        Box::pin(async move {
            match self
                .open_streaming_channel(req, ForwardKind::StreamOpen)
                .await
            {
                OpenStreamResult::Reply(opened) => {
                    let OpenStreamReply {
                        link,
                        target,
                        key,
                        registered,
                        reply,
                    } = *opened;
                    match reply {
                        ForwardReply::StreamOpened {
                            tenant_id,
                            parent_conn_id,
                            ack,
                            resource_id,
                        } if tenant_id == key.tenant_id && parent_conn_id == key.parent_conn_id => {
                            let stream_id_pin = key.stream_id;
                            let pin_key = StreamBindingKey {
                                parent_conn_id,
                                kind,
                                resource_id: resource_id.clone(),
                            };
                            self.stream_bindings
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .insert(pin_key.clone(), (stream_id_pin, target));
                            let bindings = Arc::clone(&self.stream_bindings);
                            let inner_guard = link.channels.drop_guard(
                                key,
                                self.source_instance_id.clone(),
                                link.tx.clone(),
                            );
                            let inner_cell = Mutex::new(Some(inner_guard));
                            let drop_guard = ForwardChannelDropGuard::new(move || {
                                {
                                    let mut guard = bindings
                                        .lock()
                                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                                    if guard
                                        .get(&pin_key)
                                        .is_some_and(|(sid, _)| *sid == stream_id_pin)
                                    {
                                        guard.remove(&pin_key);
                                    }
                                }
                                drop(
                                    inner_cell
                                        .lock()
                                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                                        .take(),
                                );
                            });
                            ForwardStreamOutcome::Opened(ForwardStreamHandle {
                                ack: ack.to_string(),
                                kind,
                                resource_id,
                                workspace_id,
                                frames: registered.frames_rx,
                                closed: registered.closed_rx,
                                drop_guard,
                            })
                        }
                        _ => {
                            link.channels.remove(&key);
                            super::channel_client::send_channel_close_nonblocking(
                                &link.tx,
                                &key,
                                &self.source_instance_id,
                            );
                            ForwardStreamOutcome::Response(
                                rpc_id.as_ref().map(holder_changed_frame),
                            )
                        }
                    }
                }
                OpenStreamResult::Response(frame) => ForwardStreamOutcome::Response(frame),
                OpenStreamResult::AuthRevoked => ForwardStreamOutcome::AuthRevoked,
            }
        })
    }

    fn open_tunnel(&self, req: ForwardTunnelRequest) -> BoxFuture<'_, ForwardTunnelOutcome> {
        Box::pin(async move {
            let Some(forwarded_caller) =
                build_forwarded_caller(req.caller.as_ref(), req.credential.as_ref())
            else {
                return ForwardTunnelOutcome::Rejected {
                    status: 401,
                    reason: "Unauthorized",
                };
            };
            let call_deadline = tokio::time::Instant::now() + self.default_timeout;
            let resource_key = ResourceKey::Tenant;
            let mut rejected_instance: Option<String> = None;

            for attempt in 0..2 {
                let grace_deadline =
                    (tokio::time::Instant::now() + self.holder_gap_grace).min(call_deadline);
                let Ok(Some(target)) = self
                    .resolve_with_grace(
                        &resource_key,
                        grace_deadline,
                        call_deadline,
                        attempt > 0,
                        rejected_instance.as_deref(),
                    )
                    .await
                else {
                    return ForwardTunnelOutcome::Rejected {
                        status: 503,
                        reason: "Service Unavailable",
                    };
                };
                let open_req = TunnelOpenRequest {
                    tenant_id: self.tenant_id.clone(),
                    source_instance_id: self.source_instance_id.clone(),
                    caller: forwarded_caller.clone(),
                    guest_workspace_id: req.guest_workspace.as_ref().map(ToString::to_string),
                };
                match super::tunnel::dial_internal_tunnel(
                    self.pool.config(),
                    &target,
                    open_req,
                    call_deadline,
                )
                .await
                {
                    super::tunnel::DialTunnelResult::Opened(handle) => {
                        return ForwardTunnelOutcome::Opened(handle);
                    }
                    super::tunnel::DialTunnelResult::AuthRevoked => {
                        return ForwardTunnelOutcome::Rejected {
                            status: 403,
                            reason: "Forbidden",
                        };
                    }
                    super::tunnel::DialTunnelResult::NotHolder => {
                        self.invalidate_for(&resource_key);
                        if attempt == 0 {
                            rejected_instance = Some(target.instance_id.clone());
                            continue;
                        }
                        return ForwardTunnelOutcome::Rejected {
                            status: 503,
                            reason: "Service Unavailable",
                        };
                    }
                    super::tunnel::DialTunnelResult::ConnectError(err) => {
                        tracing::debug!(
                            tenant = %self.tenant_id,
                            target_instance = %target.instance_id,
                            error = %err,
                            "failed to dial /internal/tunnel on holder"
                        );
                        self.invalidate_for(&resource_key);
                        if attempt == 0 && tokio::time::Instant::now() < grace_deadline {
                            continue;
                        }
                        return ForwardTunnelOutcome::Rejected {
                            status: 503,
                            reason: "Service Unavailable",
                        };
                    }
                }
            }

            ForwardTunnelOutcome::Rejected {
                status: 503,
                reason: "Service Unavailable",
            }
        })
    }

    fn notify_conn_dropped(&self, parent_conn_id: u64) -> BoxFuture<'_, ()> {
        let tenant_id = self.tenant_id.clone();
        let pool = self.pool.clone();
        let bindings = Arc::clone(&self.stream_bindings);
        Box::pin(async move {
            bindings
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .retain(|k, _| k.parent_conn_id != parent_conn_id);
            pool.notify_conn_dropped(&tenant_id, parent_conn_id);
        })
    }
}

enum OpenStreamResult {
    Reply(Box<OpenStreamReply>),
    Response(Option<String>),
    AuthRevoked,
}

struct OpenStreamReply {
    link: Arc<PeerLink>,
    target: PeerTarget,
    key: ForwardChannelKey,
    registered: super::channel_client::RegisteredChannel,
    reply: ForwardReply,
}

impl ServerForwarder {
    async fn open_streaming_channel(
        &self,
        req: ForwardUnaryRequest,
        kind: ForwardKind,
    ) -> OpenStreamResult {
        let Ok(_permit) = self.inflight_permits.clone().try_acquire_owned() else {
            return OpenStreamResult::Response(req.rpc_id.as_ref().map(server_overloaded_frame));
        };
        let Some(forwarded_caller) =
            build_forwarded_caller(req.caller.as_ref(), req.credential.as_ref())
        else {
            return OpenStreamResult::AuthRevoked;
        };
        let desktop = req.desktop.as_ref().map(|d| ForwardedDesktopConnection {
            client_id: d.client_id.0.clone(),
            principal_id: d.principal_id.clone(),
            connection_epoch: d.connection_epoch.clone(),
        });
        let call_deadline = tokio::time::Instant::now() + self.default_timeout;
        let resource_key = extract_resource_key(&req.method, &req.params);
        let mut rejected_instance: Option<String> = None;

        for attempt in 0..2 {
            let grace_deadline =
                (tokio::time::Instant::now() + self.holder_gap_grace).min(call_deadline);
            let target = match self
                .resolve_with_grace(
                    &resource_key,
                    grace_deadline,
                    call_deadline,
                    attempt > 0,
                    rejected_instance.as_deref(),
                )
                .await
            {
                Ok(Some(target)) => target,
                Ok(None) => {
                    return OpenStreamResult::Response(
                        req.rpc_id.as_ref().map(holder_unavailable_frame),
                    );
                }
                Err(()) => {
                    return OpenStreamResult::Response(
                        req.rpc_id
                            .as_ref()
                            .map(|id| forward_timeout_frame(id, false)),
                    );
                }
            };
            let link =
                match tokio::time::timeout_at(call_deadline, self.pool.get_or_connect(&target))
                    .await
                {
                    Ok(Ok(link)) => link,
                    Ok(Err(_)) => {
                        self.invalidate_for(&resource_key);
                        self.pool.evict(&target);
                        if attempt == 0 && tokio::time::Instant::now() < grace_deadline {
                            rejected_instance = Some(target.instance_id.clone());
                            continue;
                        }
                        return OpenStreamResult::Response(
                            req.rpc_id.as_ref().map(holder_unavailable_frame),
                        );
                    }
                    Err(_) => {
                        return OpenStreamResult::Response(
                            req.rpc_id
                                .as_ref()
                                .map(|id| forward_timeout_frame(id, false)),
                        );
                    }
                };

            let stream_id = self.pool.next_stream_id();
            let key = ForwardChannelKey {
                tenant_id: self.tenant_id.clone(),
                parent_conn_id: req.parent_conn_id,
                stream_id,
            };
            let remaining_ms = call_deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .as_millis();
            let deadline_ms = u64::try_from(remaining_ms).unwrap_or(u64::MAX).max(1);

            let registered = link
                .channels
                .register(key.clone(), self.source_instance_id.clone());
            let (reply_tx, reply_rx) = oneshot::channel();
            if !link.register_pending(
                stream_id,
                PendingCall {
                    tenant_id: self.tenant_id.clone(),
                    parent_conn_id: req.parent_conn_id,
                    reply_tx,
                },
            ) {
                // The holder said `Goaway` before this open was sent.
                link.channels.remove(&key);
                self.invalidate_for(&resource_key);
                self.pool.evict_if_same(&target, &link);
                if attempt == 0 && tokio::time::Instant::now() < grace_deadline {
                    rejected_instance = Some(target.instance_id.clone());
                    continue;
                }
                return OpenStreamResult::Response(
                    req.rpc_id.as_ref().map(holder_unavailable_frame),
                );
            }

            let env = ForwardEnvelope {
                tenant_id: self.tenant_id.clone(),
                source_instance_id: self.source_instance_id.clone(),
                stream_id,
                parent_conn_id: req.parent_conn_id,
                kind,
                caller: forwarded_caller.clone(),
                client_id: req.client_id.as_ref().map(|c| c.0.clone()),
                device_name: None,
                hello: None,
                is_tcp: req.is_tcp,
                desktop: desktop.clone(),
                client_ip: req.client_ip,
                rpc_id: req.rpc_id.clone(),
                method: req.method.clone(),
                params: req.params.clone(),
                deadline_ms,
            };

            match tokio::time::timeout_at(call_deadline, link.tx.send(env)).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    link.pending
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(&stream_id);
                    link.channels.remove(&key);
                    self.invalidate_for(&resource_key);
                    self.pool.evict_if_same(&target, &link);
                    if attempt == 0 && tokio::time::Instant::now() < grace_deadline {
                        continue;
                    }
                    return OpenStreamResult::Response(
                        req.rpc_id.as_ref().map(holder_unavailable_frame),
                    );
                }
                Err(_) => {
                    link.pending
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(&stream_id);
                    link.channels.remove(&key);
                    return OpenStreamResult::Response(
                        req.rpc_id
                            .as_ref()
                            .map(|id| forward_timeout_frame(id, false)),
                    );
                }
            }

            match tokio::time::timeout_at(call_deadline, reply_rx).await {
                Ok(Ok(PendingOutcome::ClientDropped)) => {
                    link.channels.remove(&key);
                    return OpenStreamResult::Response(None);
                }
                Ok(Ok(PendingOutcome::Reply(
                    reply @ (ForwardReply::ChannelOpened { .. }
                    | ForwardReply::AppSessionAttached { .. }
                    | ForwardReply::StreamOpened { .. }),
                ))) => {
                    return OpenStreamResult::Reply(Box::new(OpenStreamReply {
                        link,
                        target,
                        key,
                        registered,
                        reply,
                    }));
                }
                Ok(Ok(PendingOutcome::Reply(ForwardReply::RpcResponse(frame)))) => {
                    link.channels.remove(&key);
                    return OpenStreamResult::Response(frame.map(|v| v.to_string()));
                }
                Ok(Ok(PendingOutcome::Reply(ForwardReply::AuthRevoked { .. }))) => {
                    link.channels.remove(&key);
                    return OpenStreamResult::AuthRevoked;
                }
                Ok(Ok(PendingOutcome::Reply(ForwardReply::NotHolder))) => {
                    link.channels.remove(&key);
                    self.invalidate_for(&resource_key);
                    if attempt == 0 {
                        rejected_instance = Some(target.instance_id.clone());
                        continue;
                    }
                    return OpenStreamResult::Response(
                        req.rpc_id.as_ref().map(holder_unavailable_frame),
                    );
                }
                Ok(Ok(PendingOutcome::Reply(ForwardReply::HolderChanged))) => {
                    // Single-tenant `HolderChanged`: do NOT evict the healthy
                    // shared PeerLink used by other tenants.
                    link.channels.remove(&key);
                    self.invalidate_for(&resource_key);
                    return OpenStreamResult::Response(
                        req.rpc_id.as_ref().map(holder_changed_frame),
                    );
                }
                Ok(Ok(PendingOutcome::Reply(_)) | Err(_)) => {
                    // Unexpected reply or peer link dropped after send: evict this link.
                    link.channels.remove(&key);
                    self.invalidate_for(&resource_key);
                    self.pool.evict_if_same(&target, &link);
                    return OpenStreamResult::Response(
                        req.rpc_id.as_ref().map(holder_changed_frame),
                    );
                }
                Err(_) => {
                    link.pending
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(&stream_id);
                    link.channels.remove(&key);
                    super::channel_client::send_channel_close_nonblocking(
                        &link.tx,
                        &key,
                        &self.source_instance_id,
                    );
                    return OpenStreamResult::Response(
                        req.rpc_id
                            .as_ref()
                            .map(|id| forward_timeout_frame(id, true)),
                    );
                }
            }
        }

        OpenStreamResult::Response(req.rpc_id.as_ref().map(holder_unavailable_frame))
    }
}
