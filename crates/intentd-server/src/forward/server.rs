//! `/internal/forward` server-side WebSocket mux handler (holder side, P1).
//!
//! Runs exclusively on `HopKind::ServerPeerMtls` connections authenticated with
//! a client certificate carrying `urn:intent:peer:server` and a live
//! `X-Intent-Peer-Instance` row.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt as _, StreamExt as _};
use intent_app::tenant::ClientConnections;
use intent_core::caller::WireCredential;
use intent_core::desktop::DesktopConnection;
use intent_core::tenant_fence::TenantFence;
use intent_core::{Caller, ClientId, HostRole, PrincipalId, WorkspaceApi};
use intent_transport::forward_deadline::dropped_when_client_leaves;
use intent_transport::http_head::{reject, ParsedUpgradeHead};
use intent_transport::{constant_time_str_eq, hash_token, WsApiServer};
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Message, Role, WebSocketConfig};
use tokio_tungstenite::WebSocketStream;

use super::channel::HolderChannelRegistry;
use super::drain::PeerLinkDrain;
use super::envelope::{
    ForwardChannelKey, ForwardEnvelope, ForwardKind, ForwardReply, ForwardReplyFrame,
    ForwardedCaller, MAX_PEER_FRAME_BYTES,
};
use super::{
    DEFAULT_PEER_HEARTBEAT_INTERVAL, DEFAULT_PEER_HEARTBEAT_TIMEOUT, PEER_OUTBOUND_QUEUE_CAPACITY,
};

/// Mounted tenant handle looked up by `tenant_id` on `/internal/forward`.
#[derive(Clone)]
pub struct MountedForwardTarget {
    pub ws: Arc<WsApiServer>,
    /// Owned tenant's fence (`None` for replicas or SQLite-backed unit tests).
    pub fence: Option<TenantFence>,
    /// The tenant's client connections. A graceful stop (a close or a
    /// hand-off) closes them first, then cuts in-flight work off, and fires
    /// the fence only after that: a forwarded call that fails while they are
    /// closed lost its holder, like one that fails once the fence fired.
    pub connections: Option<ClientConnections>,
}

impl MountedForwardTarget {
    /// Whether this process stops serving the tenant: its fence fired, or a
    /// graceful stop began (its client connections closed). Before dispatch
    /// that refuses a call with `NotHolder` (nothing ran, the replica
    /// re-resolves); after dispatch it turns a lost call into
    /// `HolderChanged`.
    #[must_use]
    pub fn holder_stopping(&self) -> bool {
        self.fence.as_ref().is_some_and(TenantFence::is_fenced)
            || self
                .connections
                .as_ref()
                .is_some_and(ClientConnections::is_closed)
    }
}

/// Lookup abstraction from `tenant_id` to a mounted tenant in this process.
pub trait ForwardTargetLookup: Send + Sync + 'static {
    fn lookup_forward_target(&self, tenant_id: &str) -> Option<MountedForwardTarget>;

    /// The process's drain signal for the links it serves ([`super::drain`]).
    /// `None`: a link only ends when its peer goes away.
    fn peer_link_drain(&self) -> Option<PeerLinkDrain> {
        None
    }
}

/// Whether `outcome` is the reply a replica's pending call waits for, not a
/// later frame of an opened channel, stream or app session.
fn answers_pending_call(outcome: &ForwardReply) -> bool {
    !matches!(
        outcome,
        ForwardReply::ChannelNotify { .. }
            | ForwardReply::AppSessionNotify { .. }
            | ForwardReply::StreamNotify { .. }
            | ForwardReply::ChannelClosed { .. }
            | ForwardReply::AppSessionClosed { .. }
            | ForwardReply::StreamClosed { .. }
            | ForwardReply::Goaway { .. }
    )
}

/// How long past its own deadline the replica may still wait on a call it
/// sent: covers transit and the replica's grace on reverse calls.
///
/// Invariant: an envelope's `deadline_ms` is the longest the replica still
/// waits on it (unary and open calls send the time left to their
/// `call_deadline`; reverse calls wait at most 2 s past it). A replica that
/// waits longer than it advertises plus this margin would let
/// [`Unanswered::prune`] forget a call it still waits on, and a `Goaway` would
/// then report a possibly-run call as never run.
const ABANDONED_MARGIN: Duration = Duration::from_secs(10);

/// The opening envelopes a link read and dispatched whose answer it has not
/// written: what its `Goaway` must name ([`super::drain`]).
#[derive(Default)]
struct Unanswered {
    /// Waiting for their answer; the drain waits for these.
    awaiting: HashMap<u64, Dispatched>,
    /// Given up on by the replica (`Cancel`, `ParentConnDropped`,
    /// `ChannelClose`) but possibly still running (a detached write), and
    /// possibly still pending on the replica (a call of that connection it
    /// sent just before its `ParentConnDropped`). Named in the `Goaway`, not
    /// waited for, and forgotten once the replica cannot wait on them.
    abandoned: HashMap<u64, tokio::time::Instant>,
}

struct Dispatched {
    tenant_id: String,
    parent_conn_id: u64,
    /// After this the replica no longer waits on the call.
    expires: tokio::time::Instant,
}

impl Unanswered {
    fn dispatched(&mut self, envelope: &ForwardEnvelope) {
        let wait = Duration::from_millis(envelope.deadline_ms)
            .max(super::DEFAULT_FORWARD_TIMEOUT)
            .saturating_add(ABANDONED_MARGIN);
        self.abandoned.remove(&envelope.stream_id);
        self.awaiting.insert(
            envelope.stream_id,
            Dispatched {
                tenant_id: envelope.tenant_id.clone(),
                parent_conn_id: envelope.parent_conn_id,
                expires: tokio::time::Instant::now() + wait,
            },
        );
    }

    /// Its answer was written to the link.
    fn answered(&mut self, stream_id: u64) {
        self.awaiting.remove(&stream_id);
        self.abandoned.remove(&stream_id);
    }

    fn abandon(&mut self, stream_id: u64) {
        if let Some(call) = self.awaiting.remove(&stream_id) {
            self.abandoned.insert(stream_id, call.expires);
        }
    }

    fn abandon_if(&mut self, stream_id: u64, tenant_id: &str, parent_conn_id: u64) {
        if self
            .awaiting
            .get(&stream_id)
            .is_some_and(|c| c.tenant_id == tenant_id && c.parent_conn_id == parent_conn_id)
        {
            self.abandon(stream_id);
        }
    }

    fn abandon_conn(&mut self, tenant_id: &str, parent_conn_id: u64) {
        let ids: Vec<u64> = self
            .awaiting
            .iter()
            .filter(|(_, c)| c.tenant_id == tenant_id && c.parent_conn_id == parent_conn_id)
            .map(|(id, _)| *id)
            .collect();
        for id in ids {
            self.abandon(id);
        }
    }

    /// Forget abandoned calls the replica no longer waits on.
    fn prune(&mut self, now: tokio::time::Instant) {
        self.abandoned.retain(|_, expires| *expires > now);
    }

    fn waiting_for_answers(&self) -> bool {
        !self.awaiting.is_empty()
    }

    fn may_have_run(mut self) -> Vec<u64> {
        self.prune(tokio::time::Instant::now());
        let mut ids: Vec<u64> = self
            .awaiting
            .into_keys()
            .chain(self.abandoned.into_keys())
            .collect();
        ids.sort_unstable();
        ids
    }
}

/// Why the link loop ended.
enum LinkEnd {
    /// The peer went away, or the link failed.
    Lost,
    /// The process drained the link: send `Goaway`, then close.
    Drained,
}

struct InflightEntry {
    tenant_id: String,
    parent_conn_id: u64,
    abort: AbortHandle,
    /// Detach instead of aborting on `Cancel`, `ParentConnDropped` or
    /// peer-link loss: a forwarded unary call of a method that is not
    /// read-only (`forward_deadline::dropped_when_client_leaves`).
    detach: bool,
}

impl InflightEntry {
    fn new(tenant_id: String, parent_conn_id: u64, abort: AbortHandle) -> Self {
        Self {
            tenant_id,
            parent_conn_id,
            abort,
            detach: false,
        }
    }

    /// Stop tracking the forwarded work. A detached unary call runs to
    /// completion with its reply discarded, as a direct connection's handler
    /// does when its client disconnects (no client RPC cancels a unary call
    /// there): dropping it mid-await could leave a half-done write a direct
    /// disconnect never would. A read-only call and other kinds (channel,
    /// stream and app-session opens, reverse calls) are aborted.
    fn cancel(self) {
        if !self.detach {
            self.abort.abort();
        }
    }
}

/// Complete the HTTP/1.1 WebSocket upgrade on `/internal/forward` and drive the
/// multiplexed unary forwarding loop for one authenticated server peer.
///
/// # Errors
/// Propagates underlying I/O errors during the upgrade handshake.
pub async fn handle_internal_forward_ws<S>(
    mut stream: S,
    head: ParsedUpgradeHead,
    peer_instance: String,
    targets: Arc<dyn ForwardTargetLookup>,
) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let Some(ws_key) = head.ws_key.as_deref() else {
        return reject(&mut stream, 400, "Bad Request").await;
    };
    let accept = derive_accept_key(ws_key.as_bytes());
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;

    let mut cfg = WebSocketConfig::default();
    cfg.max_message_size = Some(MAX_PEER_FRAME_BYTES);
    cfg.max_frame_size = Some(MAX_PEER_FRAME_BYTES);
    let ws = WebSocketStream::from_raw_socket(stream, Role::Server, Some(cfg)).await;
    drive_forward_peer(ws, peer_instance, targets).await;
    Ok(())
}

pub async fn drive_forward_peer<S>(
    ws: WebSocketStream<S>,
    peer_instance: String,
    targets: Arc<dyn ForwardTargetLookup>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sink, mut stream) = ws.split();
    let (out_tx, mut out_rx) = mpsc::channel::<ForwardReplyFrame>(PEER_OUTBOUND_QUEUE_CAPACITY);
    let inflight: Arc<Mutex<HashMap<u64, InflightEntry>>> = Arc::new(Mutex::new(HashMap::new()));
    let channels = Arc::new(HolderChannelRegistry::default());

    let mut ping_interval = tokio::time::interval(DEFAULT_PEER_HEARTBEAT_INTERVAL);
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_activity = Instant::now();
    let mut unanswered = Unanswered::default();
    let mut drain = targets.peer_link_drain().map(|d| d.register());
    let mut drain_deadline: Option<tokio::time::Instant> = None;

    tracing::info!(peer_instance = %peer_instance, "accepted /internal/forward peer link");

    let end = loop {
        if drain_deadline.is_some() && !unanswered.waiting_for_answers() {
            break LinkEnd::Drained;
        }
        tokio::select! {
            grace = async {
                match drain.as_mut() {
                    Some(handle) => handle.began().await,
                    None => std::future::pending().await,
                }
            }, if drain_deadline.is_none() => {
                drain_deadline = Some(tokio::time::Instant::now() + grace);
            }
            () = async {
                match drain_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => {
                break LinkEnd::Drained;
            }
            _ = ping_interval.tick() => {
                unanswered.prune(tokio::time::Instant::now());
                if last_activity.elapsed() > DEFAULT_PEER_HEARTBEAT_TIMEOUT {
                    tracing::warn!(
                        peer_instance = %peer_instance,
                        "closing /internal/forward peer link after heartbeat timeout"
                    );
                    break LinkEnd::Lost;
                }
                if sink.send(Message::Ping(Vec::new().into())).await.is_err() {
                    break LinkEnd::Lost;
                }
            }
            Some(reply) = out_rx.recv() => {
                let Ok(text) = serde_json::to_string(&reply) else {
                    continue;
                };
                if text.len() > MAX_PEER_FRAME_BYTES {
                    tracing::error!(
                        peer_instance = %peer_instance,
                        stream_id = reply.stream_id,
                        bytes = text.len(),
                        "oversized /internal/forward reply frame; sending -32010 error"
                    );
                    let fallback = ForwardReplyFrame {
                        stream_id: reply.stream_id,
                        outcome: ForwardReply::RpcResponse(Some(json!({
                            "jsonrpc": "2.0",
                            "id": Value::Null,
                            "error": {
                                "code": -32010,
                                "message": "Oversized response",
                            }
                        }))),
                    };
                    if let Ok(fallback_text) = serde_json::to_string(&fallback) {
                        if sink.send(Message::Text(fallback_text.into())).await.is_err() {
                            break LinkEnd::Lost;
                        }
                        if answers_pending_call(&reply.outcome) {
                            unanswered.answered(reply.stream_id);
                        }
                    }
                    continue;
                }
                if sink.send(Message::Text(text.into())).await.is_err() {
                    break LinkEnd::Lost;
                }
                if answers_pending_call(&reply.outcome) {
                    unanswered.answered(reply.stream_id);
                }
            }
            incoming = stream.next() => match incoming {
                Some(Ok(Message::Text(text))) => {
                    last_activity = Instant::now();
                    let Ok(envelope) = serde_json::from_str::<ForwardEnvelope>(&text) else {
                        tracing::warn!(
                            peer_instance = %peer_instance,
                            "malformed ForwardEnvelope on /internal/forward; closing peer link"
                        );
                        break LinkEnd::Lost;
                    };
                    let opens = matches!(
                        envelope.kind,
                        ForwardKind::Unary
                            | ForwardKind::StreamOpen
                            | ForwardKind::ChannelOpen
                            | ForwardKind::AppSessionAttach
                            | ForwardKind::ReverseCall
                    );
                    if opens {
                        // A draining link dispatches nothing new: the
                        // replica may retry what it refuses here.
                        if drain.as_ref().is_some_and(|d| d.grace().is_some()) {
                            let refused = ForwardReplyFrame {
                                stream_id: envelope.stream_id,
                                outcome: ForwardReply::NotHolder,
                            };
                            let Ok(text) = serde_json::to_string(&refused) else {
                                continue;
                            };
                            if sink.send(Message::Text(text.into())).await.is_err() {
                                break LinkEnd::Lost;
                            }
                            continue;
                        }
                        unanswered.dispatched(&envelope);
                    }
                    match envelope.kind {
                        ForwardKind::Unary => {
                            let stream_id = envelope.stream_id;
                            let parent_conn_id = envelope.parent_conn_id;
                            let tenant_id = envelope.tenant_id.clone();
                            let targets = targets.clone();
                            let out_tx = out_tx.clone();
                            let inflight_ref = inflight.clone();
                            let channels_ref = channels.clone();
                            let key = ForwardChannelKey {
                                tenant_id: tenant_id.clone(),
                                parent_conn_id,
                                stream_id,
                            };
                            channels.begin_pending(key.clone());
                            let detach = !dropped_when_client_leaves(&envelope.method);
                            // Hold the lock across spawn + insert so a fast-completing
                            // task cannot remove before insert and leak the entry;
                            // abort any superseded task on duplicate stream_id.
                            let mut guard = inflight
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            let handle = tokio::spawn(async move {
                                let outcome = handle_unary_envelope(
                                    envelope,
                                    targets.as_ref(),
                                    &channels_ref,
                                )
                                .await;
                                channels_ref.finish_pending(&key);
                                inflight_ref
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .remove(&stream_id);
                                let _ = out_tx
                                    .send(ForwardReplyFrame { stream_id, outcome })
                                    .await;
                            });
                            if let Some(prev) = guard.insert(
                                stream_id,
                                InflightEntry {
                                    detach,
                                    ..InflightEntry::new(
                                        tenant_id,
                                        parent_conn_id,
                                        handle.abort_handle(),
                                    )
                                },
                            ) {
                                prev.cancel();
                            }
                        }
                        ForwardKind::StreamOpen => {
                            let stream_id = envelope.stream_id;
                            let parent_conn_id = envelope.parent_conn_id;
                            let tenant_id = envelope.tenant_id.clone();
                            let targets = targets.clone();
                            let out_tx = out_tx.clone();
                            let inflight_ref = inflight.clone();
                            let channels_ref = channels.clone();
                            let key = ForwardChannelKey {
                                tenant_id: tenant_id.clone(),
                                parent_conn_id,
                                stream_id,
                            };
                            channels.begin_pending(key.clone());
                            let mut guard = inflight
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            let handle = tokio::spawn(async move {
                                Arc::clone(&channels_ref)
                                    .handle_stream_open(envelope, targets, out_tx)
                                    .await;
                                channels_ref.finish_pending(&key);
                                inflight_ref
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .remove(&stream_id);
                            });
                            if let Some(prev) = guard.insert(
                                stream_id,
                                InflightEntry::new(tenant_id, parent_conn_id, handle.abort_handle()),
                            ) {
                                prev.cancel();
                            }
                        }
                        ForwardKind::ChannelOpen => {
                            let stream_id = envelope.stream_id;
                            let parent_conn_id = envelope.parent_conn_id;
                            let tenant_id = envelope.tenant_id.clone();
                            let targets = targets.clone();
                            let out_tx = out_tx.clone();
                            let inflight_ref = inflight.clone();
                            let channels_ref = channels.clone();
                            let key = ForwardChannelKey {
                                tenant_id: tenant_id.clone(),
                                parent_conn_id,
                                stream_id,
                            };
                            channels.begin_pending(key.clone());
                            let mut guard = inflight
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            let handle = tokio::spawn(async move {
                                Arc::clone(&channels_ref)
                                    .handle_channel_open(envelope, targets, out_tx)
                                    .await;
                                channels_ref.finish_pending(&key);
                                inflight_ref
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .remove(&stream_id);
                            });
                            if let Some(prev) = guard.insert(
                                stream_id,
                                InflightEntry::new(tenant_id, parent_conn_id, handle.abort_handle()),
                            ) {
                                prev.cancel();
                            }
                        }
                        ForwardKind::AppSessionAttach => {
                            let stream_id = envelope.stream_id;
                            let parent_conn_id = envelope.parent_conn_id;
                            let tenant_id = envelope.tenant_id.clone();
                            let targets = targets.clone();
                            let out_tx = out_tx.clone();
                            let inflight_ref = inflight.clone();
                            let channels_ref = channels.clone();
                            let key = ForwardChannelKey {
                                tenant_id: tenant_id.clone(),
                                parent_conn_id,
                                stream_id,
                            };
                            channels.begin_pending(key.clone());
                            let mut guard = inflight
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            let handle = tokio::spawn(async move {
                                Arc::clone(&channels_ref)
                                    .handle_app_session_attach(envelope, targets, out_tx)
                                    .await;
                                channels_ref.finish_pending(&key);
                                inflight_ref
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .remove(&stream_id);
                            });
                            if let Some(prev) = guard.insert(
                                stream_id,
                                InflightEntry::new(tenant_id, parent_conn_id, handle.abort_handle()),
                            ) {
                                prev.cancel();
                            }
                        }
                        ForwardKind::AppSessionFrame => {
                            let key = ForwardChannelKey {
                                tenant_id: envelope.tenant_id,
                                parent_conn_id: envelope.parent_conn_id,
                                stream_id: envelope.stream_id,
                            };
                            if let Some(raw) = envelope.params.as_str() {
                                channels.forward_app_frame(&key, raw.to_owned(), &out_tx);
                            }
                        }
                        ForwardKind::ChannelClose => {
                            let key = ForwardChannelKey {
                                tenant_id: envelope.tenant_id,
                                parent_conn_id: envelope.parent_conn_id,
                                stream_id: envelope.stream_id,
                            };
                            unanswered.abandon_if(
                                key.stream_id,
                                &key.tenant_id,
                                key.parent_conn_id,
                            );
                            {
                                let mut guard = inflight
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                                let matches = guard.get(&key.stream_id).is_some_and(|e| {
                                    e.tenant_id == key.tenant_id
                                        && e.parent_conn_id == key.parent_conn_id
                                });
                                if matches {
                                    if let Some(entry) = guard.remove(&key.stream_id) {
                                        entry.cancel();
                                    }
                                }
                            }
                            channels.close_channel(&key);
                        }
                        ForwardKind::Cancel => {
                            unanswered.abandon(envelope.stream_id);
                            let entry = inflight
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .remove(&envelope.stream_id);
                            if let Some(entry) = entry {
                                entry.cancel();
                            }
                        }
                        ForwardKind::ParentConnDropped => {
                            let target_conn = envelope.parent_conn_id;
                            if target_conn == 0 {
                                continue;
                            }
                            let target_tenant = envelope.tenant_id.as_str();
                            unanswered.abandon_conn(target_tenant, target_conn);
                            {
                                let mut guard = inflight
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                                let to_drop: Vec<u64> = guard
                                    .iter()
                                    .filter_map(|(sid, entry)| {
                                        (entry.tenant_id == target_tenant
                                            && entry.parent_conn_id == target_conn)
                                            .then_some(*sid)
                                    })
                                    .collect();
                                for sid in to_drop {
                                    if let Some(entry) = guard.remove(&sid) {
                                        entry.cancel();
                                    }
                                }
                            }
                            channels.drop_parent_conn(target_tenant, target_conn);
                        }
                        ForwardKind::ReverseCall => {
                            let stream_id = envelope.stream_id;
                            let tenant_id = envelope.tenant_id.clone();
                            let targets = targets.clone();
                            let out_tx = out_tx.clone();
                            let inflight_ref = inflight.clone();
                            let mut guard = inflight
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            let handle = tokio::spawn(async move {
                                let outcome = super::reverse::handle_reverse_call_envelope(
                                    envelope,
                                    targets.as_ref(),
                                )
                                .await;
                                inflight_ref
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .remove(&stream_id);
                                let _ = out_tx
                                    .send(ForwardReplyFrame { stream_id, outcome })
                                    .await;
                            });
                            if let Some(prev) = guard.insert(
                                stream_id,
                                InflightEntry::new(tenant_id, 0, handle.abort_handle()),
                            ) {
                                prev.cancel();
                            }
                        }
                    }
                }
                Some(Ok(Message::Ping(payload))) => {
                    last_activity = Instant::now();
                    if sink.send(Message::Pong(payload)).await.is_err() {
                        break LinkEnd::Lost;
                    }
                }
                Some(Ok(Message::Pong(_) | Message::Binary(_) | Message::Frame(_))) => {
                    last_activity = Instant::now();
                }
                Some(Ok(Message::Close(_)) | Err(_)) | None => break LinkEnd::Lost,
            }
        }
    };

    if matches!(end, LinkEnd::Drained) {
        // Nothing is read past this point, so every envelope the replica
        // still waits on and this frame does not name was never dispatched.
        let may_have_run = unanswered.may_have_run();
        tracing::info!(
            peer_instance = %peer_instance,
            may_have_run = may_have_run.len(),
            "draining /internal/forward peer link"
        );
        let goaway = ForwardReplyFrame {
            stream_id: 0,
            outcome: ForwardReply::Goaway { may_have_run },
        };
        if let Ok(text) = serde_json::to_string(&goaway) {
            if sink.send(Message::Text(text.into())).await.is_ok() {
                let _ = sink.close().await;
            }
        }
    }

    // Abort every remaining in-flight forwarded task and channel when the peer drops.
    {
        let mut guard = inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (_, entry) in guard.drain() {
            entry.cancel();
        }
    }
    channels.drop_all();
    tracing::info!(peer_instance = %peer_instance, "closed /internal/forward peer link");
    // The process's drain waits for this: count the link closed only now.
    drop(drain);
}

pub(crate) struct VerifiedCaller {
    pub(crate) target: MountedForwardTarget,
    pub(crate) api: Arc<dyn WorkspaceApi>,
    pub(crate) caller: Caller,
    pub(crate) credential: WireCredential,
    pub(crate) desktop: Option<DesktopConnection>,
    pub(crate) principal_id: PrincipalId,
}

/// Pre-dispatch holdership, one-hop, and caller credential/membership check
/// shared by unary RPCs, forwarded channels, and forwarded app sessions.
pub(crate) async fn verify_forwarded_caller(
    envelope: &ForwardEnvelope,
    targets: &dyn ForwardTargetLookup,
) -> Result<VerifiedCaller, ForwardReply> {
    // 1. Pre-dispatch holdership & one-hop check (§13.2, §13.3):
    //    Only this pre-dispatch check may return `NotHolder`.
    let Some(target) = targets.lookup_forward_target(&envelope.tenant_id) else {
        return Err(ForwardReply::NotHolder);
    };
    let Some(api) = target.ws.api().cloned() else {
        return Err(ForwardReply::NotHolder);
    };
    // One-hop rule (§13.2): a replica / stale holder NEVER forwards a received
    // envelope; it immediately returns `NotHolder`.
    if api.is_replica() {
        return Err(ForwardReply::NotHolder);
    }
    if target.holder_stopping() {
        return Err(ForwardReply::NotHolder);
    }
    // A cloud tenant admits only Intent cloud sign-ins (monorepo cloud
    // accounts design §6.8): no forwarded call may carry the legacy owner
    // token or a per-principal credential, whatever the holder's store still
    // holds, and no other tenant admits a cloud sign-in.
    let cloud_caller = matches!(envelope.caller, ForwardedCaller::Cloud { .. });
    if api.tenant_kind().is_cloud() != cloud_caller {
        return Err(ForwardReply::AuthRevoked {
            reason: if cloud_caller {
                "only a cloud tenant admits a cloud sign-in".to_owned()
            } else {
                "a cloud tenant admits no legacy or per-principal credential".to_owned()
            },
        });
    }

    // 2. Re-verify caller credential & membership against the holder's store on
    //    every call (P0 §2.3). If the holder began stopping during the store
    //    read, return `NotHolder` (pre-dispatch) instead of kicking the client with
    //    `AuthRevoked`.
    let (caller, credential, verified_principal) = match &envelope.caller {
        ForwardedCaller::Principal {
            principal_id,
            host_role,
            token_hash,
        } => {
            let current = api
                .replica_credential_current(principal_id.clone(), token_hash.clone(), *host_role)
                .await;
            match current {
                Ok(true) => {}
                Err(_) if target.holder_stopping() => {
                    return Err(ForwardReply::NotHolder);
                }
                Ok(false) | Err(_) => {
                    return Err(ForwardReply::AuthRevoked {
                        reason: "principal credential revoked or host role changed".to_owned(),
                    });
                }
            }
            let caller = Caller::Wire {
                principal_id: principal_id.clone(),
                host_role: *host_role,
            };
            let cred = WireCredential::Principal {
                principal_id: principal_id.clone(),
                token_hash: token_hash.clone(),
            };
            (caller, cred, principal_id.clone())
        }
        ForwardedCaller::LegacyOwner {
            principal_id,
            token_hash,
        } => {
            let Some(token_store) = target.ws.token_store() else {
                return Err(ForwardReply::AuthRevoked {
                    reason: "holder has no token store for legacy credential".to_owned(),
                });
            };
            let Some(stored) = token_store.load_token().await else {
                if target.holder_stopping() {
                    return Err(ForwardReply::NotHolder);
                }
                return Err(ForwardReply::AuthRevoked {
                    reason: "holder legacy token unavailable".to_owned(),
                });
            };
            if !constant_time_str_eq(&hash_token(&stored), token_hash) {
                return Err(ForwardReply::AuthRevoked {
                    reason: "legacy owner token rotated or invalid".to_owned(),
                });
            }
            match api.primary_principal_id().await {
                Ok(primary) if primary == *principal_id => {}
                Err(_) if target.holder_stopping() => {
                    return Err(ForwardReply::NotHolder);
                }
                Ok(_) | Err(_) => {
                    return Err(ForwardReply::AuthRevoked {
                        reason: "legacy owner principal mismatch".to_owned(),
                    });
                }
            }
            let caller = Caller::Wire {
                principal_id: principal_id.clone(),
                host_role: HostRole::Owner,
            };
            let cred = WireCredential::Legacy {
                principal_id: principal_id.clone(),
                authority: token_store.legacy_authority(stored),
            };
            (caller, cred, principal_id.clone())
        }
        ForwardedCaller::Cloud {
            principal_id,
            host_role,
            session,
        } => {
            // The session names the tenant it was admitted on: never let it
            // run on another (its revocations would not match there).
            if session.tenant != envelope.tenant_id {
                return Err(ForwardReply::AuthRevoked {
                    reason: "cloud session for another tenant".to_owned(),
                });
            }
            let current = api
                .cloud_credential_current(principal_id.clone(), session.clone(), *host_role)
                .await;
            match current {
                Ok(true) => {}
                Err(_) if target.holder_stopping() => {
                    return Err(ForwardReply::NotHolder);
                }
                Ok(false) | Err(_) => {
                    return Err(ForwardReply::AuthRevoked {
                        reason: "cloud session revoked or host role changed".to_owned(),
                    });
                }
            }
            let caller = Caller::Wire {
                principal_id: principal_id.clone(),
                host_role: *host_role,
            };
            let cred = WireCredential::Cloud {
                principal_id: principal_id.clone(),
                session: session.clone(),
            };
            (caller, cred, principal_id.clone())
        }
        ForwardedCaller::App { .. } | ForwardedCaller::UnauthenticatedInvite => {
            return Err(ForwardReply::AuthRevoked {
                reason: "caller kind is not permitted on /internal/forward".to_owned(),
            });
        }
    };

    // Verify DesktopConnection principal matches the authenticated caller (P0 §2.3).
    let desktop = match &envelope.desktop {
        Some(d) => {
            if d.principal_id != verified_principal {
                return Err(ForwardReply::AuthRevoked {
                    reason: "desktop connection principal does not match caller".to_owned(),
                });
            }
            Some(DesktopConnection {
                client_id: ClientId(d.client_id.clone()),
                principal_id: d.principal_id.clone(),
                connection_epoch: d.connection_epoch.clone(),
            })
        }
        None => None,
    };

    // 3. Final pre-dispatch fence check (in case the fence fired while
    //    re-verifying the credential in Postgres). Still zero side effects.
    if target.holder_stopping() {
        return Err(ForwardReply::NotHolder);
    }

    Ok(VerifiedCaller {
        target,
        api,
        caller,
        credential,
        desktop,
        principal_id: verified_principal,
    })
}

async fn handle_unary_envelope(
    envelope: ForwardEnvelope,
    targets: &dyn ForwardTargetLookup,
    channels: &HolderChannelRegistry,
) -> ForwardReply {
    let verified = match verify_forwarded_caller(&envelope, targets).await {
        Ok(v) => v,
        Err(reply) => return reply,
    };

    // 4. Reconstruct the JSON-RPC frame cleanly from `method`, `params`, `rpc_id`.
    let raw_request =
        build_jsonrpc_frame(&envelope.method, &envelope.params, envelope.rpc_id.as_ref());
    let client_id = envelope.client_id.map(ClientId);

    // 5. Dispatch (side effects may occur from this point on!).
    //    `is_tcp` is unconditionally clamped to `true` on `/internal/forward`
    //    so a remote peer can never pass `!is_tcp_connection()` local-only guards.
    //    Past `deadline_ms` a read-only call is dropped (the replica has
    //    answered `forward-timeout`); any other call runs to completion as it
    //    would for a direct client that went away, and the replica discards
    //    its late reply.
    let drop_on_deadline = dropped_when_client_leaves(&envelope.method);
    let dispatch = verified.target.ws.dispatch_forwarded_unary_with_sessions(
        &raw_request,
        verified.caller,
        Some(verified.credential),
        verified.desktop,
        client_id,
        envelope.hello.map(Into::into),
        true,
    );
    let dispatched = if drop_on_deadline {
        let deadline = Duration::from_millis(envelope.deadline_ms.max(1));
        tokio::time::timeout(deadline, dispatch).await.map_err(drop)
    } else {
        Ok(dispatch.await)
    };

    // A stopping holder (drained or fenced) lost the call: whatever it did is
    // unknown to the replica.
    let holder_stopping = verified.target.holder_stopping();
    match dispatched {
        Ok((frame, opened_sessions)) => {
            if !opened_sessions.is_empty() {
                let key = ForwardChannelKey {
                    tenant_id: envelope.tenant_id,
                    parent_conn_id: envelope.parent_conn_id,
                    stream_id: envelope.stream_id,
                };
                channels.record_opened_app_sessions(&key, &verified.api, opened_sessions);
            }
            let parsed = frame
                .as_deref()
                .and_then(|s| serde_json::from_str::<Value>(s).ok());
            let missing_reply_on_fence =
                holder_stopping && parsed.is_none() && envelope.rpc_id.is_some();
            let error_on_fence =
                holder_stopping && parsed.as_ref().is_some_and(|v| v.get("error").is_some());
            if missing_reply_on_fence || error_on_fence {
                // Loss of holdership after dispatch maps to `HolderChanged`,
                // NEVER `NotHolder` (§13.3).
                return ForwardReply::HolderChanged;
            }
            ForwardReply::RpcResponse(parsed)
        }
        Err(()) => {
            if holder_stopping {
                ForwardReply::HolderChanged
            } else {
                // Let the replica's own post-send timeout handle deadline expiry
                // or report a holder-side timeout as unknown outcome.
                ForwardReply::RpcResponse(envelope.rpc_id.as_ref().and_then(|id| {
                    serde_json::from_str(&super::envelope::forward_timeout_frame(id, true)).ok()
                }))
            }
        }
    }
}

pub(crate) fn build_jsonrpc_frame(method: &str, params: &Value, rpc_id: Option<&Value>) -> String {
    let mut obj = serde_json::Map::new();
    obj.insert("jsonrpc".to_owned(), json!("2.0"));
    if let Some(id) = rpc_id {
        obj.insert("id".to_owned(), id.clone());
    }
    obj.insert("method".to_owned(), json!(method));
    if !params.is_null() {
        obj.insert("params".to_owned(), params.clone());
    }
    Value::Object(obj).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope(stream_id: u64, parent_conn_id: u64, deadline_ms: u64) -> ForwardEnvelope {
        ForwardEnvelope {
            tenant_id: "alpha".to_owned(),
            source_instance_id: "replica".to_owned(),
            stream_id,
            parent_conn_id,
            kind: ForwardKind::Unary,
            caller: ForwardedCaller::UnauthenticatedInvite,
            client_id: None,
            device_name: None,
            is_tcp: true,
            desktop: None,
            client_ip: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            rpc_id: None,
            method: "host.exec".to_owned(),
            params: Value::Null,
            deadline_ms,
            hello: None,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn abandoned_calls_are_named_until_the_replica_stops_waiting() {
        let mut calls = Unanswered::default();
        calls.dispatched(&envelope(1, 10, 1_000));
        calls.dispatched(&envelope(2, 10, 1_000));
        calls.dispatched(&envelope(3, 20, 1_000));
        calls.dispatched(&envelope(4, 20, 1_000));

        calls.abandon_conn("alpha", 10);
        calls.abandon(3);
        calls.abandon_if(4, "alpha", 99);
        assert!(calls.waiting_for_answers(), "4 was not abandoned");
        calls.answered(4);
        assert!(
            !calls.waiting_for_answers(),
            "abandoned calls hold up no drain"
        );
        calls.answered(2);

        let mut named: Vec<u64> = calls.abandoned.keys().copied().collect();
        named.sort_unstable();
        assert_eq!(named, [1, 3], "named while the replica may wait");

        // The replica waits at least the default forward timeout plus margin.
        tokio::time::advance(super::super::DEFAULT_FORWARD_TIMEOUT + ABANDONED_MARGIN).await;
        calls.prune(tokio::time::Instant::now());
        assert!(calls.may_have_run().is_empty(), "forgotten once it cannot");
    }
}
