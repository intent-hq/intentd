//! Transport-agnostic connection orchestration (§6, §16).
//!
//! The per-connection subscription registry and frame routing shared by every
//! listener (UDS in [`crate::listener`], WSS in [`crate::ws`]). Both transports
//! read newline/`Text` frames, run the `events.` fast-path before the JSON-RPC
//! dispatcher, push `events.event` notifications over the same connection, and
//! drop all subscriptions when the connection closes — so the wire result is
//! identical regardless of transport. The only difference is framing, which the
//! transports handle by draining the two-lane outbound queue
//! ([`OutboundSender`] / [`OutboundReceiver`], priority lane first).

use intent_core::events::{
    AGENT_MESSAGE, AGENT_STREAM_END, AGENT_TOOL_CALL, AGENT_UPDATED, CHAT_STREAM_DELTA,
    NOTE_CREATED, NOTE_DELETED, NOTE_UPDATED, WORKSPACE_UPDATED,
};
use intent_core::{
    AgentId, ClientId, Event, NoteId, WorkspaceApi, WorkspaceId, SLIM_PAGE_BUDGET_BYTES,
};
use intent_services::{Delivery, EventBus, Subscription, SubscriptionFilter};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use tokio::sync::{mpsc, OwnedSemaphorePermit};
use tokio::task::JoinHandle;
use tracing::Instrument;

mod presence_focus;
pub(crate) mod recovery;

use crate::browser;
use crate::catalog;
use crate::client;
use crate::conflate::{self, ChatItem, ConflationBuffer, Enqueue, EventItem};
use crate::control::{self, SystemControl};
use crate::drafts;
use crate::events::{self, FastPath};
use crate::host;
use crate::panic_guard;
use crate::presence;
use crate::reverse::{PrimaryReverseGuard, ReverseChannel};
use crate::router::{
    check_envelope, handle_message, EnvelopeCheck, RPC_DISPATCH_SPAN_NAME, RPC_DISPATCH_SPAN_TARGET,
};
use crate::rpc_limit::{Overloaded, RpcLimiter, OVERLOAD_ERROR_CODE, OVERLOAD_ERROR_MESSAGE};
use crate::subscriptions::{self, Channel, SubFastPath};

/// Capacity of the per-connection **priority** outbound lane (RPC responses,
/// error frames, reverse-RPC requests). Deliberately larger than
/// [`BULK_CAPACITY`]: a saturated bulk lane must not be able to starve
/// latency-critical frames of queue headroom, so response/reverse-RPC bursts
/// only feel backpressure after 4x the bulk depth.
pub(crate) const PRIORITY_CAPACITY: usize = 1024;

/// Capacity of the per-connection **bulk** outbound lane (`events.event`
/// notifications, `subscription.push` frames). Kept small so a slow consumer
/// applies backpressure to event forwarders early, while the priority lane
/// stays open for responses.
pub(crate) const BULK_CAPACITY: usize = 256;

/// Per-connection outbound frame queue, split into two lanes:
///
/// - **priority** — JSON-RPC responses (fast-path and dispatcher), error
///   frames, daemon-initiated reverse-RPC requests, and `chat.subscribe` seq-0
///   snapshots. Latency-critical: a client awaiting `host.status` or opening a
///   chat transcript must not sit behind megabytes of event traffic or be
///   preempted by unrelated background catalog RPCs.
/// - **bulk** — `events.event` notifications and non-initial `subscription.push`
///   frames (live streaming deltas, progressive history, recovery snapshots)
///   pushed by forwarder tasks. High-volume, throughput-bound.
///
/// The transports drain both lanes through [`OutboundReceiver::recv`], which
/// always empties the priority lane before taking a bulk frame, so an RPC
/// response overtakes queued event traffic even on a saturated link. Frames
/// within one lane keep FIFO order, which preserves the per-subscription
/// invariants (response before first push, strictly monotonic `seq`): the
/// `{ subscriptionId }` response is enqueued on the priority lane before the
/// forwarder is spawned, a `chat.subscribe` seq-0 snapshot follows it on the
/// priority lane before the forwarder enters its live loop, and every
/// subsequent delta travels on the bulk lane (which only drains once priority
/// is empty).
#[derive(Clone)]
pub(crate) struct OutboundSender {
    priority: mpsc::Sender<crate::OutboundFrame>,
    bulk: mpsc::Sender<crate::OutboundFrame>,
    shutdown: Option<RpcLimiter>,
    pub(crate) recovery: recovery::Output,
}

impl OutboundSender {
    /// Queue a latency-critical frame (RPC response / error / reverse
    /// request). `Err` means the connection's writer is gone.
    pub(crate) async fn send_priority(&self, frame: String) -> Result<(), ()> {
        match self.priority.try_send(frame.into()) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(()),
            Err(mpsc::error::TrySendError::Full(frame)) => tokio::select! {
                () = self.shutdown_requested() => Err(()),
                result = self.priority.send(frame) => result.map_err(|_| ()),
            },
        }
    }

    async fn shutdown_requested(&self) {
        match &self.shutdown {
            Some(shutdown) => shutdown.closed().await,
            None => std::future::pending().await,
        }
    }

    /// Queue a bulk frame (event notification / subscription push). `Err`
    /// means the connection's writer is gone.
    pub(crate) async fn send_bulk(&self, frame: String) -> Result<(), ()> {
        tokio::select! {
            biased;
            () = self.recovery.cancelled() => Err(()),
            result = self.bulk.send(frame.into()) => result.map_err(|_| ()),
        }
    }

    /// Reserve one slot on the priority lane, waiting for space when the
    /// lane is full. The returned permit makes the eventual send
    /// non-blocking, so a spawned slow-path task can enqueue its response
    /// without parking outside the bounded lane — the reservation is the
    /// backpressure point, applied on the read loop BEFORE a limiter slot is
    /// claimed (see [`finish_slow_path_rpc`]). `Err` means the connection's
    /// writer is gone.
    pub(crate) async fn reserve_priority(
        &self,
    ) -> Result<mpsc::OwnedPermit<crate::OutboundFrame>, ()> {
        tokio::select! {
            () = self.shutdown_requested() => Err(()),
            result = self.priority.clone().reserve_owned() => result.map_err(|_| ()),
        }
    }

    /// Whether the writer has stopped draining (both lanes closed together;
    /// checking one suffices).
    pub(crate) fn is_closed(&self) -> bool {
        self.recovery.is_closed() || self.priority.is_closed()
    }

    /// Whether the priority lane holds neither a queued frame nor a reserved
    /// slot. A slow-path RPC reserves its slot on the read loop before it is
    /// spawned (see [`finish_slow_path_rpc`]), so `true` means no RPC response
    /// is queued or still in flight for this connection.
    pub(crate) fn priority_idle(&self) -> bool {
        self.priority.capacity() == self.priority.max_capacity()
    }

    /// The priority-lane sender for collaborators that only ever send
    /// latency-critical frames (the reverse-RPC channel).
    pub(crate) fn priority_sender(&self) -> mpsc::Sender<crate::OutboundFrame> {
        self.priority.clone()
    }

    /// The bulk-lane sender for the subscription forwarders, which only ever
    /// send bulk frames and need `reserve` / `try_reserve` on the lane for
    /// backpressure conflation (see [`crate::conflate`]).
    pub(crate) fn bulk_sender(&self) -> mpsc::Sender<crate::OutboundFrame> {
        self.bulk.clone()
    }
}

/// Receiving half of the two-lane outbound queue; owned by the transport
/// writer.
pub(crate) struct OutboundReceiver {
    pub(crate) priority: mpsc::Receiver<crate::OutboundFrame>,
    pub(crate) bulk: mpsc::Receiver<crate::OutboundFrame>,
    stashed_bulk: Option<crate::OutboundFrame>,
    priority_open: bool,
    bulk_open: bool,
}

impl OutboundReceiver {
    pub(crate) async fn recv_priority(&mut self) -> Option<crate::OutboundFrame> {
        self.priority.recv().await
    }
    /// Next frame to write, priority lane first. Empties the priority lane
    /// before taking a bulk frame; when both lanes are idle, waits on both
    /// (biased toward priority). If a sender enqueues on priority and then on
    /// bulk between polling the two select arms, the post-bulk synchronous
    /// `priority.try_recv()` check catches the priority frame and stashes the
    /// bulk frame in FIFO order so cross-lane order (`ACK -> seq-0 -> seq-1+`)
    /// is never inverted. Returns `None` once every sender is dropped and both
    /// lanes are drained. Cancel-safe: no frame is lost when the caller races
    /// this against other select arms.
    pub(crate) async fn recv(&mut self) -> Option<crate::OutboundFrame> {
        self.recv_with_bulk_gate(&mut None).await
    }

    pub(crate) async fn recv_with_bulk_gate(
        &mut self,
        gate: &mut Option<tokio::sync::watch::Receiver<bool>>,
    ) -> Option<crate::OutboundFrame> {
        async fn wait_gate(gate: &mut Option<tokio::sync::watch::Receiver<bool>>) -> bool {
            match gate {
                Some(gate) => gate.wait_for(|open| *open).await.is_ok(),
                None => true,
            }
        }
        async fn bulk(
            rx: &mut mpsc::Receiver<crate::OutboundFrame>,
            gate: &mut Option<tokio::sync::watch::Receiver<bool>>,
        ) -> Option<crate::OutboundFrame> {
            if !wait_gate(gate).await {
                return None;
            }
            rx.recv().await
        }
        loop {
            // Drain whatever is already queued on the priority lane first.
            if self.priority_open {
                match self.priority.try_recv() {
                    Ok(frame) => return Some(frame),
                    Err(mpsc::error::TryRecvError::Empty) => {}
                    Err(mpsc::error::TryRecvError::Disconnected) => self.priority_open = false,
                }
            }
            if self.stashed_bulk.is_some() {
                if self.priority_open {
                    tokio::select! {
                        biased;
                        frame = self.priority.recv() => match frame {
                            Some(frame) => return Some(frame),
                            None => self.priority_open = false,
                        },
                        open = wait_gate(gate) => {
                            if !open {
                                self.stashed_bulk = None;
                                self.bulk_open = false;
                                continue;
                            }
                            match self.priority.try_recv() {
                                Ok(frame) => return Some(frame),
                                Err(mpsc::error::TryRecvError::Empty) => {
                                    return self.stashed_bulk.take();
                                }
                                Err(mpsc::error::TryRecvError::Disconnected) => {
                                    self.priority_open = false;
                                    return self.stashed_bulk.take();
                                }
                            }
                        }
                    }
                    continue;
                }
                if !wait_gate(gate).await {
                    self.stashed_bulk = None;
                    self.bulk_open = false;
                    continue;
                }
                return self.stashed_bulk.take();
            }
            match (self.priority_open, self.bulk_open) {
                (true, true) => {
                    tokio::select! {
                        biased;
                        frame = self.priority.recv() => match frame {
                            Some(frame) => return Some(frame),
                            None => self.priority_open = false,
                        },
                        frame = bulk(&mut self.bulk, gate) => match frame {
                            Some(bulk_frame) => {
                                // A sender that enqueues on priority and then
                                // on bulk between polling the two select arms
                                // is visible in priority now; return priority
                                // first and keep this bulk frame at the head.
                                match self.priority.try_recv() {
                                    Ok(priority_frame) => {
                                        self.stashed_bulk = Some(bulk_frame);
                                        return Some(priority_frame);
                                    }
                                    Err(mpsc::error::TryRecvError::Empty) => {
                                        return Some(bulk_frame);
                                    }
                                    Err(mpsc::error::TryRecvError::Disconnected) => {
                                        self.priority_open = false;
                                        return Some(bulk_frame);
                                    }
                                }
                            }
                            None => self.bulk_open = false,
                        },
                    }
                }
                (true, false) => match self.priority.recv().await {
                    Some(frame) => return Some(frame),
                    None => self.priority_open = false,
                },
                (false, true) => match bulk(&mut self.bulk, gate).await {
                    Some(frame) => return Some(frame),
                    None => self.bulk_open = false,
                },
                (false, false) => return None,
            }
        }
    }

    /// Non-blocking pop from the priority lane (used by holder-side inline
    /// forwarded channel/app-session open where a notification produces no ack).
    pub(crate) fn try_recv_priority(&mut self) -> Option<crate::OutboundFrame> {
        if !self.priority_open {
            return None;
        }
        match self.priority.try_recv() {
            Ok(frame) => Some(frame),
            Err(mpsc::error::TryRecvError::Empty) => None,
            Err(mpsc::error::TryRecvError::Disconnected) => {
                self.priority_open = false;
                None
            }
        }
    }
}

/// Build one connection's two-lane outbound queue ([`PRIORITY_CAPACITY`] /
/// [`BULK_CAPACITY`] frames).
pub(crate) fn outbound_channel() -> (OutboundSender, OutboundReceiver) {
    outbound_channel_with_capacity(BULK_CAPACITY)
}

pub(crate) fn outbound_channel_with_capacity(
    capacity: usize,
) -> (OutboundSender, OutboundReceiver) {
    let (priority_tx, priority_rx) = mpsc::channel::<crate::OutboundFrame>(PRIORITY_CAPACITY);
    let (bulk_tx, bulk_rx) = mpsc::channel::<crate::OutboundFrame>(capacity);
    (
        OutboundSender {
            priority: priority_tx,
            bulk: bulk_tx,
            shutdown: None,
            recovery: recovery::Output::default(),
        },
        OutboundReceiver {
            priority: priority_rx,
            bulk: bulk_rx,
            stashed_bulk: None,
            priority_open: true,
            bulk_open: true,
        },
    )
}

/// Content-free identity of a chat subscription, kept on its registry entry so
/// the lifecycle teardown record survives every removal path (unsubscribe,
/// `replaceGroup` replacement, connection close) — all of which abort the
/// forwarder before it can log its own exit.
struct ChatLifecycle {
    scope: String,
    subscription_id: String,
}

/// Per-connection record for one active subscription: the forwarder task (its
/// `Drop` aborts delivery and releases the bus subscription), the optional
/// `replaceGroup` it belongs to, (chat only) its lifecycle identity, and
/// whether it holds a `note.presence` viewer lease (released with the service
/// layer by [`ConnSubs::remove`] before the removal is acknowledged).
struct ConnSub {
    handle: JoinHandle<()>,
    monitor_recipient:
        Option<Arc<dyn intent_core::repository_request::RepositoryMonitorEventRecipient>>,
    history_recipient:
        Option<Arc<dyn intent_core::repository_request::RepositoryMonitorHistoryRecipient>>,
    replace_group: Option<String>,
    lifecycle: Option<ChatLifecycle>,
    note_lease: bool,
    host_removal_control: bool,
    recovery: Option<recovery::Lease>,
}

impl Drop for ConnSub {
    fn drop(&mut self) {
        // Aborting the forwarder alone defers its Drop until a scheduler turn.
        // Join the original queued-output fence before removal is acknowledged.
        if let Some(recipient) = &self.monitor_recipient {
            recipient.retire();
        }
        if let Some(recipient) = &self.history_recipient {
            recipient.retire();
        }
        if let Some(lifecycle) = &self.lifecycle {
            subscriptions::trace_chat_teardown(&lifecycle.scope, &lifecycle.subscription_id);
        }
        self.handle.abort();
    }
}

/// Per-connection forwarding handle installed by `WsApiServer` when
/// `INTENTD_SERVER_FORWARDING=1` on a replica.
#[derive(Clone)]
pub(crate) struct ConnForwarder {
    pub(crate) forwarder: Arc<dyn crate::forward::ReplicaForwarder>,
    pub(crate) conn_id: u64,
    pub(crate) client_ip: std::net::IpAddr,
    /// Signalled with `true` when the holder rejects the caller's credential
    /// (`AuthRevoked`), causing the WebSocket loop to close with `1008`.
    pub(crate) revoke_tx: Arc<tokio::sync::watch::Sender<bool>>,
    /// Signalled with a close reason when a forwarded channel/session loses
    /// its holder or falls behind its bounded queue, closing the WS with `1001`.
    pub(crate) holder_lost_tx: Arc<tokio::sync::watch::Sender<Option<&'static str>>>,
    /// In-flight forwarding tasks spawned for this connection. Shared with
    /// `ws.rs` teardown so every task is aborted and awaited to completion
    /// BEFORE `notify_conn_dropped` sweeps `PeerLink.pending` and emits
    /// `ForwardKind::ParentConnDropped`.
    pub(crate) tasks: Arc<std::sync::Mutex<Vec<JoinHandle<()>>>>,
}

fn build_forward_req(
    conn_fwd: &ConnForwarder,
    raw: &str,
    method: &str,
    params: Value,
    rpc_id: Option<Value>,
    client_id: Option<ClientId>,
    // Only forwarded unary calls carry the hello: the holder re-binds it for
    // unary dispatch alone (channels, streams and app sessions never read
    // the bound client id), so the other kinds pass `None`.
    hello: Option<&crate::reverse::HelloBinding>,
) -> crate::forward::ForwardUnaryRequest {
    crate::forward::ForwardUnaryRequest {
        parent_conn_id: conn_fwd.conn_id,
        raw_request: raw.to_owned(),
        method: method.to_owned(),
        params,
        rpc_id,
        caller: crate::context::current_caller(),
        credential: intent_core::caller::current_wire_credential(),
        desktop: intent_core::desktop::current_connection(),
        client_id,
        hello: hello.map(|hello| hello.identity().clone()),
        is_tcp: crate::context::is_tcp_connection(),
        client_ip: conn_fwd.client_ip,
    }
}

/// Re-bind a forwarded call's `client.hello` identity (captured from the
/// replica connection's own [`crate::reverse::HelloBinding`], never from
/// params) on the holder's per-call reverse guard, with the same rules a direct
/// hello applies: the member browser grant is recomputed for the re-verified
/// caller, and [`PrimaryReverseGuard::bind`] refuses a connection that may not
/// host tabs (a guest keeps only `subs.hello`, as on a direct connection).
///
/// The holder does not trust the replica's identity blindly: it is bound only
/// when it is already scoped to the re-verified caller (what a direct hello's
/// [`crate::client::scope_to_caller`] would produce) and agrees with the
/// envelope's `clientId` and desktop connection, when present. Anything else
/// runs the call un-hello'd. A non-administrator whose hello'd id predates a
/// demotion (unscoped) is therefore refused here, unlike on a direct
/// connection, which fails closed.
pub(crate) async fn bind_forwarded_hello(
    identity: crate::reverse::ReverseClientIdentity,
    forwarded_client_id: Option<&ClientId>,
    api: &dyn intent_core::WorkspaceApi,
    reverse: &ReverseChannel,
    reverse_guard: &PrimaryReverseGuard,
    subs: &mut ConnSubs,
) {
    let crate::reverse::ReverseClientIdentity {
        client_id,
        name,
        capabilities,
        host,
    } = identity;
    let desktop_id = intent_core::desktop::current_connection().map(|desktop| desktop.client_id);
    if crate::client::scope_to_caller(client_id.clone()) != client_id
        || forwarded_client_id.is_some_and(|id| *id != client_id)
        || desktop_id.is_some_and(|id| id != client_id)
    {
        tracing::warn!(
            client_id = %client_id.as_str(),
            "forward: refused a forwarded hello not scoped to its caller"
        );
        return;
    }
    let crate::reverse::ClaimedHello::Reserved(hello) = reverse_guard
        .claim_hello(client_id)
        .complete(name, capabilities, host)
    else {
        return;
    };
    reverse.set_browser_member(crate::context::may_manage_workspaces(api).await);
    reverse_guard.bind(&hello);
    subs.hello = Some(hello);
}

fn spawn_forwarded_pump(
    mut frames: mpsc::Receiver<String>,
    mut closed: tokio::sync::watch::Receiver<Option<crate::forward::ForwardChannelClose>>,
    drop_guard: crate::forward::ForwardChannelDropGuard,
    pump_out: OutboundSender,
    revoke_tx: Arc<tokio::sync::watch::Sender<bool>>,
    holder_lost_tx: Arc<tokio::sync::watch::Sender<Option<&'static str>>>,
    app_end_tx: Option<tokio::sync::watch::Sender<bool>>,
) -> JoinHandle<()> {
    let is_app = app_end_tx.is_some();
    let apply_close = move |reason: Option<crate::forward::ForwardChannelClose>| match reason {
        Some(crate::forward::ForwardChannelClose::Ended) => {
            if let Some(tx) = &app_end_tx {
                let _ = tx.send(true);
            }
        }
        Some(crate::forward::ForwardChannelClose::AppSessionEnded) => {
            if let Some(tx) = &app_end_tx {
                let _ = tx.send(true);
            } else {
                holder_lost_tx.send_replace(Some("holder changed"));
            }
        }
        Some(crate::forward::ForwardChannelClose::AuthRevoked) => {
            revoke_tx.send_replace(true);
        }
        Some(crate::forward::ForwardChannelClose::SlowClient) => {
            holder_lost_tx.send_replace(Some("slow client"));
        }
        Some(crate::forward::ForwardChannelClose::HolderChanged) | None => {
            holder_lost_tx.send_replace(Some("holder changed"));
        }
    };
    tokio::spawn(async move {
        let _guard = drop_guard;
        loop {
            tokio::select! {
                biased;
                reason = async {
                    closed.wait_for(Option::is_some).await.ok().and_then(|v| *v)
                } => {
                    if matches!(
                        reason,
                        Some(
                            crate::forward::ForwardChannelClose::Ended
                            | crate::forward::ForwardChannelClose::AppSessionEnded
                        )
                    ) {
                        while let Ok(text) = frames.try_recv() {
                            let sent = if is_app {
                                pump_out.send_priority(text).await
                            } else {
                                pump_out.send_bulk(text).await
                            };
                            if sent.is_err() {
                                break;
                            }
                        }
                    }
                    apply_close(reason);
                    break;
                }
                frame = frames.recv() => if let Some(text) = frame {
                    let send_fut = async {
                        if is_app {
                            pump_out.send_priority(text).await
                        } else {
                            pump_out.send_bulk(text).await
                        }
                    };
                    // Race outbound send against URGENT out-of-band close signals
                    // (`SlowClient`, `HolderChanged`, `AuthRevoked`) or an abnormal
                    // sender drop (`None`) so a full client outbound lane never
                    // delays urgent closure. When the sender sends a graceful
                    // `Ended` / `AppSessionEnded` and drops, stay pending here so
                    // the in-hand frame finishes and the outer loop drains any
                    // remaining queued frames cleanly.
                    tokio::select! {
                        biased;
                        reason = async {
                            let is_urgent = |r: Option<crate::forward::ForwardChannelClose>| {
                                matches!(
                                    r,
                                    Some(
                                        crate::forward::ForwardChannelClose::SlowClient
                                            | crate::forward::ForwardChannelClose::HolderChanged
                                            | crate::forward::ForwardChannelClose::AuthRevoked
                                    )
                                )
                            };
                            let waited = closed
                                .wait_for(|r| is_urgent(*r))
                                .await
                                .ok()
                                .map(|guard| *guard);
                            if let Some(reason) = waited {
                                return reason;
                            }
                            let last = *closed.borrow();
                            if matches!(
                                last,
                                Some(
                                    crate::forward::ForwardChannelClose::Ended
                                        | crate::forward::ForwardChannelClose::AppSessionEnded
                                )
                            ) {
                                std::future::pending().await
                            } else {
                                last
                            }
                        } => {
                            apply_close(reason);
                            break;
                        }
                        sent = send_fut => {
                            if sent.is_err() {
                                break;
                            }
                        }
                    }
                } else {
                    let reason = *closed.borrow();
                    if let Some(reason) = reason {
                        apply_close(Some(reason));
                    }
                    break;
                }
            }
        }
    })
}

/// Tracks active/recently-closed forwarded streams and per-subscription delivered
/// stream event IDs on a single replica connection (P3b) so
/// `recovery::forward_with_stream_hooks` and `spawn_forwarded_stream_pump`
/// deduplicate NATS-replicated copies per `(subscription_id, event_id)` in either
/// arrival order (including when NATS delivers before `StreamOpened` or when two
/// overlapping subscriptions exist on the same connection).
#[derive(Default)]
pub(super) struct StreamForwardLedger {
    next_token: u64,
    active: Vec<(u64, crate::forward::ForwardStreamKind, String)>,
    recent: std::collections::VecDeque<(crate::forward::ForwardStreamKind, String)>,
    seen_deliveries: std::collections::VecDeque<(String, String)>,
}

impl StreamForwardLedger {
    const RECENT_CAP: usize = 64;
    const SEEN_DELIVERIES_CAP: usize = 1024;

    fn register(&mut self, kind: crate::forward::ForwardStreamKind, resource_id: String) -> u64 {
        self.next_token = self.next_token.wrapping_add(1);
        let token = self.next_token;
        self.active.push((token, kind, resource_id));
        token
    }

    fn finish(&mut self, token: u64) {
        if let Some(pos) = self.active.iter().position(|(t, _, _)| *t == token) {
            let (_, kind, resource_id) = self.active.remove(pos);
            if kind != crate::forward::ForwardStreamKind::RemoteLinkTraffic {
                if self.recent.len() >= Self::RECENT_CAP {
                    self.recent.pop_front();
                }
                self.recent.push_back((kind, resource_id));
            }
        }
    }

    fn is_stream_event_type(event_type: &str) -> bool {
        event_type.starts_with("host:exec:")
            || event_type.starts_with("terminal:")
            || event_type == intent_core::events::REMOTE_LINK_TRAFFIC_RECORDS
    }

    fn entry_matches(
        kind: crate::forward::ForwardStreamKind,
        resource_id: &str,
        event: &intent_core::Event,
    ) -> bool {
        match kind {
            crate::forward::ForwardStreamKind::HostExecStream => {
                event.event_type.starts_with("host:exec:")
                    && event.data.get("requestId").and_then(Value::as_str) == Some(resource_id)
            }
            crate::forward::ForwardStreamKind::Terminal => {
                event.event_type.starts_with("terminal:")
                    && event.data.get("terminalId").and_then(Value::as_str) == Some(resource_id)
            }
            crate::forward::ForwardStreamKind::RemoteLinkTraffic => {
                event.event_type == intent_core::events::REMOTE_LINK_TRAFFIC_RECORDS
            }
        }
    }

    /// Claim delivery of `event` for `subscription_id` across both the local
    /// `EventBus` (NATS) path and the forwarded `StreamNotify` path. Returns
    /// `true` if this caller is the first to deliver `(subscription_id, event.id)`,
    /// or `false` if the other path already delivered it to this subscription.
    pub(super) fn claim_delivery(
        &mut self,
        subscription_id: &str,
        event: &intent_core::Event,
    ) -> bool {
        if !Self::is_stream_event_type(&event.event_type) || event.id.is_empty() {
            return true;
        }
        if self
            .seen_deliveries
            .iter()
            .any(|(sid, eid)| sid == subscription_id && eid == &event.id)
        {
            return false;
        }
        if self.seen_deliveries.len() >= Self::SEEN_DELIVERIES_CAP {
            self.seen_deliveries.pop_front();
        }
        self.seen_deliveries
            .push_back((subscription_id.to_owned(), event.id.clone()));
        true
    }

    /// Decide whether `recovery::forward_with_stream_hooks` should suppress
    /// `event` for `subscription_id` on a replica: suppresses if an active or
    /// recent forwarded stream owns it OR if the forwarded stream already
    /// delivered `event.id` to `subscription_id`; otherwise records
    /// `(subscription_id, event.id)` so a later buffered `StreamNotify` will
    /// not duplicate it for this subscription.
    pub(super) fn suppress_bus_delivery(
        &mut self,
        subscription_id: &str,
        event: &intent_core::Event,
    ) -> bool {
        let owned = self
            .active
            .iter()
            .any(|(_, k, id)| Self::entry_matches(*k, id, event))
            || self
                .recent
                .iter()
                .any(|(k, id)| Self::entry_matches(*k, id, event));
        if owned {
            return true;
        }
        !self.claim_delivery(subscription_id, event)
    }
}

/// One active `events.subscribe` entry on this connection, used by forwarded
/// stream pumps (P3b) to deliver stream events exclusively to this connection's
/// matching subscriptions without publishing onto the shared tenant bus.
#[derive(Clone)]
struct LocalEventSubEntry {
    subscription_id: String,
    event_types: Vec<String>,
    workspace_id: Option<String>,
}

impl LocalEventSubEntry {
    fn matches(&self, event: &intent_core::Event) -> bool {
        if let Some(ws) = self.workspace_id.as_deref().filter(|s| !s.is_empty()) {
            if event.workspace_id.as_str() != ws {
                return false;
            }
        }
        self.event_types
            .iter()
            .any(|pattern| intent_services::events::event_type_matches(&event.event_type, pattern))
    }
}

/// The capture status a `remoteLinkTraffic.stop` would publish once a
/// holder loss ended the capture: a never-started capture (`active: false`,
/// `payloads: true`, no records held), keeping the holder's limits from the
/// last status the stream relayed.
fn stopped_traffic_capture(last: Option<&Value>) -> Value {
    let mut capture = intent_core::link_traffic::LinkTraffic::new().status();
    if let (Some(last), Some(stopped)) = (last, capture.as_object_mut()) {
        for limit in ["maxRecords", "maxPayloadBytes"] {
            if let Some(value) = last.get(limit) {
                stopped.insert(limit.to_owned(), value.clone());
            }
        }
    }
    capture
}

fn synthetic_stream_exit_event(
    kind: crate::forward::ForwardStreamKind,
    resource_id: &str,
    workspace_id: &str,
    last_traffic_capture: Option<&Value>,
) -> intent_core::Event {
    let (event_type, data) = match kind {
        crate::forward::ForwardStreamKind::HostExecStream => (
            intent_core::events::HOST_EXEC_EXIT,
            json!({
                "requestId": resource_id,
                "ok": false,
                "exitReason": "holder-changed",
            }),
        ),
        crate::forward::ForwardStreamKind::Terminal => (
            intent_core::events::TERMINAL_EXIT,
            json!({
                "terminalId": resource_id,
                "exitCode": Value::Null,
                "signal": Value::Null,
                "exitReason": "holder-changed",
            }),
        ),
        crate::forward::ForwardStreamKind::RemoteLinkTraffic => (
            intent_core::events::REMOTE_LINK_TRAFFIC_RECORDS,
            json!({
                "records": [],
                "capture": stopped_traffic_capture(last_traffic_capture),
            }),
        ),
    };
    intent_core::Event {
        id: format!("synthetic-{}", uuid::Uuid::new_v4().simple()),
        workspace_id: intent_core::WorkspaceId::from_string(workspace_id.to_owned()),
        timestamp: intent_core::now_iso(),
        event_type: event_type.to_owned(),
        actor: intent_core::EventActor {
            actor_type: intent_core::ActorType::System,
            id: Some("system".to_owned()),
            name: None,
            email: None,
            model: None,
            metadata: None,
        },
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data,
    }
}

fn is_terminal_stream_event(
    kind: crate::forward::ForwardStreamKind,
    event: &intent_core::Event,
) -> bool {
    match kind {
        crate::forward::ForwardStreamKind::HostExecStream => {
            event.event_type == intent_core::events::HOST_EXEC_EXIT
        }
        crate::forward::ForwardStreamKind::Terminal => {
            event.event_type == intent_core::events::TERMINAL_EXIT
        }
        crate::forward::ForwardStreamKind::RemoteLinkTraffic => false,
    }
}

/// Spawn the replica-side pump for one forwarded stream (`host.execStream`,
/// `terminal.create`, `remoteLinkTraffic.start`).
///
/// Delivers each received [`intent_core::Event`] ONLY to this connection's
/// matching `events.subscribe` entries (preserving strict tenant/connection
/// isolation). On holder loss (`HolderChanged` or abnormal peer drop), emits a
/// synthetic terminal event without dropping the client's main WebSocket: an
/// exit for a command or terminal, a stop-shaped `remoteLinkTraffic:records`
/// (`capture.active: false`) for a traffic capture. A dropped replica-holder
/// link counts as a loss even if the holder kept the tenant (its capture may
/// still be on): the client restarts the capture, as it reruns a command.
/// On `AuthRevoked`, closes the client WebSocket with `1008`.
fn spawn_forwarded_stream_pump(
    handle: crate::forward::ForwardStreamHandle,
    local_event_subs: Arc<std::sync::Mutex<Vec<LocalEventSubEntry>>>,
    stream_ledger: &Arc<std::sync::Mutex<StreamForwardLedger>>,
    out_tx: OutboundSender,
    revoke_tx: Arc<tokio::sync::watch::Sender<bool>>,
    holder_lost_tx: Arc<tokio::sync::watch::Sender<Option<&'static str>>>,
) -> JoinHandle<()> {
    let crate::forward::ForwardStreamHandle {
        ack,
        kind,
        resource_id,
        workspace_id,
        mut frames,
        mut closed,
        drop_guard,
    } = handle;
    let ledger_token = stream_ledger
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .register(kind, resource_id.clone());
    let ledger_on_drop = Arc::clone(stream_ledger);
    let ledger_for_pump = Arc::clone(stream_ledger);
    let ledger_guard_outer = crate::forward::ForwardChannelDropGuard::new(move || {
        ledger_on_drop
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .finish(ledger_token);
    });
    tokio::spawn(async move {
        let _guard = drop_guard;
        let _ledger_guard = ledger_guard_outer;
        let mut saw_terminal_exit = false;
        // The last capture status a traffic stream relayed: its limits go
        // into the synthetic stop on holder loss.
        // Seeded from the start reply's status, in case no status batch is
        // relayed before the loss.
        let mut last_traffic_capture: Option<Value> =
            if kind == crate::forward::ForwardStreamKind::RemoteLinkTraffic {
                serde_json::from_str::<Value>(&ack)
                    .ok()
                    .and_then(|reply| reply.pointer("/result/capture").cloned())
                    .filter(Value::is_object)
            } else {
                None
            };
        let mut final_reason: Option<crate::forward::ForwardChannelClose> = None;

        let deliver_event = |event: &intent_core::Event| -> Vec<String> {
            let subs = local_event_subs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            let mut ledger = ledger_for_pump
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            subs.iter()
                .filter(|s| s.matches(event) && ledger.claim_delivery(&s.subscription_id, event))
                .map(|s| events::build_event_notification(&s.subscription_id, event))
                .collect()
        };

        loop {
            let urgent_now = {
                let current = *closed.borrow();
                current.filter(|r| {
                    matches!(
                        r,
                        crate::forward::ForwardChannelClose::HolderChanged
                            | crate::forward::ForwardChannelClose::SlowClient
                            | crate::forward::ForwardChannelClose::AuthRevoked
                    )
                })
            };
            if let Some(reason) = urgent_now {
                final_reason = Some(reason);
                break;
            }

            let next_raw = tokio::select! {
                biased;
                changed = closed.changed() => {
                    if changed.is_ok() {
                        let reason = *closed.borrow_and_update();
                        match reason {
                            Some(
                                r @ (crate::forward::ForwardChannelClose::HolderChanged
                                | crate::forward::ForwardChannelClose::SlowClient
                                | crate::forward::ForwardChannelClose::AuthRevoked),
                            ) => {
                                final_reason = Some(r);
                                break;
                            }
                            Some(
                                crate::forward::ForwardChannelClose::Ended
                                | crate::forward::ForwardChannelClose::AppSessionEnded,
                            )
                            | None => {
                                continue;
                            }
                        }
                    }
                    let stored = *closed.borrow();
                    if matches!(stored, Some(crate::forward::ForwardChannelClose::Ended)) {
                        // Graceful close: drain remaining buffered frames.
                        while let Ok(raw) = frames.try_recv() {
                            if let Ok(ev) = serde_json::from_str::<intent_core::Event>(&raw) {
                                if is_terminal_stream_event(kind, &ev) {
                                    saw_terminal_exit = true;
                                }
                                for frame in deliver_event(&ev) {
                                    if out_tx.send_bulk(frame).await.is_err() {
                                        return;
                                    }
                                }
                            }
                        }
                        final_reason = Some(crate::forward::ForwardChannelClose::Ended);
                        break;
                    }
                    final_reason = Some(
                        stored.unwrap_or(crate::forward::ForwardChannelClose::HolderChanged),
                    );
                    break;
                }
                maybe = frames.recv() => maybe,
            };

            let Some(raw) = next_raw else {
                let reason = *closed.borrow();
                final_reason =
                    Some(reason.unwrap_or(crate::forward::ForwardChannelClose::HolderChanged));
                break;
            };

            let Ok(event) = serde_json::from_str::<intent_core::Event>(&raw) else {
                continue;
            };
            // Whether this event ends the stream for the client: counted only
            // once it is queued, so a holder loss that interrupts its send
            // still gets the synthetic one.
            let mut ends_stream = is_terminal_stream_event(kind, &event).then_some(true);
            if kind == crate::forward::ForwardStreamKind::RemoteLinkTraffic {
                if let Some(capture) = event.data.get("capture").filter(|c| c.is_object()) {
                    // A relayed stop tells the client (no second one); a
                    // relayed start re-arms the synthetic stop.
                    ends_stream = Some(capture.get("active") == Some(&Value::Bool(false)));
                    last_traffic_capture = Some(capture.clone());
                }
            }
            for frame in deliver_event(&event) {
                let send_fut = out_tx.send_bulk(frame);
                tokio::pin!(send_fut);
                let send_res = loop {
                    tokio::select! {
                        biased;
                        res = &mut send_fut => break Some(res),
                        changed = closed.changed() => {
                            if changed.is_ok() {
                                let reason = *closed.borrow_and_update();
                                if let Some(
                                    r @ (crate::forward::ForwardChannelClose::HolderChanged
                                    | crate::forward::ForwardChannelClose::SlowClient
                                    | crate::forward::ForwardChannelClose::AuthRevoked),
                                ) = reason
                                {
                                    final_reason = Some(r);
                                    break None;
                                }
                            } else {
                                let stored = *closed.borrow();
                                if matches!(stored, Some(crate::forward::ForwardChannelClose::Ended)) {
                                    break Some(send_fut.await);
                                }
                                final_reason = Some(
                                    stored.unwrap_or(crate::forward::ForwardChannelClose::HolderChanged),
                                );
                                break None;
                            }
                        }
                    }
                };
                match send_res {
                    Some(Ok(())) => {}
                    Some(Err(())) => return,
                    None => break,
                }
            }
            if final_reason.is_some() {
                break;
            }
            if let Some(ends_stream) = ends_stream {
                saw_terminal_exit = ends_stream;
            }
        }

        match final_reason {
            Some(crate::forward::ForwardChannelClose::AuthRevoked) => {
                revoke_tx.send_replace(true);
            }
            Some(crate::forward::ForwardChannelClose::SlowClient) => {
                holder_lost_tx.send_replace(Some("slow client"));
            }
            Some(crate::forward::ForwardChannelClose::HolderChanged) if !saw_terminal_exit => {
                let synthetic = synthetic_stream_exit_event(
                    kind,
                    &resource_id,
                    &workspace_id,
                    last_traffic_capture.as_ref(),
                );
                for frame in deliver_event(&synthetic) {
                    let _ = out_tx.send_bulk(frame).await;
                }
            }
            Some(
                crate::forward::ForwardChannelClose::Ended
                | crate::forward::ForwardChannelClose::AppSessionEnded
                | crate::forward::ForwardChannelClose::HolderChanged,
            )
            | None => {}
        }
    })
}

/// Runtime subscription registry for a single connection. Dropping it (on
/// connection close) aborts every forwarder → disconnect cleanup (§6.1).
#[derive(Default)]
pub(crate) struct ConnSubs {
    pub(crate) pairing: crate::pairing::ConnectionPairing,
    pub(crate) forward: Option<ConnForwarder>,
    subs: HashMap<String, ConnSub>,
    /// Connection-local `events.subscribe` entries for replica stream delivery (P3b).
    local_event_subs: Arc<std::sync::Mutex<Vec<LocalEventSubEntry>>>,
    /// Active + recently closed forwarded streams for NATS duplicate suppression (P3b).
    stream_ledger: Arc<std::sync::Mutex<StreamForwardLedger>>,
    /// Active forwarded stream pump tasks on this connection (P3b); aborted on drop.
    stream_pumps: Vec<JoinHandle<()>>,
    /// Active forwarded `remoteLinkTraffic.start` pump on this connection (P3b),
    /// retired on `remoteLinkTraffic.stop` or replaced on a subsequent `start`.
    traffic_stream_pump: Option<JoinHandle<()>>,
    fences: Vec<JoinHandle<()>>,
    /// The last successful hello's identity, paired with the reservation
    /// that keeps its `clientId` reported active
    /// ([`crate::reverse::PrimaryReverseRegistry::client_active`]) for the
    /// connection's whole life, bound or not (intent-hq/intent#8045). Both
    /// bind paths — the hello and a later live role upgrade (`ws.rs`
    /// `RoleChanged`) — bind from it, so a guest connection a role change
    /// binds is never treated as an absent host by the superseded-id tab
    /// rehome, and a connection without a successful hello has nothing to
    /// bind with.
    pub(crate) hello: Option<crate::reverse::HelloBinding>,
    /// Registry that decorates `browser.listTabs` with host presence when it
    /// is not the connection's own: a forwarded call runs on a throwaway
    /// per-call registry (for its hello binding only), so the holder sets
    /// its live tenant registry here for the cluster-wide presence view.
    pub(crate) presence_registry: Option<crate::reverse::PrimaryReverseRegistry>,
    /// The connection's presence identity (multiplayer w5); dropping it with
    /// the registry publishes the offline transition and releases every
    /// `note.presence` lease — declared after `subs` so the forwarders'
    /// lease guards drop first.
    presence: presence::PresenceConn,
    /// IDs of `agent.workers.subscribe` subscriptions (§5.5b), for the
    /// per-connection cap; entries torn down via `events.unsubscribe` are
    /// pruned against `subs` before counting.
    worker_subs: HashSet<String>,
    /// Intent apps (§5.60): the frame counter for `app.session.attach`, the
    /// app binding, its close signal, and the sessions this connection
    /// opened (ended when it drops).
    pub(crate) app: crate::app_conn::AppConn,
    /// When `Some`, every slow-path RPC task spawned by [`process_frame`] is
    /// owned by this `ConnSubs` and aborted on drop. Used by
    /// [`crate::WsApiServer::dispatch_forwarded_unary`] so that when the
    /// holder drops a forwarded read-only call (`Cancel`,
    /// `ParentConnDropped`, peer disconnect, or holder timeout) the in-flight
    /// RPC handler is aborted and its [`RpcLimiter`] permit released. The
    /// holder never drops other forwarded calls: they run to completion, as
    /// on a direct disconnect (`forward_deadline::dropped_when_client_leaves`).
    /// Ordinary WS/UDS connections leave this `None`.
    owned_rpc_tasks: Option<Vec<JoinHandle<()>>>,
}

impl Drop for ConnSubs {
    fn drop(&mut self) {
        if let Some(task) = self.traffic_stream_pump.take() {
            task.abort();
        }
        for task in &self.stream_pumps {
            task.abort();
        }
        for task in &self.fences {
            task.abort();
        }
        if let Some(tasks) = &self.owned_rpc_tasks {
            for task in tasks {
                task.abort();
            }
        }
    }
}

impl ConnSubs {
    /// Create a `ConnSubs` that owns and aborts any slow-path RPC tasks
    /// spawned while dispatching a single forwarded unary frame.
    pub(crate) fn with_owned_rpc_tasks() -> Self {
        let mut subs = Self::default();
        subs.owned_rpc_tasks = Some(Vec::new());
        subs
    }

    /// Whether this connection currently holds at least one active subscription.
    pub(crate) fn has_active_subs(&self) -> bool {
        !self.subs.is_empty()
    }

    fn track_rpc_task(&mut self, handle: JoinHandle<()>) {
        if let Some(tasks) = &mut self.owned_rpc_tasks {
            tasks.push(handle);
        }
    }
    /// Reconcile browser hosting after a live role change (`ws.rs`
    /// `RoleChanged`): record the channel's member authority, then an allowed
    /// connection rebinds the reserved identity of its last successful hello
    /// ([`Self::hello`]) — a connection without one stays unbound — and a
    /// disallowed one withdraws hosting.
    pub(crate) fn apply_browser_authority(
        &self,
        reverse: &ReverseChannel,
        guard: &PrimaryReverseGuard,
        allowed: bool,
    ) {
        reverse.set_browser_member(allowed);
        if allowed {
            if let Some(hello) = &self.hello {
                guard.bind(hello);
            }
        } else {
            guard.unbind();
        }
        guard.refresh_devices();
    }

    /// The real committed removal event bypasses bulk delivery only for raw
    /// subscriptions that requested it. Every other event producer is stopped.
    pub(crate) fn removal_control(&self, event: &intent_core::Event) -> Vec<String> {
        self.subs
            .iter()
            .filter(|(_, sub)| sub.host_removal_control)
            .map(|(id, _)| events::build_event_notification(id, event))
            .collect()
    }

    fn insert(
        &mut self,
        id: String,
        handle: JoinHandle<()>,
        replace_group: Option<String>,
        lifecycle: Option<ChatLifecycle>,
    ) {
        self.subs.insert(
            id,
            ConnSub {
                handle,
                monitor_recipient: None,
                history_recipient: None,
                replace_group,
                lifecycle,
                note_lease: false,
                host_removal_control: false,
                recovery: None,
            },
        );
    }

    /// Register a `note.presence` channel subscription whose forwarder holds
    /// the viewer lease `id`.
    fn insert_note_lease(
        &mut self,
        id: String,
        handle: JoinHandle<()>,
        replace_group: Option<String>,
    ) {
        self.subs.insert(
            id,
            ConnSub {
                handle,
                monitor_recipient: None,
                history_recipient: None,
                replace_group,
                lifecycle: None,
                note_lease: true,
                host_removal_control: false,
                recovery: None,
            },
        );
    }

    /// Remove one subscription; `true` if it existed (TS `handleUnsubscribe`).
    /// A `note.presence` lease is released with the service layer *before*
    /// returning, so the connection's next frame (a pipelined
    /// `note.presence.update`) can no longer find it: the forwarder's own
    /// [`presence::NoteLease`] drop only schedules the same idempotent leave
    /// and would otherwise race the unsubscribe acknowledgement.
    async fn remove(&mut self, api: &Arc<dyn WorkspaceApi>, id: &str) -> bool {
        self.local_event_subs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|entry| entry.subscription_id != id);
        let Some(sub) = self.subs.remove(id) else {
            return false;
        };
        let note_lease = sub.note_lease;
        drop(sub);
        if note_lease {
            api.note_presence_leave(self.presence.id().to_string(), id.to_string())
                .await;
        }
        true
    }

    /// Drop `agent.workers.subscribe` entries whose forwarder has ended,
    /// from both the registry and the per-connection worker cap (§5.5b).
    fn reclaim_finished_workers(&mut self) {
        let subs = &mut self.subs;
        self.worker_subs.retain(|id| match subs.get(id) {
            Some(live) if !live.handle.is_finished() => true,
            Some(_) => {
                subs.remove(id);
                false
            }
            None => false,
        });
    }

    /// Whether a registered forwarder has exited on its own (`None` for an
    /// unknown id). Test probe for the membership teardown paths.
    #[cfg(test)]
    pub(crate) fn forwarder_finished(&self, id: &str) -> Option<bool> {
        self.subs.get(id).map(|s| s.handle.is_finished())
    }

    /// Drop every subscription sharing `group` (`replaceGroup` semantics),
    /// releasing their `note.presence` leases like [`Self::remove`].
    async fn remove_group(&mut self, api: &Arc<dyn WorkspaceApi>, group: &str) {
        let ids: Vec<String> = self
            .subs
            .iter()
            .filter(|(_, s)| s.replace_group.as_deref() == Some(group))
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            self.remove(api, &id).await;
        }
    }
}

/// Route one frame: deliver replies to daemon-initiated reverse RPCs (§12.4),
/// then intercept the `system.*` control methods (`system.status` and
/// `system.requestUpdate` on both transports;
/// `system.shutdown` UDS-only via the
/// `is_uds` guard inside `control::handle`), the `host.status` capability
/// probe (both transports), and the `events.` fast-path, else hand to the
/// JSON-RPC dispatcher. `control` is
/// `Some` on every transport that wires the control surface — the composition
/// root passes `Some(control)` to both the UDS and WSS listeners (remote
/// `system.status` needs it); `reverse` is the connection's reverse-RPC channel;
/// `client_id` is the connection's logical-client
/// binding, set by `client.hello` and consumed by `drafts.*` (§16); `is_local`
/// reflects that connection's resolved locality (§5.14). Returns `false` when
/// the outbound channel is closed.
///
/// The fast-paths that mutate per-connection state (`reverse.route_response`,
/// `system.*`, `client.hello`, `drafts.*`, `events.`/subscription
/// fast-paths) run inline on the read loop and stay serialized. A successful
/// `client.hello` also binds the connection's logical identity onto its
/// `reverse_guard` registry entry (REV-2 target selection) and publishes the
/// global `client:connected` event when the logical client came online. The two
/// stateless slow paths — `host::handle` and the [`handle_message`] JSON-RPC
/// dispatcher — are spawned onto detached tokio tasks that write their response
/// frame through a cloned outbound sender, so a long-running request (e.g.
/// `host.exec`) cannot delay responses to other requests on the same connection.
/// Out-of-order responses are fine: JSON-RPC correlates by `id`.
///
/// Every frame sent here is a response/error frame and travels on the
/// priority lane; only the forwarder tasks push on the bulk lane.
///
/// Every detached spawn first reserves a priority-lane slot for its response
/// (parking the read loop when the lane is full — a slow client throttles
/// only itself), then claims a slot from the daemon-wide `limiter`
/// (`server.maxOutstandingRpcs`); when the cap is reached the request is
/// rejected immediately with `-32011 "Server overloaded"` (notifications are
/// dropped silently) rather than queued. The permit is moved into the spawned
/// task and released as soon as the handler completes — the response then
/// delivers into the pre-reserved slot without blocking (see
/// [`finish_slow_path_rpc`]) — and a panic unwind through the task still
/// drops both.
/// Frames that fail parse/envelope validation are exempt: they are answered
/// inline with the router's `-32700`/`-32600`, so the error matrix does not
/// change under load.
#[expect(clippy::too_many_arguments)]
pub(crate) fn process_frame<'a>(
    raw: &'a str,
    api: &'a Arc<dyn WorkspaceApi>,
    bus: &'a EventBus,
    out_tx: &'a OutboundSender,
    subs: &'a mut ConnSubs,
    reverse: &'a ReverseChannel,
    reverse_guard: &'a PrimaryReverseGuard,
    control: Option<&'a Arc<dyn SystemControl>>,
    server_pairing_info: Option<&'a Arc<dyn crate::server::ServerPairingInfo>>,
    client_id: &'a mut Option<ClientId>,
    is_local: bool,
    limiter: &'a RpcLimiter,
) -> impl Future<Output = bool> + Send + 'a {
    // Own completion before even an unpolled frame future can be discarded.
    let context = crate::context::CapturedFrame::capture();
    async move {
        context
            // Boxed: `run` nests task-local scopes that each move the body
            // by value, and debug builds give every scope a stack copy of
            // this large per-frame future (WSS e2e tests overflowed the
            // 2 MiB test-thread stack without it).
            .run(Box::pin(process_captured_frame(
                &context,
                raw,
                api,
                bus,
                out_tx,
                subs,
                reverse,
                reverse_guard,
                control,
                server_pairing_info,
                client_id,
                is_local,
                limiter,
            )))
            .await
    }
}

#[expect(clippy::too_many_arguments)]
pub(crate) async fn process_captured_frame(
    context: &crate::context::CapturedFrame,
    raw: &str,
    api: &Arc<dyn WorkspaceApi>,
    bus: &EventBus,
    out_tx: &OutboundSender,
    subs: &mut ConnSubs,
    reverse: &ReverseChannel,
    reverse_guard: &PrimaryReverseGuard,
    control: Option<&Arc<dyn SystemControl>>,
    server_pairing_info: Option<&Arc<dyn crate::server::ServerPairingInfo>>,
    client_id: &mut Option<ClientId>,
    is_local: bool,
    limiter: &RpcLimiter,
) -> bool {
    let Some(request_guard) = limiter.admit_request() else {
        return false;
    };
    // Shutdown releases response backpressure without cancelling the handler.
    let mut outbound = out_tx.clone();
    outbound.shutdown = Some(limiter.clone());
    let out_tx = &outbound;
    let parsed = serde_json::from_str::<Value>(raw).ok();
    // Intent apps (§5.60) — the app chokepoint runs before every other
    // path, reverse responses and `system.startupStatus` included. Every
    // frame counts toward `app.session.attach`'s first-request rule.
    let earlier_frames = subs.app.note_frame();
    if let Some(app_in_tx) = subs.app.forwarded_in_tx() {
        let _request_guard = request_guard;
        match app_in_tx.try_send(raw.to_owned()) {
            Ok(()) => return true,
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                if let Some(conn_fwd) = &subs.forward {
                    conn_fwd.holder_lost_tx.send_replace(Some("slow client"));
                }
                return false;
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return false,
        }
    }
    if let Some(app) = subs.app.bound().cloned() {
        return dispatch_app_frame(
            app,
            parsed.as_ref(),
            raw,
            api,
            out_tx,
            limiter,
            request_guard,
        )
        .await;
    }
    if let Some(value) = &parsed {
        let (rpc_id, method) = panic_guard::request_identity(value);
        if crate::app_conn::is_attach(&method) {
            // Only an administrator connection may narrow itself; a guest or
            // host member gets the connection-level refusal, like for any
            // method on no non-administrator allowlist.
            if crate::context::is_non_administrator_caller() {
                return refuse_forbidden(&method, rpc_id, out_tx).await;
            }
            // A replica opens no local app session (`replica_gate`); when
            // forwarding is enabled (P3a), forward `app.session.attach` to the
            // tenant holder and switch this socket into forwarded-app mode.
            if api.is_replica() {
                if !crate::replica_gate::credential_current(api.as_ref()).await {
                    return false;
                }
                let Some(conn_fwd) = subs.forward.clone() else {
                    return refuse_owner_required(api.as_ref(), &method, rpc_id, out_tx).await;
                };
                if earlier_frames != 0 {
                    subs.app.close_after_reply();
                    return match rpc_id {
                        Some(id) => out_tx
                            .send_priority(events::error_frame_with_data(
                                &id,
                                -32602,
                                "app.session.attach must be the first request on the connection",
                                &serde_json::json!({ "code": "attach-not-first" }),
                            ))
                            .await
                            .is_ok(),
                        None => !out_tx.is_closed(),
                    };
                }
                let req = build_forward_req(
                    &conn_fwd,
                    raw,
                    &method,
                    value.get("params").cloned().unwrap_or(Value::Null),
                    rpc_id.clone(),
                    client_id.clone(),
                    None,
                );
                match conn_fwd.forwarder.attach_app_session(req).await {
                    crate::forward::ForwardAppAttachOutcome::Attached(handle) => {
                        let crate::forward::ForwardAppSessionHandle {
                            ack,
                            frames,
                            closed,
                            send_frame,
                            drop_guard,
                        } = handle;
                        if rpc_id.is_some() && out_tx.send_priority(ack).await.is_err() {
                            return false;
                        }
                        let (end_tx, end_rx) = tokio::sync::watch::channel(false);
                        let (app_in_tx, mut app_in_rx) = tokio::sync::mpsc::channel::<String>(
                            crate::forward::FORWARD_CHANNEL_QUEUE_CAPACITY,
                        );
                        let sender_task = tokio::spawn(async move {
                            while let Some(raw_frame) = app_in_rx.recv().await {
                                if send_frame(raw_frame).await.is_err() {
                                    break;
                                }
                            }
                        });
                        let pump = spawn_forwarded_pump(
                            frames,
                            closed,
                            drop_guard,
                            out_tx.clone(),
                            conn_fwd.revoke_tx.clone(),
                            conn_fwd.holder_lost_tx.clone(),
                            Some(end_tx),
                        );
                        subs.app
                            .bind_forwarded(app_in_tx, end_rx, pump, sender_task);
                        return true;
                    }
                    crate::forward::ForwardAppAttachOutcome::Rejected(frame) => {
                        subs.app.close_after_reply();
                        return match frame {
                            Some(f) => out_tx.send_priority(f).await.is_ok(),
                            None => !out_tx.is_closed(),
                        };
                    }
                    crate::forward::ForwardAppAttachOutcome::AuthRevoked => {
                        conn_fwd.revoke_tx.send_replace(true);
                        return false;
                    }
                }
            }
            return crate::app_conn::handle_attach(
                value,
                rpc_id,
                earlier_frames == 0,
                api,
                out_tx,
                &mut subs.app,
            )
            .await;
        }
    }
    if let Some(value) = &parsed {
        if let crate::router::EnvelopeCheck::Valid {
            echo_id,
            method: "system.startupStatus",
            is_notification,
        } = crate::router::check_envelope(value)
        {
            if is_notification {
                return true;
            }
            if let Some(status) = control.and_then(|c| c.startup_status()) {
                let frame = if crate::context::current_caller().is_none_or(|c| c.is_administrator())
                {
                    crate::startup::status_response(&status, &echo_id, value.get("params"))
                } else {
                    serde_json::json!({"jsonrpc":"2.0","id":echo_id,"error":{"code":-32003,"message":"Forbidden"}}).to_string()
                };
                return out_tx.send_priority(frame).await.is_ok();
            }
        }
        // A reply to a daemon-initiated reverse request (FE-served intents such
        // as `host.openExternal`, §12.4) — route it to the awaiting caller and
        // never treat it as a client request. It routes a *response* frame (no
        // request handler runs and there is no request id to echo an error
        // to), so a panic here (e.g. a poisoned pending map) yields no error
        // frame — but it must still not tear down the read loop, so it gets
        // its own unwind guard: treat the frame as consumed and keep serving.
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            reverse.route_response(value)
        })) {
            Ok(true) => return true,
            Ok(false) => {}
            Err(_) => {
                tracing::error!("reverse-response routing panicked; connection kept alive");
                return true;
            }
        }
        // Every handler path below (inline or spawned) runs under a panic
        // guard: a panicking handler yields `-32603` with the echoed request
        // `id` (no frame for notifications) and the connection stays open.
        let (rpc_id, method) = panic_guard::request_identity(value);
        // Single inbound chokepoint shared by UDS and WS (both read loops
        // route through `process_frame`): log-only large-frame warning,
        // throttled per method, bulk-transfer methods exempt.
        crate::protocol::warn_if_large_frame(
            crate::protocol::FrameDirection::Inbound,
            &method,
            raw.len(),
        );
        // Node mode — the daemon's own orchestration is off, so only
        // `NODE_MODE_METHODS` are served, on every transport and to every
        // caller. Runs before the caller allowlists and every classify and
        // dispatch path, so no fast path is reachable outside the list.
        if !method.is_empty() && api.node_mode() && !catalog::node_mode_may_call(&method) {
            return refuse_node_mode(&method, rpc_id, out_tx).await;
        }
        // A cloud tenant (monorepo cloud accounts design §6.8) refuses
        // membership, credential and server-host methods on every transport
        // and to every caller, before any fast path or the router runs.
        // A self-hosted orchestrator without head-execution opt-in refuses the
        // `HeadExecution` subset with `orchestrator-mode`.
        if !method.is_empty() {
            if api.tenant_kind().is_cloud() {
                if let Some(refusal) = catalog::cloud_tenant_refusal(&method) {
                    return refuse_cloud_tenant(&method, refusal, rpc_id, out_tx).await;
                }
            } else if !api.host_isolation_policy().allow_head_execution
                && matches!(
                    catalog::cloud_tenant_refusal(&method),
                    Some(catalog::CloudRefusal::HeadExecution)
                )
            {
                return refuse_orchestrator_head_execution(&method, rpc_id, out_tx).await;
            }
        }
        // A machine's hidden home record (nodeProtocol 19) answers only the
        // backend's home calls, which never come through a connection: a
        // client naming it gets the unknown-workspace answer.
        if names_home_record(value) {
            return refuse_home_record(rpc_id, out_tx).await;
        }
        // Replica mode (stage D): the owner closes a revoked principal's
        // connections through its in-process revocation feed, which a
        // replica does not receive. Each frame on a replica first checks
        // that the connection's per-principal credential is still active;
        // when it is not, the frame runs nothing and the connection closes.
        if api.is_replica() && !crate::replica_gate::credential_current(api.as_ref()).await {
            return false;
        }
        // Multiplayer w3 — default-deny allowlist for non-administrator
        // connections. Runs before every classify and dispatch path (control,
        // server/pairing, provider setup, host, browser, client,
        // drafts, subscription channels, events, router) so no fast path can
        // be reached by a method outside `COLLABORATOR_METHODS`; aliases are
        // canonicalised inside the lookup. Only a frame that already carries
        // a method is gated — a malformed envelope keeps its `-32600`.
        if !method.is_empty()
            && crate::context::is_non_administrator_caller()
            && !catalog::collaborator_may_call(&method)
        {
            let member = crate::context::may_manage_workspaces(api.as_ref()).await;
            if !member || !catalog::member_may_call(&method) {
                return refuse_forbidden(&method, rpc_id, out_tx).await;
            }
        }
        // Replica mode (stage D): a tenant served without its lease runs
        // only the methods `replica_gate` serves and refuses every other
        // one with `owner-required`, before every classify and dispatch
        // path below (control, server and pairing, invite links, host,
        // browser, client, drafts, presence, subscription channels, events
        // and the router). After the collaborator allowlist, so a guest
        // still gets its refusal without `data` first.
        if !method.is_empty() && api.is_replica() {
            let channel = subscriptions::classify(value).is_some();
            let forwarding = subs.forward.is_some();
            let decision = match value.get("params").and_then(Value::as_object) {
                Some(params) => crate::replica_gate::call_decision_with_forwarding(
                    &method, params, channel, forwarding,
                ),
                None => crate::replica_gate::call_decision_with_forwarding(
                    &method,
                    &serde_json::Map::new(),
                    channel,
                    forwarding,
                ),
            };
            if decision == crate::replica_gate::ReplicaDecision::Forward {
                if let Some(conn_fwd) = subs.forward.clone() {
                    let is_workers_sub = crate::agent_workers::classify(value).is_some();
                    if channel || is_workers_sub {
                        if is_workers_sub {
                            subs.reclaim_finished_workers();
                            if subs.worker_subs.len()
                                >= crate::agent_workers::MAX_WORKER_SUBSCRIPTIONS
                            {
                                let frame = events::error_frame_with_data(
                                    &rpc_id.clone().unwrap_or(Value::Null),
                                    -32602,
                                    "Too many agent.workers subscriptions on this connection",
                                    &serde_json::json!({ "code": "capacity" }),
                                );
                                return rpc_id.is_none()
                                    || out_tx.send_priority(frame).await.is_ok();
                            }
                        }
                        let replace_group = value
                            .get("params")
                            .and_then(|p| p.get("replaceGroup"))
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned);
                        let req = build_forward_req(
                            &conn_fwd,
                            raw,
                            &method,
                            value.get("params").cloned().unwrap_or(Value::Null),
                            rpc_id.clone(),
                            client_id.clone(),
                            None,
                        );
                        match conn_fwd.forwarder.open_channel(req).await {
                            crate::forward::ForwardChannelOutcome::Opened(handle) => {
                                let crate::forward::ForwardChannelHandle {
                                    ack,
                                    subscription_id,
                                    frames,
                                    closed,
                                    drop_guard,
                                } = handle;
                                if let Some(group) = replace_group.as_deref() {
                                    subs.remove_group(api, group).await;
                                }
                                if rpc_id.is_some() && out_tx.send_priority(ack).await.is_err() {
                                    return false;
                                }
                                let pump = spawn_forwarded_pump(
                                    frames,
                                    closed,
                                    drop_guard,
                                    out_tx.clone(),
                                    conn_fwd.revoke_tx.clone(),
                                    conn_fwd.holder_lost_tx.clone(),
                                    None,
                                );
                                subs.insert(subscription_id.clone(), pump, replace_group, None);
                                if is_workers_sub {
                                    subs.worker_subs.insert(subscription_id);
                                }
                                return true;
                            }
                            crate::forward::ForwardChannelOutcome::Response(Some(frame)) => {
                                return out_tx.send_priority(frame).await.is_ok();
                            }
                            crate::forward::ForwardChannelOutcome::Response(None) => {
                                return true;
                            }
                            crate::forward::ForwardChannelOutcome::AuthRevoked => {
                                conn_fwd.revoke_tx.send_replace(true);
                                return false;
                            }
                        }
                    }
                    if let Some(stream_kind) =
                        crate::forward::ForwardStreamKind::from_open_method(&method)
                    {
                        let req = build_forward_req(
                            &conn_fwd,
                            raw,
                            &method,
                            value.get("params").cloned().unwrap_or(Value::Null),
                            rpc_id.clone(),
                            client_id.clone(),
                            None,
                        );
                        match conn_fwd.forwarder.open_stream(req).await {
                            crate::forward::ForwardStreamOutcome::Opened(handle) => {
                                let ack = handle.ack.clone();
                                if rpc_id.is_some() && out_tx.send_priority(ack).await.is_err() {
                                    return false;
                                }
                                if stream_kind
                                    == crate::forward::ForwardStreamKind::RemoteLinkTraffic
                                {
                                    if let Some(prev) = subs.traffic_stream_pump.take() {
                                        prev.abort();
                                    }
                                }
                                let pump = spawn_forwarded_stream_pump(
                                    handle,
                                    Arc::clone(&subs.local_event_subs),
                                    &subs.stream_ledger,
                                    out_tx.clone(),
                                    conn_fwd.revoke_tx.clone(),
                                    conn_fwd.holder_lost_tx.clone(),
                                );
                                if stream_kind
                                    == crate::forward::ForwardStreamKind::RemoteLinkTraffic
                                {
                                    subs.traffic_stream_pump = Some(pump);
                                } else {
                                    subs.stream_pumps.retain(|h| !h.is_finished());
                                    subs.stream_pumps.push(pump);
                                }
                                return true;
                            }
                            crate::forward::ForwardStreamOutcome::Response(Some(frame)) => {
                                return out_tx.send_priority(frame).await.is_ok();
                            }
                            crate::forward::ForwardStreamOutcome::Response(None) => {
                                return true;
                            }
                            crate::forward::ForwardStreamOutcome::AuthRevoked => {
                                conn_fwd.revoke_tx.send_replace(true);
                                return false;
                            }
                        }
                    }
                    if method == "remoteLinkTraffic.stop" {
                        if let Some(prev) = subs.traffic_stream_pump.take() {
                            prev.abort();
                        }
                    }
                    let Ok(slot) = out_tx.reserve_priority().await else {
                        return false;
                    };
                    let req = build_forward_req(
                        &conn_fwd,
                        raw,
                        &method,
                        value.get("params").cloned().unwrap_or(Value::Null),
                        rpc_id.clone(),
                        client_id.clone(),
                        subs.hello.as_ref(),
                    );
                    let tasks = conn_fwd.tasks.clone();
                    let handle = tokio::spawn(async move {
                        let _request_guard = request_guard;
                        match conn_fwd.forwarder.forward_unary(req).await {
                            crate::forward::ForwardUnaryOutcome::Response(Some(frame)) => {
                                let _ = slot.send(frame.into());
                            }
                            crate::forward::ForwardUnaryOutcome::Response(None) => {
                                drop(slot);
                            }
                            crate::forward::ForwardUnaryOutcome::AuthRevoked => {
                                drop(slot);
                                conn_fwd.revoke_tx.send_replace(true);
                            }
                        }
                    });
                    let mut guard = tasks
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.retain(|h| !h.is_finished());
                    guard.push(handle);
                    return true;
                }
            }
            if decision != crate::replica_gate::ReplicaDecision::Local
                && decision != crate::replica_gate::ReplicaDecision::LocalUnscoped
            {
                return refuse_owner_required(api.as_ref(), &method, rpc_id, out_tx).await;
            }
        }
        // `app.session.open` (§5.60) answers on the read loop so the session
        // is tied to this connection before the token leaves: when the
        // connection closes, the sessions it opened end.
        if method == "app.session.open" {
            let frame = panic_guard::guard_frame(
                &method,
                rpc_id.clone(),
                handle_message(api.as_ref(), raw),
            )
            .await;
            let Some(frame) = frame else { return true };
            if let Some(session_id) = serde_json::from_str::<Value>(&frame)
                .ok()
                .and_then(|v| v["result"]["sessionId"].as_str().map(str::to_owned))
            {
                subs.app.opened(api, session_id);
            }
            return out_tx.send_priority(frame).await.is_ok();
        }
        if let Some(control) = control {
            if let Some(req) =
                control::classify(value).filter(|req| control.services().admits(&req.method))
            {
                let is_uds = !crate::context::is_tcp_connection();
                if is_uds {
                    if let Some(query) = control::gitlab_credential_query(&req) {
                        let Ok(slot) = out_tx.reserve_priority().await else {
                            return false;
                        };
                        finish_prepared_rpc(
                            context,
                            None,
                            panic_guard::guard_prepared(
                                &method,
                                rpc_id.clone(),
                                control::prepare_gitlab_credential(req, query, api.as_ref()),
                            ),
                            slot,
                        )
                        .await;
                        return true;
                    }
                }
                // A collaborator only ever reaches `system.status` here (the
                // allowlist above refused the rest) and gets its guest-safe
                // projection; the administrator keeps the full snapshot.
                let is_administrator = !crate::context::is_non_administrator_caller();
                let frame = panic_guard::guard_frame(
                    &method,
                    rpc_id.clone(),
                    crate::stack_frame::boxed_await(|| {
                        fast_path_scoped(
                            api.as_ref(),
                            &method,
                            control::handle(
                                req,
                                control.as_ref(),
                                is_local,
                                is_uds,
                                is_administrator,
                            ),
                        )
                    }),
                )
                .await;
                return match frame {
                    Some(frame) => out_tx.send_priority(frame).await.is_ok(),
                    None => true,
                };
            }
        }
        if let Some(server_info) = server_pairing_info {
            if let Some(req) = crate::pairing::classify_self(value)
                .filter(|_| server_info.services() == crate::server::PairingServices::Full)
            {
                let frame = panic_guard::guard_frame(
                    &method,
                    rpc_id.clone(),
                    crate::pairing::handle_self(req, server_info, api, &mut subs.pairing),
                )
                .await;
                return match frame {
                    Some(frame) => out_tx.send_priority(frame).await.is_ok(),
                    None => true,
                };
            }
            if let Some(req) = crate::server::classify(value)
                .filter(|req| server_info.services().admits(&req.method))
            {
                // server.* RPCs are local-only; gate on real connection origin (UDS vs TCP)
                // not the locality flag. Task-local context set by transport (§5.2).
                let is_local = !crate::context::is_tcp_connection();
                let frame = panic_guard::guard_frame(
                    &method,
                    rpc_id.clone(),
                    crate::server::handle(req, server_info, is_local),
                )
                .await;
                return match frame {
                    Some(frame) => out_tx.send_priority(frame).await.is_ok(),
                    None => true,
                };
            }
            if let Some(req) = crate::pairing::classify(value)
                .filter(|_| server_info.services() == crate::server::PairingServices::Full)
            {
                // pairing.getInfo shares the server.* provider and local-only gating:
                // the payload embeds the bearer token, so it never crosses TCP.
                let is_local = !crate::context::is_tcp_connection();
                let frame = panic_guard::guard_frame(
                    &method,
                    rpc_id.clone(),
                    crate::pairing::handle(req, server_info, is_local),
                )
                .await;
                return match frame {
                    Some(frame) => out_tx.send_priority(frame).await.is_ok(),
                    None => true,
                };
            }
        }
        // `workspace.invite.create` (multiplayer w4): wraps the minted invite
        // into the `intent://invite` link with this listener's own pairing
        // envelope (hosts / port / fingerprint, never the bearer token), so it
        // runs here where the pairing provider is in reach. Not local-only:
        // a remote owner mints links too. The other `invite.*` methods are
        // NOT served on authenticated connections — only on the `/invite`
        // endpoint.
        if let Some(req) = crate::invite::classify(value) {
            if matches!(
                req.method,
                crate::invite::InviteMethod::Create | crate::invite::InviteMethod::HostCreate
            ) {
                let frame = panic_guard::guard_frame(
                    &method,
                    rpc_id.clone(),
                    crate::invite::handle_create(
                        req,
                        api,
                        server_pairing_info
                            .filter(|info| info.services() == crate::server::PairingServices::Full),
                    ),
                )
                .await;
                return match frame {
                    Some(frame) => out_tx.send_priority(frame).await.is_ok(),
                    None => true,
                };
            }
        }
        if let Some(req) = host::classify(value) {
            // Metadata registration does not install a provider for unrelated
            // host dispatch or invite/alias consumers. Keep their absent path.
            let exec_runtime = limiter.host_exec();
            let host_environment = control
                .filter(|control| control.services() == control::SystemServices::Full)
                .map(|control| control.host_environment())
                .or_else(|| {
                    server_pairing_info
                        .filter(|info| info.services() == crate::server::PairingServices::Full)
                        .map(|info| info.host_environment())
                });
            // Slow path: spawn so `host.exec` and friends can't block the read
            // loop (UDS HOL fix). `openInEditor` in particular awaits an
            // FE-served reverse RPC on this same connection (§5.14) — running
            // it inline would deadlock frame reads until the reverse timeout.
            // The response slot is reserved up front (see
            // [`finish_slow_path_rpc`]); if the connection has since closed
            // the send is dropped silently.
            let Ok(slot) = out_tx.reserve_priority().await else {
                return false;
            };
            let permit = match limiter.try_acquire() {
                Ok(permit) => permit,
                Err(overloaded) => {
                    drop(slot);
                    return reject_overloaded(&method, rpc_id, out_tx, overloaded).await;
                }
            };
            let api = Arc::clone(api);
            let bus = bus.clone();
            let reverse = reverse.clone();
            let context = context.clone();
            let (rpc_id, method) = (rpc_id.clone(), method.clone());
            subs.track_rpc_task(tokio::spawn(async move {
                let _request_guard = request_guard;
                context
                    .run(async {
                        finish_slow_path_rpc(
                            permit,
                            panic_guard::guard_frame(
                                &method,
                                rpc_id,
                                host::handle_with_host_environment(
                                    req,
                                    api.as_ref(),
                                    Some(&bus),
                                    host_environment,
                                    is_local,
                                    &reverse,
                                    &exec_runtime,
                                ),
                            ),
                            slot,
                        )
                        .await;
                    })
                    .await;
            }));
            return true;
        }
        if let Some(req) = browser::classify(value) {
            // Slow path: `browser.exec` awaits an FE-served reverse RPC on this
            // same connection (§12.4), so run it off the read loop for the same
            // reason as `host::classify` — inline would block frame reads until
            // the reverse timeout. The registry methods share the path (they
            // hit SQLite) and take the connection's hello'd identity as the
            // reporting host plus the reverse registry for presence. The host
            // is the identity `client.hello` bound onto the registry entry —
            // not the `client_id` slot, which `drafts.*` mints lazily without
            // a handshake and must not qualify a connection to host tabs. Only
            // the host reports and `listTabs { hosted: true }` resolve it (an
            // O(1) index lookup); the per-workspace `listTabs` and `exec` do
            // not use it and skip the lock entirely.
            let Ok(slot) = out_tx.reserve_priority().await else {
                return false;
            };
            let permit = match limiter.try_acquire() {
                Ok(permit) => permit,
                Err(overloaded) => {
                    drop(slot);
                    return reject_overloaded(&method, rpc_id, out_tx, overloaded).await;
                }
            };
            let reverse = reverse.clone();
            let api = Arc::clone(api);
            let host_client_id = req
                .reports_as_host()
                .then(|| reverse_guard.bound_client_id())
                .flatten();
            // A guest's hello is never bound onto the registry; its tab
            // reports use the connection's own hello'd id (guestBrowserTabs).
            let guest_client_id = (!reverse.may_host_browser())
                .then(|| subs.hello.as_ref().map(|hello| hello.client_id().clone()))
                .flatten();
            let registry = subs
                .presence_registry
                .clone()
                .or_else(|| reverse_guard.registry());
            let context = context.clone();
            let (rpc_id, method) = (rpc_id.clone(), method.clone());
            subs.track_rpc_task(tokio::spawn(async move {
                let _request_guard = request_guard;
                context
                    .run(async {
                        let tabs = browser::TabContext {
                            api: api.as_ref(),
                            client_id: host_client_id.as_ref(),
                            guest_client_id: guest_client_id.as_ref(),
                            registry: registry.as_ref(),
                        };
                        finish_slow_path_rpc(
                            permit,
                            panic_guard::guard_frame(
                                &method,
                                rpc_id,
                                browser::handle(req, &reverse, tabs),
                            ),
                            slot,
                        )
                        .await;
                    })
                    .await;
            }));
            return true;
        }
        if let Some(req) = client::classify(value) {
            reverse_guard.retire_monitor_hello();
            let monitor_hello = crate::context::review_monitoring_hello(
                intent_core::review_monitor::ReviewMonitorRecipientSupport::from_capabilities(
                    if req.connection_role == client::ConnectionRole::ReviewMonitor {
                        req.capabilities.as_ref().unwrap_or(&Value::Null)
                    } else {
                        &Value::Null
                    },
                ),
            );
            if req.connection_role != client::ConnectionRole::Ordinary
                || reverse_guard.is_monitor_attachment()
            {
                let admitted = (|| {
                    if req.connection_role != client::ConnectionRole::ReviewMonitor
                        || req.client_id_invalid
                        || !req.id_present
                        || req
                            .capabilities
                            .as_ref()
                            .and_then(|v| v.get("reviewMonitoring"))
                            .and_then(Value::as_u64)
                            .is_none_or(|v| v < 1)
                    {
                        return None;
                    }
                    let canonical = ClientId::from_string(req.client_id.as_ref()?.clone());
                    // Attachments must present the actual acknowledged id, not
                    // a raw id that the handler silently namespaces for them.
                    if client::scope_to_caller(canonical.clone()) != canonical {
                        return None;
                    }
                    let principal = crate::context::current_caller()?.principal_id()?.clone();
                    let attachment = reverse_guard.prepare_monitor_attachment(
                        &canonical,
                        &principal,
                        monitor_hello.clone()?,
                    )?;
                    Some((canonical, attachment))
                })();
                if let Some((canonical, attachment)) = admitted {
                    let sent = out_tx
                        .send_priority(client::attachment_result(
                            &req,
                            &canonical,
                            is_local,
                            hello_version(control),
                        ))
                        .await
                        .is_ok();
                    if sent {
                        *client_id = Some(canonical);
                        attachment.acknowledge();
                    } else {
                        reverse_guard.retire_monitor_hello();
                    }
                    return sent;
                }
                if let Some(receipt) = monitor_hello {
                    receipt.retire();
                }
                return match client::reject_role(&req) {
                    Some(frame) => out_tx.send_priority(frame).await.is_ok(),
                    None => true,
                };
            }
            let mut bound = None;
            let frame = panic_guard::guard_frame(&method, rpc_id.clone(), async {
                // On a replica the hello's client row is a request write,
                // in its scope; the presence connect below stays outside
                // it (presence is per process by decision).
                let outcome = crate::stack_frame::boxed_await(|| {
                    fast_path_scoped(
                        api.as_ref(),
                        &method,
                        client::handle(
                            req,
                            api.as_ref(),
                            client_id,
                            is_local,
                            hello_version(control),
                            // Mark the resolved id active before the hello persists
                            // its client row (intent-hq/intent#8045), and for the
                            // connection's life once it succeeds: a concurrent
                            // superseded-id rehome then never moves this host,
                            // whether it binds now or after a later role change.
                            |id| reverse_guard.claim_hello(id),
                        ),
                    )
                })
                .await;
                bound = outcome.bound;
                client::with_local_whisper(
                    client::with_runtime_capabilities(
                        outcome.frame,
                        api.daemon_mode(),
                        control.and_then(|c| c.startup_status()).is_some(),
                        api.remote_machines_capability(),
                    ),
                    api.local_whisper_capability(),
                )
            })
            .await;
            // REV-2: bind the hello'd identity onto the registry entry; the
            // registry queues and publishes any `client:*` transition.
            let hello_ok = bound.is_some();
            let bound_client = bound
                .as_ref()
                .map(|claimed| claimed.identity().client_id.clone());
            let ordinary_source = bound.as_ref().and_then(|claimed| {
                let principal = crate::context::current_caller()?.principal_id()?.clone();
                reverse_guard.prepare_ordinary_monitor_source(
                    claimed.identity().client_id.clone(),
                    principal,
                )
            });
            if let Some(claimed) = bound {
                reverse
                    .set_browser_member(crate::context::may_manage_workspaces(api.as_ref()).await);
                if let Some(principal) = crate::context::current_caller()
                    .and_then(|caller| caller.principal_id().cloned())
                {
                    reverse_guard.bind_device(claimed.identity().clone(), principal);
                }
                // A successful hello keeps its reservation, paired with the
                // identity, until the connection closes or hellos again; the
                // previous hello's binding is released only after this bind.
                // A detached guard (registry shutting down) reserves nothing.
                if let crate::reverse::ClaimedHello::Reserved(hello) = claimed {
                    reverse_guard.bind(&hello);
                    subs.hello = Some(hello);
                }
            }
            // Multiplayer w5: a hello'd connection is online for its
            // principal. Best-effort — a refusal (no wire caller) only
            // means this connection never counts as present.
            if hello_ok {
                subs.presence.attach(api);
                if let Err(e) = api.presence_connect(subs.presence.id().to_string()).await {
                    tracing::debug!(error = %e, "presence: connect skipped");
                }
                if let Some(client_id) = bound_client {
                    api.presence_bind_client(subs.presence.id().to_string(), client_id);
                }
            }
            return match frame {
                Some(frame) => {
                    let acknowledged = hello_ok
                        && serde_json::from_str::<Value>(&frame)
                            .is_ok_and(|value| value.get("result").is_some());
                    let sent = out_tx.send_priority(frame).await.is_ok();
                    if sent && acknowledged {
                        if let Some(source) = ordinary_source {
                            source.acknowledge();
                        }
                        if let Some(receipt) = monitor_hello {
                            receipt.acknowledge();
                        }
                    }
                    sent
                }
                None => true,
            };
        }
        if let Some(req) = crate::backends::classify(value) {
            let identity = reverse_guard
                .bound_client_id()
                .and_then(|id| reverse_guard.registry()?.client_identity(&id));
            let frame = panic_guard::guard_frame(
                &method,
                rpc_id.clone(),
                crate::backends::handle(req, api.as_ref(), identity),
            )
            .await;
            return match frame {
                Some(frame) => out_tx.send_priority(frame).await.is_ok(),
                None => true,
            };
        }
        if let Some(req) = drafts::classify(value) {
            if matches!(req.method, drafts::DraftMethod::Get) {
                // `drafts.get` only reads the current `client_id` binding and
                // hits SQLite; run it off the connection read loop so a DB read
                // never delays dispatching subsequent frames (e.g.
                // `chat.subscribe`).
                let Ok(slot) = out_tx.reserve_priority().await else {
                    return false;
                };
                let permit = match limiter.try_acquire() {
                    Ok(permit) => permit,
                    Err(overloaded) => {
                        drop(slot);
                        return reject_overloaded(&method, rpc_id, out_tx, overloaded).await;
                    }
                };
                let api = Arc::clone(api);
                let mut client_id = client_id.clone();
                let context = context.clone();
                let (rpc_id, method) = (rpc_id.clone(), method.clone());
                subs.track_rpc_task(tokio::spawn(async move {
                    let _request_guard = request_guard;
                    context
                        .run(async {
                            finish_slow_path_rpc(
                                permit,
                                panic_guard::guard_frame(
                                    &method,
                                    rpc_id,
                                    crate::stack_frame::boxed_await(|| {
                                        fast_path_scoped(
                                            api.as_ref(),
                                            &method,
                                            drafts::handle(req, api.as_ref(), &mut client_id),
                                        )
                                    }),
                                ),
                                slot,
                            )
                            .await;
                        })
                        .await;
                }));
                return true;
            }
            // `drafts.set` / `drafts.clear` stay inline so lazy `client_id`
            // minting and write-before-read ordering hold for a following
            // `drafts.get`.
            let frame = panic_guard::guard_frame(
                &method,
                rpc_id.clone(),
                crate::stack_frame::boxed_await(|| {
                    fast_path_scoped(
                        api.as_ref(),
                        &method,
                        drafts::handle(req, api.as_ref(), client_id),
                    )
                }),
            )
            .await;
            return match frame {
                Some(frame) => out_tx.send_priority(frame).await.is_ok(),
                None => true,
            };
        }
        if let Some(req) = presence::classify(value) {
            let frame = panic_guard::guard_frame(
                &method,
                rpc_id.clone(),
                presence::handle(req, api, &mut subs.presence),
            )
            .await;
            return match frame {
                Some(frame) => out_tx.send_priority(frame).await.is_ok(),
                None => true,
            };
        }
        // `AssertUnwindSafe` over `&mut ConnSubs` is sound here: if a
        // subscribe handler panics after `tokio::spawn(forward_*)` but before
        // `subs.insert(...)`, the forwarder is spawned but unregistered, so
        // unsubscribe/`replaceGroup` can't reach it. The leak is bounded — the
        // forwarder exits when its `out_tx.send` fails after the connection
        // closes — and the registry itself is never left mid-mutation.
        if let Some(sub) = subscriptions::classify(value) {
            return panic_guard::guard_send(
                &method,
                rpc_id.clone(),
                out_tx,
                // Boxed off this frame: `process_captured_frame` sits close to
                // the default test stack (see `crate::stack_frame`).
                crate::stack_frame::boxed_await(|| {
                    handle_sub_fast_path(sub, api, bus, out_tx, subs)
                }),
            )
            .await;
        }
        if let Some(req) = crate::agent_workers::classify(value) {
            return panic_guard::guard_send(
                &method,
                rpc_id.clone(),
                out_tx,
                handle_workers_subscribe(req, api, bus, out_tx, subs),
            )
            .await;
        }
        if let Some(fast_path) = events::classify(value) {
            return panic_guard::guard_send(
                &method,
                rpc_id.clone(),
                out_tx,
                crate::stack_frame::boxed_await(|| {
                    fast_path_scoped(
                        api.as_ref(),
                        &method,
                        handle_fast_path(fast_path, api, bus, out_tx, subs),
                    )
                }),
            )
            .await;
        }
    }
    // Slow path: the ported-methods dispatcher can touch any service, so spawn
    // it too. Owns the raw frame so the read loop can advance to the next line.
    // Thread connection context (UDS vs TCP) through so ServerControl can guard
    // self-terminating stop calls.
    // Identity comes from the already-parsed frame — no re-parse of `raw`.
    // An unparseable frame gets `id: null` (per JSON-RPC, error responses to
    // unknown/invalid frames use a null id), so a panic in `handle_message`
    // (which owns the -32700 reply) still yields a response instead of
    // silently hanging the client.
    let (rpc_id, method) = parsed.as_ref().map_or_else(
        || (Some(Value::Null), String::new()),
        panic_guard::request_identity,
    );
    // A frame that fails parse/envelope validation never reaches a service:
    // `handle_message` answers it with `-32700`/`-32600` immediately. Gating it
    // on the limiter would mask those codes behind `-32011` (and would silently
    // drop an invalid notification-shaped frame that the router must still
    // answer), so run it inline — it is pure, instant work on the read loop.
    if !is_dispatchable(parsed.as_ref()) {
        let frame =
            panic_guard::guard_frame(&method, rpc_id, handle_message(api.as_ref(), raw)).await;
        return match frame {
            Some(frame) => out_tx.send_priority(frame).await.is_ok(),
            None => true,
        };
    }
    let Ok(slot) = out_tx.reserve_priority().await else {
        return false;
    };
    let permit = match limiter.try_acquire() {
        Ok(permit) => permit,
        Err(overloaded) => {
            drop(slot);
            return reject_overloaded(&method, rpc_id, out_tx, overloaded).await;
        }
    };
    // Only real user-message front doors carry device provenance. Never trust
    // clientId/messageMetadata fields as the sender, nor inherit it on wakes.
    let is_remote_transport = crate::context::is_tcp_connection();
    let browser_ingress = parsed.as_ref().and_then(|frame| {
        browser_message_ingress(frame, reverse_guard.bound_client_id(), is_remote_transport)
    });
    let api = api.clone();
    let raw = raw.to_string();
    let context = context.clone();
    subs.track_rpc_task(tokio::spawn(async move {
        let _request_guard = request_guard;
        context
            .run(async {
                finish_prepared_rpc(
                    &context,
                    permit,
                    panic_guard::guard_prepared(
                        &method,
                        rpc_id,
                        crate::stack_frame::boxed_await(|| {
                            intent_core::browser_message::with_browser_message_ingress(
                                browser_ingress,
                                crate::router::prepare_message(api.as_ref(), &raw),
                            )
                        }),
                    ),
                    slot,
                )
                .await;
            })
            .await;
    }));
    true
}

/// Dispatch one frame of an attached app connection (§5.60). The level
/// allowlist is exact and default-deny; an allowed method runs on the
/// router with only [`Caller::App`] bound (no wire credential, no desktop
/// connection), never inside the administrator frame context the read loop
/// captured, so no service can see this request as the owner's.
async fn dispatch_app_frame(
    app: Arc<intent_core::apps::AppPrincipal>,
    parsed: Option<&Value>,
    raw: &str,
    api: &Arc<dyn WorkspaceApi>,
    out_tx: &OutboundSender,
    limiter: &RpcLimiter,
    request_guard: crate::rpc_limit::RequestGuard,
) -> bool {
    let (mut rpc_id, method) = parsed.map_or_else(
        || (Some(Value::Null), String::new()),
        panic_guard::request_identity,
    );
    // Only a real notification (an object naming a method) goes unanswered;
    // a batch array or other shapeless frame gets a null-id refusal.
    if rpc_id.is_none() && method.is_empty() {
        rpc_id = Some(Value::Null);
    }
    if !crate::app_conn::app_allows(&app, &method) {
        tracing::debug!(
            method,
            app_id = %app.app_id,
            "refusing RPC: method is not on the app allowlist"
        );
        return refuse_forbidden(&method, rpc_id, out_tx).await;
    }
    // An attached app connection skips `process_captured_frame`'s gates, so
    // a cloud tenant's refusal list (A0 §6.8) and a self-hosted orchestrator's
    // head-execution policy are checked here too.
    if api.tenant_kind().is_cloud() {
        if let Some(refusal) = catalog::cloud_tenant_refusal(&method) {
            return refuse_cloud_tenant(&method, refusal, rpc_id, out_tx).await;
        }
    } else if !api.host_isolation_policy().allow_head_execution
        && matches!(
            catalog::cloud_tenant_refusal(&method),
            Some(catalog::CloudRefusal::HeadExecution)
        )
    {
        return refuse_orchestrator_head_execution(&method, rpc_id, out_tx).await;
    }
    let Ok(slot) = out_tx.reserve_priority().await else {
        return false;
    };
    let permit = match limiter.try_acquire() {
        Ok(permit) => permit,
        Err(overloaded) => {
            drop(slot);
            return reject_overloaded(&method, rpc_id, out_tx, overloaded).await;
        }
    };
    let api = Arc::clone(api);
    let raw = raw.to_string();
    let is_tcp = crate::context::is_tcp_connection();
    let origin = crate::context::current_rpc_origin();
    tokio::spawn(crate::context::with_rpc_origin(
        origin,
        crate::context::with_credential_context(
            is_tcp,
            Some(intent_core::Caller::App(app)),
            None,
            None,
            async move {
                let _request_guard = request_guard;
                finish_slow_path_rpc(
                    permit,
                    panic_guard::guard_frame(&method, rpc_id, handle_message(api.as_ref(), &raw)),
                    slot,
                )
                .await;
            },
        ),
    ));
    true
}

/// Capture only human-message front doors; caller metadata cannot supply a device.
fn browser_message_ingress(
    frame: &serde_json::Value,
    client_id: Option<intent_core::ClientId>,
    is_remote_transport: bool,
) -> Option<intent_core::browser_message::BrowserMessageIngress> {
    let method = frame["method"].as_str()?;
    if method == "workspace.create" {
        let has_initial_agent = frame["params"]["initialAgent"].is_object()
            || frame["params"]["importSession"].is_object();
        return has_initial_agent.then(|| {
            intent_core::browser_message::BrowserMessageIngress::with_remote_transport(
                client_id,
                is_remote_transport,
            )
        });
    }
    if method == "agent.compact" {
        let then_message = frame["params"]["thenMessage"].as_object()?;
        let mut metadata = then_message
            .get("messageMetadata")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        if let Some(metadata) = metadata.as_object_mut() {
            metadata.remove(intent_core::FROM_PRINCIPAL_ID_KEY);
        }
        return intent_core::is_human_authored_metadata(Some(&metadata)).then(|| {
            intent_core::browser_message::BrowserMessageIngress::with_remote_transport(
                client_id,
                is_remote_transport,
            )
        });
    }
    if !matches!(
        method,
        "agent.sendMessage" | "agent.queueMessage" | "agent.sendToTask" | "agent.editAndRegenerate"
    ) {
        return None;
    }
    let mut metadata = frame["params"]["messageMetadata"].clone();
    if let Some(metadata) = metadata.as_object_mut() {
        metadata.remove(intent_core::FROM_PRINCIPAL_ID_KEY);
    }
    intent_core::is_human_authored_metadata(Some(&metadata)).then(|| {
        intent_core::browser_message::BrowserMessageIngress::with_remote_transport(
            client_id,
            is_remote_transport,
        )
    })
}

/// Finish one detached slow-path RPC: await the guarded `handler`, release
/// the limiter slot, then deliver the response frame (if any) into the
/// priority-lane `slot` the read loop reserved before spawning the task.
///
/// The split of responsibilities is the point:
///
/// - **Backpressure** is applied by the read loop's `reserve_priority().await`
///   BEFORE a limiter slot is claimed. When a connection's writer stalls and
///   its priority lane fills, that connection's own read loop parks on the
///   reservation — it stops reading frames and holds no limiter permit while
///   waiting, so a slow client throttles only itself.
/// - **The limiter permit covers handler execution only.** Delivering the
///   response into the pre-reserved slot is non-blocking, so the permit is
///   released the moment the handler completes and outbound-lane wait time is
///   never charged against `maxOutstandingRpcs` — one slow connection cannot
///   pin every slot and reject all other clients with `-32011`.
/// - **Responses stay inside the bounded lane.** Each in-flight task holds a
///   reserved slot, not a parked send outside the channel, so the number of
///   response frames buffered per connection can never exceed
///   [`PRIORITY_CAPACITY`] — a client that sends without reading cannot grow
///   an unbounded backlog of completed responses.
///
/// Panic safety is unchanged: `guard_frame` already catches handler panics,
/// and both the permit and the slot are owned by this future, so an unwind
/// that does escape still releases them when the spawned task dies. A
/// handler that yields no frame (notification) drops the unused slot,
/// returning the capacity.
async fn finish_slow_path_rpc(
    permit: Option<OwnedSemaphorePermit>,
    handler: impl Future<Output = Option<String>>,
    slot: mpsc::OwnedPermit<crate::OutboundFrame>,
) {
    let frame = handler.await;
    drop(permit);
    if let Some(frame) = frame {
        slot.send(frame.into());
    }
}

/// Qualified final validation is handler work. Its one-use packet already
/// owns the original bounded slot and encoded frame; the action only moves it.
async fn finish_prepared_rpc(
    context: &crate::context::CapturedFrame,
    permit: Option<OwnedSemaphorePermit>,
    handler: impl Future<Output = Option<crate::router::PreparedReply>>,
    slot: mpsc::OwnedPermit<crate::OutboundFrame>,
) {
    use futures::FutureExt as _;

    let Some(reply) = handler.await else { return };
    let Some((kind, id)) = reply.service else {
        drop(permit);
        slot.send(reply.frame.into());
        return;
    };
    let Some(scope) = context.read_scope() else {
        drop(permit);
        slot.send(reply.frame.into());
        return;
    };
    // Attach the original service's final-egress owner before admission. A
    // failed binding is a refusal, never a downgrade to an ordinary frame.
    let bound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        scope
            .bind_private_output(&reply.frame)
            .and_then(|owner| match owner {
                Some(owner) if owner.frame() == reply.frame => {
                    Ok(crate::OutboundFrame::private(owner))
                }
                Some(_) => Err(intent_core::Error::Internal(
                    "private output binding mismatch".into(),
                )),
                None => Ok(reply.frame.into()),
            })
    }));
    let frame = match bound {
        Ok(Ok(frame)) => frame,
        Ok(Err(error)) => {
            drop(permit);
            slot.send(crate::router::delivery_error(&id, error).into());
            return;
        }
        Err(_) => {
            drop(permit);
            slot.send(panic_guard::internal_error_frame(&id).into());
            return;
        }
    };
    let mut packet = Some((slot, frame));
    let mut permit = permit;
    let mut transfer = || {
        let (slot, frame) = packet.take().ok_or_else(|| {
            intent_core::Error::Internal("repository response already transferred".into())
        })?;
        drop(permit.take());
        slot.send(frame);
        Ok(())
    };
    let result = std::panic::AssertUnwindSafe(async { scope.deliver(kind, &mut transfer).await })
        .catch_unwind()
        .await;
    // A broken owner cannot send twice or undo an already admitted transfer.
    // The refusal encoder and fallback send are outside all owner locks.
    if let Some((slot, _withheld)) = packet {
        let frame = match result {
            Ok(Err(error)) => crate::router::delivery_error(&id, error),
            Ok(Ok(())) | Err(_) => panic_guard::internal_error_frame(&id),
        };
        drop(permit);
        slot.send(frame.into());
    }
}

/// Whether a generic frame can actually reach a service handler, i.e. it
/// passes the envelope validation [`handle_message`] performs before dispatch
/// (§9: `-32700` for unparseable JSON, `-32600` for a bad envelope). Only
/// dispatchable frames are gated by the outstanding-RPC limiter; everything
/// else is answered inline so the error matrix is unchanged under load.
/// Delegates to the router's [`check_envelope`] so both paths share one
/// implementation of the envelope-validity rules.
/// The `server.version` a `client.hello` advertises: the composition root's
/// daemon version (intent-hq/intent#7256). Only library-level compositions
/// without a control surface (no daemon binary) fall back to this crate's.
fn hello_version(control: Option<&Arc<dyn SystemControl>>) -> &str {
    control.map_or(crate::VERSION, |control| control.daemon_version())
}

fn is_dispatchable(parsed: Option<&Value>) -> bool {
    matches!(
        parsed.map(check_envelope),
        Some(EnvelopeCheck::Valid { .. })
    )
}

/// Reject one over-limit slow-path frame (`server.maxOutstandingRpcs`): a
/// request echoes `-32011 "Server overloaded"` with its `id`, a notification
/// (no `id`) is dropped without a response per PROTOCOL §9. Returns `false`
/// only when the outbound channel is closed.
///
/// Sustained overload rejects a frame per read, so only the transition into
/// saturation warns; the individual rejections log at `debug` to keep the log
/// readable exactly when it matters most.
async fn reject_overloaded(
    method: &str,
    rpc_id: Option<Value>,
    out_tx: &OutboundSender,
    overloaded: Overloaded,
) -> bool {
    if overloaded.newly_saturated {
        tracing::warn!(
            method,
            "outstanding slow-path RPC limit reached; rejecting requests with -32011"
        );
    } else {
        tracing::debug!(
            method,
            "rejecting RPC: outstanding slow-path RPC limit reached"
        );
    }
    match rpc_id {
        Some(id) => out_tx
            .send_priority(events::error_frame(
                &id,
                OVERLOAD_ERROR_CODE,
                OVERLOAD_ERROR_MESSAGE,
            ))
            .await
            .is_ok(),
        None => !out_tx.is_closed(),
    }
}

/// Refuse one frame from a non-administrator connection whose method is
/// outside [`catalog::COLLABORATOR_METHODS`]: a request echoes
/// `-32003 "Forbidden"` with its `id`, a notification (no `id`) is dropped
/// without a response per PROTOCOL §9. Returns `false` only when the outbound
/// channel is closed.
async fn refuse_forbidden(method: &str, rpc_id: Option<Value>, out_tx: &OutboundSender) -> bool {
    tracing::debug!(
        method,
        "refusing RPC: method is not on the collaborator allowlist"
    );
    match rpc_id {
        Some(id) => out_tx
            .send_priority(events::error_frame(
                &id,
                catalog::FORBIDDEN_ERROR_CODE,
                catalog::FORBIDDEN_ERROR_MESSAGE,
            ))
            .await
            .is_ok(),
        None => !out_tx.is_closed(),
    }
}

/// Whether a request's `params.workspaceId` (or any `…WorkspaceId` param)
/// names a machine's hidden home record ([`intent_core::HOME_RECORD_PREFIX`]).
pub(crate) fn names_home_record(value: &Value) -> bool {
    value
        .get("params")
        .and_then(Value::as_object)
        .is_some_and(|params| {
            params.iter().any(|(key, value)| {
                (key == "workspaceId" || key.ends_with("WorkspaceId"))
                    && value.as_str().is_some_and(intent_core::is_home_record_id)
            })
        })
}

/// Answer a request naming a hidden home record as one naming a workspace
/// that does not exist (`-32602`, `data.code: "not-found"`); a notification
/// is dropped. Returns `false` only when the outbound channel is closed.
async fn refuse_home_record(rpc_id: Option<Value>, out_tx: &OutboundSender) -> bool {
    match rpc_id {
        Some(id) => out_tx
            .send_priority(events::error_frame_with_data(
                &id,
                -32602,
                "Workspace not found",
                &json!({ "code": "not-found" }),
            ))
            .await
            .is_ok(),
        None => !out_tx.is_closed(),
    }
}

/// Refuse one frame outside [`catalog::NODE_MODE_METHODS`] on a daemon in
/// node mode: a request echoes `-32003` with `data.code: "node-mode"`, a
/// notification is dropped without a response. Returns `false` only when the
/// outbound channel is closed.
/// Run a connection fast path's handler in the scope it belongs in: on a
/// replica, every method `replica_gate` serves as `Local` runs inside the
/// replica's request-write scope, as the router's calls do (the
/// `LocalUnscoped` ones, presence and stream registration, run as they
/// are); off a replica, the request-safe fast-path writes
/// (`request_role::REQUEST_SAFE_FAST_PATHS`) run in a request-write scope
/// when the switch is on. Elsewhere `f` runs as is.
async fn fast_path_scoped<F: Future>(api: &dyn WorkspaceApi, method: &str, f: F) -> F::Output {
    let log = if api.is_replica() {
        let local = crate::replica_gate::call_decision(method, &serde_json::Map::new(), false)
            == crate::replica_gate::ReplicaDecision::Local;
        local.then(|| api.replica_scope()).flatten()
    } else {
        crate::request_role::fast_path_write_scope(method)
    };
    match log {
        Some(log) => intent_core::request_scope::scope(log, f).await,
        None => f.await,
    }
}

/// Refuse a method a replica does not serve (`replica_gate`): `-32003`
/// `owner-required` naming the lease holder; nothing ran. A notification
/// gets no frame.
async fn refuse_owner_required(
    api: &dyn WorkspaceApi,
    method: &str,
    rpc_id: Option<Value>,
    out_tx: &OutboundSender,
) -> bool {
    tracing::debug!(
        method,
        "replica: refusing a method only the lease holder runs"
    );
    match rpc_id {
        Some(id) => {
            let (code, message, data) =
                crate::replica_gate::refusal(method, api.replica_lease_holder().as_deref());
            out_tx
                .send_priority(events::error_frame_with_data(&id, code, &message, &data))
                .await
                .is_ok()
        }
        None => !out_tx.is_closed(),
    }
}

async fn refuse_cloud_tenant(
    method: &str,
    refusal: catalog::CloudRefusal,
    rpc_id: Option<Value>,
    out_tx: &OutboundSender,
) -> bool {
    tracing::debug!(
        method,
        class = refusal.as_str(),
        "refusing RPC: cloud tenant"
    );
    let detail = match refusal {
        catalog::CloudRefusal::Membership => {
            format!("{method}: membership and invites are managed in your Intent cloud account")
        }
        catalog::CloudRefusal::Credential => {
            format!(
                "{method}: Intent cloud tenants use cloud sign-in, not pairing or server tokens"
            )
        }
        catalog::CloudRefusal::HeadExecution => {
            format!("{method} runs only on a machine for an Intent cloud tenant")
        }
        catalog::CloudRefusal::SharedServerState => {
            format!("{method}: plugins are not available for Intent cloud tenants yet")
        }
    };
    match rpc_id {
        Some(id) => out_tx
            .send_priority(events::error_frame_with_data(
                &id,
                catalog::FORBIDDEN_ERROR_CODE,
                catalog::CLOUD_MANAGED_ERROR_MESSAGE,
                &catalog::cloud_managed_error_data(&detail),
            ))
            .await
            .is_ok(),
        None => !out_tx.is_closed(),
    }
}

async fn refuse_orchestrator_head_execution(
    method: &str,
    rpc_id: Option<Value>,
    out_tx: &OutboundSender,
) -> bool {
    tracing::debug!(
        method,
        "refusing RPC: self-hosted orchestrator head execution disabled"
    );
    let detail = intent_core::orchestrator_head_execution_refusal_message(method);
    let message = format!("Not available on an orchestrator: {detail}");
    match rpc_id {
        Some(id) => out_tx
            .send_priority(events::error_frame_with_data(
                &id,
                catalog::FORBIDDEN_ERROR_CODE,
                &message,
                &catalog::orchestrator_mode_error_data(&detail),
            ))
            .await
            .is_ok(),
        None => !out_tx.is_closed(),
    }
}

async fn refuse_node_mode(method: &str, rpc_id: Option<Value>, out_tx: &OutboundSender) -> bool {
    tracing::debug!(method, "refusing RPC: not on the node-mode list");
    match rpc_id {
        Some(id) => out_tx
            .send_priority(events::error_frame_with_data(
                &id,
                catalog::FORBIDDEN_ERROR_CODE,
                catalog::NODE_MODE_ERROR_MESSAGE,
                &catalog::node_mode_error_data(&format!("{method} is not served in node mode")),
            ))
            .await
            .is_ok(),
        None => !out_tx.is_closed(),
    }
}

/// `agent.workers.subscribe` (§5.5b): authorize via the list read, admit
/// within the per-connection cap, ack, push the seq-0 snapshot, then one
/// complete snapshot per change. The bus subscription is taken BEFORE the
/// seq-0 read so no change is missed, and every later push re-reads the
/// projection instead of forwarding event data, so a push is never older than
/// one already sent. Returns `false` when the outbound channel is closed.
pub(crate) async fn handle_workers_subscribe(
    req: crate::agent_workers::WorkersSubscribe,
    api: &Arc<dyn WorkspaceApi>,
    bus: &EventBus,
    out_tx: &OutboundSender,
    subs: &mut ConnSubs,
) -> bool {
    let crate::agent_workers::WorkersSubscribe { id, params } = req;
    let reply = |code: i32, message: &str, data_code: &str| {
        events::error_frame_with_data(&id.echo, code, message, &json!({ "code": data_code }))
    };
    let ids = crate::router::wire_id(&params, "workspaceId")
        .zip(crate::router::wire_id(&params, "agentId"));
    let Some((workspace_id, agent_id)) = ids else {
        let frame = reply(
            -32602,
            "workspaceId and agentId must be nonempty strings of at most 256 bytes without control characters",
            "invalid-params",
        );
        return !id.present || out_tx.send_priority(frame).await.is_ok();
    };
    let (workspace_id, agent_id) = (
        WorkspaceId::from(workspace_id),
        AgentId::from(agent_id.as_str()),
    );
    // `workspace:updated` carries membership changes: each one re-checks the
    // caller's access so a revoked member's subscription ends promptly even
    // when the agent's workers are quiet.
    let subscription = bus.subscribe(SubscriptionFilter {
        event_types: vec![
            intent_core::events::AGENT_WORKERS_CHANGED.to_string(),
            WORKSPACE_UPDATED.to_string(),
        ],
        workspace_id: Some(workspace_id.0.clone()),
        batch_window: None,
        collaborator_only: crate::context::is_non_administrator_caller(),
        ..Default::default()
    });
    let snapshot = match api
        .agent_workers_list(workspace_id.clone(), agent_id.clone())
        .await
    {
        Ok(snapshot) => snapshot,
        Err(e) => {
            let frame = match e {
                intent_core::Error::InvalidParams(m) | intent_core::Error::InvalidInput(m) => {
                    reply(-32602, &m, "invalid-params")
                }
                intent_core::Error::NotFound(_) | intent_core::Error::Forbidden(_) => {
                    reply(-32602, "Agent not found", "not-found")
                }
                other => events::error_frame(&id.echo, -32603, &other.to_string()),
            };
            return !id.present || out_tx.send_priority(frame).await.is_ok();
        }
    };
    // Reclaim every worker subscription whose forwarder ended (agent gone,
    // access lost): its registry entry and its capacity slot. The registry
    // therefore never holds more than the cap of ended worker entries.
    subs.reclaim_finished_workers();
    if subs.worker_subs.len() >= crate::agent_workers::MAX_WORKER_SUBSCRIPTIONS {
        let frame = reply(
            -32602,
            "Too many agent.workers subscriptions on this connection",
            "capacity",
        );
        return !id.present || out_tx.send_priority(frame).await.is_ok();
    }
    let subscription_id = events::next_subscription_id();
    if id.present {
        let ack = events::success_frame(&id.echo, &json!({ "subscriptionId": subscription_id }));
        if out_tx.send_priority(ack).await.is_err() {
            return false;
        }
    }
    let initial = subscriptions::build_snapshot_push(&subscription_id, 0, &snapshot);
    if out_tx.send_bulk(initial).await.is_err() {
        return false;
    }
    let handle = spawn_forwarder(forward_workers(
        subscription,
        Arc::clone(api),
        workspace_id,
        agent_id,
        subscription_id.clone(),
        out_tx.clone(),
    ));
    subs.insert(subscription_id.clone(), handle, None, None);
    subs.worker_subs.insert(subscription_id);
    true
}

/// Push a fresh complete snapshot whenever the selected agent's projection
/// changes. Ends when the connection closes or the read is refused (the agent
/// is gone or the caller lost access).
async fn forward_workers(
    mut subscription: Subscription,
    api: Arc<dyn WorkspaceApi>,
    workspace_id: WorkspaceId,
    agent_id: AgentId,
    subscription_id: String,
    out_tx: OutboundSender,
) {
    let mut seq = 0_u64;
    while let Some(batch) = subscription.recv().await {
        let changed = batch.iter().any(|e| {
            e.event_type == intent_core::events::AGENT_WORKERS_CHANGED
                && e.data.get("agentId").and_then(Value::as_str) == Some(agent_id.0.as_str())
        });
        let membership = batch.iter().any(|e| e.event_type == WORKSPACE_UPDATED);
        if !changed && !membership {
            continue;
        }
        let Ok(snapshot) = api
            .agent_workers_list(workspace_id.clone(), agent_id.clone())
            .await
        else {
            // Access lost or agent gone: end the stream. The per-connection
            // cap does not count a finished forwarder.
            return;
        };
        if !changed {
            continue;
        }
        seq += 1;
        let frame = subscriptions::build_snapshot_push(&subscription_id, seq, &snapshot);
        if out_tx.send_bulk(frame).await.is_err() {
            return;
        }
    }
}

/// Handle a classified `events.subscribe` / `events.unsubscribe` request,
/// mirroring `handleSubscribe` / `handleUnsubscribe`. Returns `false` when the
/// outbound channel is closed. `pub(crate)` for the conn-level collaborator
/// fan-out test in `events::tests`.
pub(crate) async fn handle_fast_path(
    fast_path: FastPath,
    api: &Arc<dyn WorkspaceApi>,
    bus: &EventBus,
    out_tx: &OutboundSender,
    subs: &mut ConnSubs,
) -> bool {
    match fast_path {
        FastPath::Fence { id, params } => recovery::fence(id, &params, out_tx, subs),
        FastPath::Subscribe { id, params } => match events::parse_subscribe_params(&params) {
            Ok(p) => {
                let events::SubscribeParams {
                    event_types,
                    workspace_id,
                    replace_group,
                    loss_recovery,
                } = p;
                if loss_recovery && !id.present {
                    return true;
                }
                if let Some(group) = replace_group.as_deref() {
                    subs.remove_group(api, group).await;
                }
                // Canonical WS bridge: each accepted event is delivered
                // individually (no server-side coalescing, §6.6). A
                // non-administrator connection keeps whatever patterns it
                // asked for (and its subscription id) but only allowlisted
                // types ever match (multiplayer w3), and every matched event
                // is then checked against the subscriber's membership of its
                // workspace at delivery (`MembershipGate`); a side
                // subscription on `workspace:updated` feeds unshares to the
                // gate so a removal tears delivery down at once — and, for
                // a subscription scoped to one `workspaceId`, ends it.
                // Channel-only types (`note:presence`, multiplayer w5) never
                // travel on this firehose for anyone: they reach only the
                // note's `note.presence.subscribe` lease holders.
                let gate = events::MembershipGate::for_current_caller(api);
                let scoped_workspace = workspace_id.clone();
                let membership_events = gate.as_ref().map(|_| {
                    bus.subscribe(SubscriptionFilter {
                        event_types: vec![
                            WORKSPACE_UPDATED.to_string(),
                            intent_core::events::WORKSPACE_DELETED.to_string(),
                            intent_core::events::HOST_MEMBERS_CHANGED.to_string(),
                        ],
                        workspace_id: None,
                        batch_window: None,
                        collaborator_only: true,
                        member_execution_events: true,
                        ..Default::default()
                    })
                });
                let host_removal_control = crate::context::is_non_administrator_caller()
                    && api.subscribe_principal_revocations().is_some()
                    && workspace_id.as_ref().is_none_or(String::is_empty)
                    && event_types.iter().any(|pattern| {
                        intent_services::events::event_type_matches(
                            intent_core::events::HOST_MEMBERS_CHANGED,
                            pattern,
                        )
                    });
                let subscription_id = events::next_subscription_id();
                let local_entry = LocalEventSubEntry {
                    subscription_id: subscription_id.clone(),
                    event_types: event_types.clone(),
                    workspace_id: workspace_id.clone(),
                };
                let filter = SubscriptionFilter {
                    event_types,
                    workspace_id,
                    batch_window: None,
                    collaborator_only: gate.is_some(),
                    member_execution_events: true,
                    exclude_channel_only: true,
                    ..Default::default()
                };
                let monitor_recipient = crate::context::capture_monitor_events();
                let subscription = match &monitor_recipient {
                    Some(recipient) => {
                        bus.subscribe_monitor(filter, recipient.clone(), subscription_id.clone())
                    }
                    None => bus.subscribe(filter),
                };
                // Enqueue the response (priority lane) before spawning the
                // forwarder (bulk lane); the writer drains priority first, so
                // it can never be preceded by an `events.event` notification.
                if id.present {
                    let mut result = json!({ "subscriptionId": subscription_id });
                    if loss_recovery {
                        result["lossRecovery"] = json!(1);
                    }
                    let frame = events::success_frame(&id.echo, &result);
                    if out_tx.send_priority(frame).await.is_err() {
                        return false;
                    }
                }
                // Spawned with the request context re-established: the gate's
                // membership re-reads run under the subscriber's caller.
                let lifetime = recovery::Lifetime::new();
                let mut fences = vec![subscription.fence_handle()];
                if let Some(membership) = &membership_events {
                    fences.push(membership.fence_handle());
                }
                let local_subs_ref = Arc::clone(&subs.local_event_subs);
                let sub_id_on_exit = subscription_id.clone();
                let on_exit = crate::forward::ForwardChannelDropGuard::new(move || {
                    local_subs_ref
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .retain(|entry| entry.subscription_id != sub_id_on_exit);
                });
                let handle = spawn_forwarder(recovery::forward_with_stream_hooks(
                    Arc::clone(api),
                    subscription,
                    gate.map(|gate| (gate, membership_events.expect("paired with gate"))),
                    scoped_workspace,
                    subscription_id.clone(),
                    out_tx.clone(),
                    host_removal_control,
                    loss_recovery,
                    lifetime.clone(),
                    Some(on_exit),
                    Some(Arc::clone(&subs.stream_ledger)),
                ));
                subs.insert(subscription_id.clone(), handle, replace_group, None);
                subs.local_event_subs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(local_entry);
                subs.subs
                    .get_mut(&subscription_id)
                    .expect("just inserted")
                    .host_removal_control = host_removal_control;
                if loss_recovery {
                    subs.subs
                        .get_mut(&subscription_id)
                        .expect("inserted")
                        .recovery = Some(recovery::Lease { fences, lifetime });
                }
                subs.subs
                    .get_mut(&subscription_id)
                    .expect("inserted")
                    .monitor_recipient = monitor_recipient;
                true
            }
            Err(msg) => send_fast_path_error(id, &msg, out_tx).await,
        },
        FastPath::Unsubscribe { id, params } => match events::parse_unsubscribe_id(&params) {
            Ok(subscription_id) => {
                let success = subs.remove(api, &subscription_id).await;
                if id.present {
                    let frame = events::success_frame(&id.echo, &json!({ "success": success }));
                    return out_tx.send_priority(frame).await.is_ok();
                }
                true
            }
            Err(msg) => send_fast_path_error(id, &msg, out_tx).await,
        },
    }
}

/// Send a `-32602` error for a fast-path request, but only when it had an `id`
/// (notifications get no response). Returns `false` if the channel is closed.
async fn send_fast_path_error(id: events::IdInfo, message: &str, out_tx: &OutboundSender) -> bool {
    if id.present {
        let frame = events::error_frame(&id.echo, -32602, message);
        return out_tx.send_priority(frame).await.is_ok();
    }
    true
}

/// Handle a classified `note.subscribe` / `note.unsubscribe` request (TB-0 §1).
/// Subscribe wires the bus subscription FIRST (so concurrent mutations are
/// captured), enqueues the `{ subscriptionId }` response, then spawns the
/// forwarder that emits the snapshot (seq 0) and tails deltas. Returns `false`
/// when the outbound channel is closed. `pub(crate)` for the conn-level chat
/// lifecycle test in `subscriptions::tests`.
pub(crate) async fn handle_sub_fast_path(
    sub: SubFastPath,
    api: &Arc<dyn WorkspaceApi>,
    bus: &EventBus,
    out_tx: &OutboundSender,
    subs: &mut ConnSubs,
) -> bool {
    match sub {
        SubFastPath::Subscribe {
            id,
            channel: Channel::PresenceFocus,
            params,
        } => presence_focus::subscribe(id, params, api, bus, out_tx, subs).await,
        SubFastPath::Subscribe {
            id,
            channel: Channel::Note,
            params,
        } => match subscriptions::parse_note_subscribe_params(&params) {
            Ok(p) => {
                let subscriptions::NoteSubscribeParams {
                    workspace_id,
                    replace_group,
                    projection,
                    max_content_bytes,
                    snapshot_limit,
                } = p;
                // Time the request-to-snapshot interval (intent-hq/intent#3707):
                // the fast-path never enters the `rpc_dispatch` span, so this
                // timer is its duration guardrail. Started before the
                // replace-group cleanup so a costly removal scan is included
                // in the measured interval.
                let timer = subscriptions::SnapshotTimer::start(Channel::Note, &workspace_id);
                if let Some(group) = replace_group.as_deref() {
                    subs.remove_group(api, group).await;
                }
                // Subscribe before the snapshot so a mutation racing the read is
                // captured and re-emitted as a delta (idempotent over-delivery,
                // §1.3). Each matched event is delivered individually (no
                // coalescing) to keep `seq` strictly monotonic.
                let subscription = bus.subscribe(SubscriptionFilter {
                    event_types: vec![
                        NOTE_CREATED.to_string(),
                        NOTE_UPDATED.to_string(),
                        NOTE_DELETED.to_string(),
                    ],
                    workspace_id: Some(workspace_id.clone()),
                    batch_window: None,
                    collaborator_only: crate::context::is_non_administrator_caller(),
                    ..Default::default()
                });
                let subscription_id = events::next_subscription_id();
                // Enqueue the response (priority lane) before spawning the
                // forwarder (bulk lane); the writer drains priority first, so it
                // can never be preceded by a `subscription.push` notification (§3.4).
                if id.present {
                    let frame = events::success_frame(
                        &id.echo,
                        &json!({ "subscriptionId": subscription_id }),
                    );
                    if out_tx.send_priority(frame).await.is_err() {
                        return false;
                    }
                }
                let membership = ChannelMembership::for_current_caller(api, bus, &workspace_id);
                let handle = spawn_forwarder(forward_note_subscription(
                    api.clone(),
                    WorkspaceId::from(workspace_id),
                    projection,
                    max_content_bytes,
                    snapshot_limit,
                    subscription,
                    membership,
                    subscription_id.clone(),
                    out_tx.clone(),
                    timer,
                ));
                subs.insert(subscription_id, handle, replace_group, None);
                true
            }
            Err(msg) => send_fast_path_error(id, &msg, out_tx).await,
        },
        // The per-note `note.presence` channel (multiplayer w5): subscribing
        // IS the "I am viewing" signal, so the join runs first — it is
        // member-gated and returns the seq-0 snapshot (`{ viewers }`, the
        // subscriber included) — and a refusal is the request's error reply
        // (`-32602 not-found` for a non-member), never a subscription. The
        // forwarder owns the viewer lease: dropping it (unsubscribe,
        // `replaceGroup`, close, own unshare) publishes the `left`.
        SubFastPath::Subscribe {
            id,
            channel: Channel::NotePresence,
            params,
        } => match subscriptions::parse_comment_subscribe_params(&params) {
            Ok(p) => {
                let subscriptions::CommentSubscribeParams {
                    workspace_id,
                    note_id,
                    replace_group,
                    snapshot_limit: _,
                } = p;
                let timer =
                    subscriptions::SnapshotTimer::start(Channel::NotePresence, &workspace_id);
                if let Some(group) = replace_group.as_deref() {
                    subs.remove_group(api, group).await;
                }
                // Subscribe before the join so the join's own `joined` (and
                // any racing viewer) is delivered as a delta after the
                // snapshot (idempotent over-delivery, §1.3).
                let subscription = bus.subscribe(SubscriptionFilter {
                    event_types: subscriptions::channel_event_types(Channel::NotePresence),
                    workspace_id: Some(workspace_id.clone()),
                    batch_window: None,
                    collaborator_only: crate::context::is_non_administrator_caller(),
                    ..Default::default()
                });
                let subscription_id = events::next_subscription_id();
                subs.presence.attach(api);
                let joined = api
                    .note_presence_join(
                        subs.presence.id().to_string(),
                        subscription_id.clone(),
                        WorkspaceId::from(workspace_id.clone()),
                        NoteId::from(note_id.clone()),
                    )
                    .await;
                let snapshot = match joined {
                    Ok(snapshot) => snapshot,
                    Err(e) => {
                        return match presence::respond(id.present, &id.echo, Err(e)) {
                            Some(frame) => out_tx.send_priority(frame).await.is_ok(),
                            None => true,
                        };
                    }
                };
                let lease =
                    presence::NoteLease::new(api.clone(), subs.presence.id(), &subscription_id);
                if id.present {
                    let frame = events::success_frame(
                        &id.echo,
                        &json!({ "subscriptionId": subscription_id }),
                    );
                    if out_tx.send_priority(frame).await.is_err() {
                        return false;
                    }
                }
                let membership = ChannelMembership::for_current_caller(api, bus, &workspace_id);
                let handle = spawn_forwarder(forward_note_presence_subscription(
                    NoteId::from(note_id),
                    snapshot,
                    subscription,
                    membership,
                    subscription_id.clone(),
                    out_tx.clone(),
                    timer,
                    lease,
                ));
                subs.insert_note_lease(subscription_id, handle, replace_group);
                true
            }
            Err(msg) => send_fast_path_error(id, &msg, out_tx).await,
        },
        // The per-agent `chat` channel (CS-0) reuses the same
        // subscribe-before-snapshot discipline as the note channel, but is
        // scoped by `agentId` (not `workspaceId`) and emits a `messages[]`
        // object snapshot from `agent.getConversation`. The bus subscription
        // tails the chat stream family (`chat:stream:delta` + tool/end/message
        // signals); the forwarder isolates it to one agent by
        // `sessionId == agentId`.
        SubFastPath::Subscribe {
            id,
            channel: Channel::Chat,
            params,
        } => match subscriptions::parse_chat_subscribe_params(&params) {
            Ok(p) => {
                let subscriptions::ChatSubscribeParams {
                    limit,
                    agent_id,
                    since_message_id,
                    since_seq,
                    timeline,
                    delta_encoding,
                    progressive_history,
                    projection,
                    replace_group,
                } = p;
                let history_recipient = crate::context::capture_monitor_history();
                // Time the request-to-snapshot interval (intent-hq/intent#3707),
                // started before the replace-group cleanup so a costly removal
                // scan is included in the measured interval.
                let timer = subscriptions::SnapshotTimer::start(Channel::Chat, &agent_id);
                if let Some(group) = replace_group.as_deref() {
                    subs.remove_group(api, group).await;
                }
                // The chat channel is per-agent, not workspace-scoped, so the
                // bus filter carries no `workspaceId`; the forwarder narrows the
                // stream family to this agent (cross-agent isolation). A
                // non-administrator's live chunk/tool deltas are mapped from
                // the event payload, not re-read, so the same delivery-time
                // `MembershipGate` as `events.subscribe` decides whether the
                // subscriber may see the agent's workspace; its side
                // subscription on `workspace:updated` tears the stream down
                // on the subscriber's own removal (multiplayer w3).
                let gate = events::MembershipGate::for_current_caller(api);
                let membership_events = gate.as_ref().map(|_| {
                    bus.subscribe(SubscriptionFilter {
                        event_types: vec![
                            WORKSPACE_UPDATED.to_string(),
                            intent_core::events::WORKSPACE_DELETED.to_string(),
                            intent_core::events::HOST_MEMBERS_CHANGED.to_string(),
                        ],
                        workspace_id: None,
                        batch_window: None,
                        collaborator_only: true,
                        member_execution_events: true,
                        ..Default::default()
                    })
                });
                let filter = SubscriptionFilter {
                    event_types: subscriptions::channel_event_types(Channel::Chat),
                    workspace_id: None,
                    batch_window: None,
                    collaborator_only: gate.is_some(),
                    member_execution_events: true,
                    ..Default::default()
                };
                let subscription = match history_recipient.clone() {
                    Some(owner) => bus.subscribe_history(filter, agent_id.clone(), owner),
                    None => bus.subscribe(filter),
                };
                let subscription_id = events::next_subscription_id();
                // Logged before the response enqueue so a client that vanishes
                // mid-reply still leaves the subscribe record behind. The
                // failure arm below closes it with a teardown record: no
                // forwarder or registry entry exists yet, so nothing else
                // could ever emit the terminal record for this id.
                subscriptions::trace_chat_subscribe(
                    &agent_id,
                    &subscription_id,
                    since_message_id.is_some() || since_seq.is_some(),
                );
                if id.present {
                    let frame = events::success_frame(
                        &id.echo,
                        &json!({ "subscriptionId": subscription_id }),
                    );
                    if out_tx.send_priority(frame).await.is_err() {
                        subscriptions::trace_chat_teardown(&agent_id, &subscription_id);
                        return false;
                    }
                }
                let lifecycle = ChatLifecycle {
                    scope: agent_id.clone(),
                    subscription_id: subscription_id.clone(),
                };
                let handle = spawn_forwarder(crate::context::with_monitor_history(
                    history_recipient.clone(),
                    forward_chat_subscription(
                        api.clone(),
                        AgentId::from(agent_id),
                        since_message_id,
                        since_seq,
                        timeline,
                        delta_encoding,
                        projection,
                        subscription,
                        gate.map(|gate| (gate, membership_events.expect("paired with gate"))),
                        subscription_id.clone(),
                        out_tx.clone(),
                        timer,
                        limit,
                        progressive_history,
                    ),
                ));
                subs.insert(
                    subscription_id.clone(),
                    handle,
                    replace_group,
                    Some(lifecycle),
                );
                subs.subs
                    .get_mut(&subscription_id)
                    .expect("just inserted")
                    .history_recipient = history_recipient;
                true
            }
            Err(msg) => send_fast_path_error(id, &msg, out_tx).await,
        },
        // TB-5 channels (`task`/`agent`/`workspace`/`comment`) reuse the same
        // subscribe-before-snapshot discipline as the note channel; only the
        // param scope, bus filter, and snapshot/delta mapper differ.
        SubFastPath::Subscribe {
            id,
            channel,
            params,
        } => {
            let parsed = parse_channel_params(channel, &params);
            match parsed {
                Ok(ChannelParams {
                    workspace_id,
                    note_id,
                    replace_group,
                    include_retired,
                    snapshot_limit,
                }) => {
                    // Time the request-to-snapshot interval (intent-hq/intent#3707),
                    // started before the replace-group cleanup so a costly
                    // removal scan is included in the measured interval.
                    let timer = subscriptions::SnapshotTimer::start(
                        channel,
                        workspace_id.as_deref().unwrap_or("global"),
                    );
                    if let Some(group) = replace_group.as_deref() {
                        subs.remove_group(api, group).await;
                    }
                    let filter_ws = if subscriptions::channel_is_global(channel) {
                        None
                    } else {
                        workspace_id.clone()
                    };
                    let subscription = bus.subscribe(SubscriptionFilter {
                        event_types: subscriptions::channel_event_types(channel),
                        workspace_id: filter_ws,
                        batch_window: None,
                        collaborator_only: crate::context::is_non_administrator_caller(),
                        member_execution_events: true,
                        ..Default::default()
                    });
                    // The global `workspace` channel re-reads its rows and
                    // scopes its tombstones itself (see the forwarder); the
                    // workspace-scoped channels take the membership boundary.
                    let membership = workspace_id
                        .as_deref()
                        .and_then(|ws| ChannelMembership::for_current_caller(api, bus, ws));
                    let subscription_id = events::next_subscription_id();
                    if id.present {
                        let frame = events::success_frame(
                            &id.echo,
                            &json!({ "subscriptionId": subscription_id }),
                        );
                        if out_tx.send_priority(frame).await.is_err() {
                            return false;
                        }
                    }
                    let handle = spawn_forwarder(forward_channel_subscription(
                        api.clone(),
                        channel,
                        workspace_id
                            .map_or_else(|| WorkspaceId::from(String::new()), WorkspaceId::from),
                        note_id.map(NoteId::from),
                        subscription,
                        membership,
                        subscription_id.clone(),
                        out_tx.clone(),
                        timer,
                        include_retired,
                        snapshot_limit,
                    ));
                    subs.insert(subscription_id, handle, replace_group, None);
                    true
                }
                Err(msg) => send_fast_path_error(id, &msg, out_tx).await,
            }
        }
        SubFastPath::Unsubscribe { id, params } => match events::parse_unsubscribe_id(&params) {
            Ok(subscription_id) => {
                let success = subs.remove(api, &subscription_id).await;
                if id.present {
                    let frame = events::success_frame(&id.echo, &json!({ "success": success }));
                    return out_tx.send_priority(frame).await.is_ok();
                }
                true
            }
            Err(msg) => send_fast_path_error(id, &msg, out_tx).await,
        },
    }
}

/// Spawn a subscription forwarder with the subscribing connection's request
/// context re-established for the task's whole lifetime: the seq-0 snapshot
/// and every later delta re-read run through `api`, so they need the same
/// transport origin and [`Caller`](crate::context::Caller) the inline
/// request had (multiplayer w1 — without it `workspace.subscribe` rows
/// carried no `myRole`, intent-hq/intentd#1868).
fn spawn_forwarder<F>(forwarder: F) -> JoinHandle<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let is_tcp = crate::context::is_tcp_connection();
    let caller = crate::context::current_caller();
    let credential = intent_core::caller::current_wire_credential();
    let desktop = intent_core::desktop::current_connection();
    let origin = crate::context::current_rpc_origin();
    // Heap-pin before composing task-local scopes: large chat forwarders would
    // otherwise be copied through each wrapper on the subscribing task's stack.
    let forwarder = Box::pin(forwarder);
    tokio::spawn(crate::context::with_rpc_origin(
        origin,
        crate::context::with_credential_context(is_tcp, caller, credential, desktop, forwarder),
    ))
}

/// A non-administrator subscriber's delivery-time membership boundary on a
/// workspace-scoped collection channel (`note` / `task` / `agent` /
/// `comment`, multiplayer w3). The channels' `added` / `updated` rows come
/// from guarded re-reads, but their `removedIds` tombstones are mapped from
/// the event alone, so every event is checked against the
/// [`events::MembershipGate`] before mapping; the side subscription on the
/// workspace's `workspace:updated` feeds membership changes to the gate, and
/// the subscriber's own unshare ends the forwarder.
struct ChannelMembership {
    gate: events::MembershipGate,
    events: Option<Subscription>,
    workspace_id: String,
}

impl ChannelMembership {
    /// The boundary for the current request's caller on `workspace_id`, or
    /// `None` for an administrator (or unbound) caller.
    fn for_current_caller(
        api: &Arc<dyn WorkspaceApi>,
        bus: &EventBus,
        workspace_id: &str,
    ) -> Option<Self> {
        let gate = events::MembershipGate::for_current_caller(api)?;
        let events = bus.subscribe(SubscriptionFilter {
            event_types: vec![
                WORKSPACE_UPDATED.to_string(),
                intent_core::events::WORKSPACE_DELETED.to_string(),
                intent_core::events::HOST_MEMBERS_CHANGED.to_string(),
            ],
            workspace_id: None,
            batch_window: None,
            collaborator_only: true,
            member_execution_events: true,
            ..Default::default()
        });
        Some(Self {
            gate,
            events: Some(events),
            workspace_id: workspace_id.to_string(),
        })
    }
}

/// The next batch of `subscription` a channel forwarder may map, with the
/// events `membership` refuses removed (every event when the subscriber is
/// no member). `None` once the bus closes or the subscriber's own unshare of
/// the channel's workspace arrives — the forwarder ends.
async fn recv_visible(
    subscription: &mut Subscription,
    membership: &mut Option<ChannelMembership>,
) -> Option<Vec<Arc<Event>>> {
    let Some(ChannelMembership {
        gate,
        events,
        workspace_id,
    }) = membership.as_mut()
    else {
        return subscription.recv_shared().await;
    };
    loop {
        tokio::select! {
            biased;
            maybe = async { events.as_mut().expect("guarded").recv_shared().await },
                if events.is_some() =>
            {
                match maybe {
                    Some(batch) => {
                        for event in &batch {
                            gate.observe_membership_event(event);
                            if gate.is_own_unshare(event)
                                && event.workspace_id.as_str() == workspace_id
                            {
                                return None;
                            }
                        }
                    }
                    None => *events = None,
                }
            },
            maybe = subscription.recv_shared() => {
                let batch = maybe?;
                let mut visible = Vec::with_capacity(batch.len());
                for event in batch {
                    if gate.allows(&event).await {
                        visible.push(event);
                    }
                }
                return Some(visible);
            }
        }
    }
}

/// Per-subscription forwarder for the `note` collection channel. Materializes
/// the snapshot (seq 0) from `list_notes`, then maps each `note:*` change event
/// to a `{ added, updated, removedIds }` delta (re-reading the entity, §2.2) at
/// the next seq. Owns `seq`, so strict monotonicity holds without shared state.
/// Aborted by [`ConnSub`] on unsubscribe / disconnect. The subscription's
/// `projection` (v8.2, monorepo#3586 — mirroring `note.list`, §5.2) is fixed
/// at subscribe time: slim serves bounded `note_list_slim_row`s on the seq-0
/// snapshot AND every `added`/`updated` delta, so no note-channel frame class
/// escapes the bound; full (`None`) keeps the rows byte-identical to before.
#[expect(clippy::too_many_arguments)]
async fn forward_note_subscription(
    api: Arc<dyn WorkspaceApi>,
    workspace_id: WorkspaceId,
    projection: Option<intent_core::NoteListProjection>,
    max_content_bytes: Option<usize>,
    snapshot_limit: usize,
    mut subscription: Subscription,
    mut membership: Option<ChannelMembership>,
    subscription_id: String,
    out_tx: OutboundSender,
    timer: subscriptions::SnapshotTimer,
) {
    let notes = api.list_notes(&workspace_id).await.unwrap_or_default();
    let page = intent_core::note_read_bounds::PageRequest::new(
        Some(snapshot_limit),
        snapshot_limit,
        snapshot_limit,
        None,
    );
    let (rows, next) = intent_core::note_read_bounds::note_list_page(
        notes,
        workspace_id.as_str(),
        projection,
        max_content_bytes,
        &page,
        intent_core::note_read_bounds::NOTE_READ_BUDGET_BYTES,
    )
    .unwrap_or_default();
    let frame = subscriptions::build_paged_snapshot_push(
        &subscription_id,
        0,
        &Value::Array(rows),
        next.as_deref(),
    );
    if out_tx.send_bulk(frame).await.is_err() {
        return;
    }
    timer.snapshot_emitted();
    let mut seq: u64 = 1;
    while let Some(batch) = recv_visible(&mut subscription, &mut membership).await {
        for event in batch {
            if let Some(delta) = subscriptions::note_delta(
                api.as_ref(),
                &workspace_id,
                &event,
                projection,
                max_content_bytes,
            )
            .await
            {
                let frame = subscriptions::build_delta_push(&subscription_id, seq, &delta);
                if out_tx.send_bulk(frame).await.is_err() {
                    return;
                }
                seq += 1;
            }
        }
    }
}

/// Per-subscription forwarder for the per-agent `chat` channel (CS-0). Pushes
/// the seq-0 snapshot — the newest `agent.getConversation` page as the
/// `messages[]` object (CS-0 D3) — then tails the chat stream family
/// (`chat:stream:delta` + tool/end/message signals) FILTERED to this agent
/// (`sessionId == agentId`, cross-agent isolation).
///
/// The forwarder owns the filtered-subscription lifecycle (aborted by
/// [`ConnSub`] on unsubscribe / disconnect), the seq-0 snapshot, AND the
/// monotonic per-subscription delta `seq` (1, 2, …). Each tailed chat-family
/// event is translated by the stateful [`subscriptions::ChatDeltaState`] mapper
/// into a `{ added, updated, removedIds }` block delta (CS-0 D2/D4/D6) pushed in
/// strict seq order; `stream:end` reconciles against the persisted message so the
/// snapshot + deltas equal a fresh `getConversation` snapshot (CS-3).
///
/// `since_message_id` (§7.1 resume) trims the seq-0 snapshot to the messages
/// after that id (`resumed: true`) or falls back to the standard full page
/// (`resumed: false`) — see [`subscriptions::chat_snapshot`].
///
/// Transcript edits and replacements also re-emit a bounded snapshot at the
/// next seq. Recovery snapshots carry `resumed: false` so clients discard old
/// cached rows, including history outside the served page. Metadata-only
/// `agent:updated` events do not invalidate the transcript.
///
/// **Lag self-heal.** The broadcast ring drops this subscriber's oldest
/// undelivered events when it falls behind (slow consumer — e.g. the bulk lane
/// starved by large priority-lane responses). The loss is silent on the wire:
/// `seq` is assigned only to frames actually sent, so the client sees no gap —
/// a dropped turn tail (`chat:stream:delta` + `agent:stream:end`) would strand
/// the transcript mid-turn forever. On an in-band [`Delivery::Lagged`] marker
/// the forwarder therefore re-emits a fresh snapshot at the next `seq` (the
/// client's reconciler rebuilds from any snapshot with `seq >= expected`) and
/// reseeds the mapper from it — chosen over replaying the finalize/reconcile
/// path because a drop can also swallow whole `agent:message` rows and
/// tool-call events that reconcile (scoped to the in-flight assistant message)
/// would never restore, while the snapshot converges every §7.1 case with zero
/// protocol churn. Cost stays bounded: one
/// [`subscriptions::chat_recovery_snapshot`] (one server-clamped newest page,
/// retried at most once) per lag burst — queued markers and batches are
/// drained first, so a burst coalesces into ONE recovery read, and the
/// discarded queued events are already reflected in the snapshot (persisted
/// rows in the page, in-flight streamed content via the live-turn slot merge —
/// the same coherence argument as a fresh mid-turn subscribe; the one
/// qualifier: `route_notification` publishes a transient chunk delta BEFORE
/// updating the live-turn slot, so the snapshot can lag the discarded queue by
/// at most that one in-flight chunk, which the next full-text delta or the
/// turn-end persist supersedes — it can never strand).
///
/// Unlike the seq-0 snapshot, recovery must NOT degrade to an empty page on a
/// read failure: it lands at a LATER `seq` than content the client already
/// rendered, so an empty value would rebuild the transcript as blank. On a
/// persistent read failure the recovery stays PENDING — batches are discarded
/// (the eventual snapshot supersedes them) and the read is re-attempted on
/// the next delivery or after [`CHAT_RECOVERY_RETRY`], whichever comes first,
/// so the client keeps its rendered transcript until a good page converges it.
#[expect(clippy::too_many_arguments)]
async fn forward_chat_subscription(
    api: Arc<dyn WorkspaceApi>,
    agent_id: AgentId,
    since_message_id: Option<String>,
    since_seq: Option<i64>,
    timeline: subscriptions::ChatTimelineMode,
    delta_encoding: subscriptions::DeltaEncoding,
    projection: Option<intent_core::ConversationProjection>,
    subscription: Subscription,
    membership: Option<(events::MembershipGate, Subscription)>,
    subscription_id: String,
    out_tx: OutboundSender,
    timer: subscriptions::SnapshotTimer,
    limit: usize,
    progressive_history: bool,
) {
    let scope = agent_id.as_str().to_string();
    let reason = chat_subscription_loop_with_timeline(
        api,
        agent_id,
        since_message_id,
        since_seq,
        timeline,
        delta_encoding,
        projection,
        subscription,
        membership,
        subscription_id.clone(),
        out_tx,
        timer,
        limit,
        progressive_history,
    )
    .await;
    subscriptions::trace_chat_forwarder_exit(&scope, &subscription_id, reason);
}

/// Keep seq-0 reads, retry delays and outbound backpressure inside the same
/// cancellation boundary as the live tail. A queued own-unshare wins even
/// when the read or outbound reservation is ready on the same poll.
async fn wait_for_chat_initial<T>(
    work: impl std::future::Future<Output = T>,
    out_tx: &mpsc::Sender<crate::OutboundFrame>,
    gate: &mut Option<events::MembershipGate>,
    membership_events: &mut Option<Subscription>,
    agent_workspace: Option<&str>,
) -> Result<T, &'static str> {
    tokio::pin!(work);
    loop {
        tokio::select! {
            biased;
            () = out_tx.closed() => return Err("client_closed"),
            maybe = async { membership_events.as_mut().expect("guarded").recv().await },
                if membership_events.is_some() =>
            {
                match (maybe, gate.as_mut()) {
                    (Some(batch), Some(gate)) => {
                        for event in &batch {
                            gate.observe_membership_event(event);
                            if gate.is_own_unshare(event)
                                && agent_workspace.is_none_or(|workspace| workspace == event.workspace_id.as_str())
                            {
                                return Err("membership_revoked");
                            }
                        }
                    }
                    _ => *membership_events = None,
                }
            },
            result = &mut work => return Ok(result),
        }
    }
}

#[cfg(test)]
#[expect(clippy::too_many_arguments)]
async fn chat_subscription_loop(
    api: Arc<dyn WorkspaceApi>,
    agent_id: AgentId,
    since_message_id: Option<String>,
    delta_encoding: subscriptions::DeltaEncoding,
    projection: Option<intent_core::ConversationProjection>,
    subscription: Subscription,
    membership: Option<(events::MembershipGate, Subscription)>,
    subscription_id: String,
    out_tx: OutboundSender,
    timer: subscriptions::SnapshotTimer,
    limit: usize,
    progressive_history: bool,
) -> &'static str {
    chat_subscription_loop_with_timeline(
        api,
        agent_id,
        since_message_id,
        None,
        subscriptions::ChatTimelineMode::Raw,
        delta_encoding,
        projection,
        subscription,
        membership,
        subscription_id,
        out_tx,
        timer,
        limit,
        progressive_history,
    )
    .await
}

/// The snapshot-then-tail loop behind [`forward_chat_subscription`], returning
/// the fixed-vocabulary reason it exited for the lifecycle record:
/// `client_closed` (the outbound lane is gone), `bus_closed`, or
/// `membership_revoked` (the subscriber was removed from the agent's
/// workspace, multiplayer w3).
#[expect(clippy::too_many_arguments)]
async fn chat_subscription_loop_with_timeline(
    api: Arc<dyn WorkspaceApi>,
    agent_id: AgentId,
    since_message_id: Option<String>,
    since_seq: Option<i64>,
    timeline: subscriptions::ChatTimelineMode,
    delta_encoding: subscriptions::DeltaEncoding,
    projection: Option<intent_core::ConversationProjection>,
    mut subscription: Subscription,
    membership: Option<(events::MembershipGate, Subscription)>,
    subscription_id: String,
    out_tx: OutboundSender,
    timer: subscriptions::SnapshotTimer,
    limit: usize,
    progressive_history: bool,
) -> &'static str {
    // Send the initial seq-0 snapshot on the priority lane so large concurrent
    // RPC responses (e.g. `specialist.list`, `settings.list`) cannot preempt
    // the initial transcript behind the bulk queue. Everything after seq-0
    // (progressive history, live streaming deltas, recovery snapshots) stays on
    // the bulk lane. Ordering is preserved: `{ subscriptionId }` was queued on
    // priority before this task spawned, seq-0 follows it on priority, and the
    // writer always empties priority before taking any seq-1+ bulk frame.
    let priority_tx = out_tx.priority_sender();
    let out_tx = out_tx.bulk_sender();
    let (mut gate, mut membership_events) = match membership {
        Some((gate, sub)) => (Some(gate), Some(sub)),
        None => (None, None),
    };
    // The agent's workspace (the chat channel is keyed by agent, not
    // workspace): the subscriber's own unshare of THAT workspace ends the
    // forwarder. Resolved at subscribe time through the guarded `agent.get`
    // so a member removed BEFORE the agent's first stream event is still
    // torn down. Until the workspace is known (including a failed lookup),
    // any own-unshare cancels startup conservatively: it must not be consumed
    // and ignored merely because the scope lookup has not succeeded.
    let mut agent_workspace: Option<String> = if gate.is_some() {
        match wait_for_chat_initial(
            api.agent_get(agent_id.clone(), None),
            &out_tx,
            &mut gate,
            &mut membership_events,
            None,
        )
        .await
        {
            Ok(agent) => agent
                .ok()
                .map(|agent| agent.workspace_id.as_str().to_string()),
            Err(reason) => return reason,
        }
    } else {
        None
    };
    let initial = async {
        if timeline == subscriptions::ChatTimelineMode::Condensed {
            let snapshot =
                subscriptions::condensed_chat_snapshot(api.as_ref(), &agent_id, since_seq, limit)
                    .await;
            return Ok((snapshot, None));
        }
        let mut initial_history = None;
        let mut snapshot = if progressive_history && since_message_id.is_none() {
            Value::Null
        } else {
            subscriptions::chat_snapshot(
                api.as_ref(),
                &agent_id,
                since_message_id.as_deref(),
                projection,
                limit,
            )
            .await
        };
        if progressive_history {
            if snapshot["resumed"] == true {
                subscriptions::stamp_history_complete(&mut snapshot, limit);
            } else {
                loop {
                    match subscriptions::InitialHistory::start(api.as_ref(), &agent_id, limit).await
                    {
                        Ok((mut first, history)) => {
                            if since_message_id.is_some() {
                                first["resumed"] = json!(false);
                            }
                            snapshot = first;
                            if snapshot["initialHistory"]["complete"] != true {
                                initial_history = Some(history);
                            }
                            break;
                        }
                        Err(intent_core::Error::Forbidden(_) | intent_core::Error::NotFound(_)) => {
                            return Err("membership_revoked");
                        }
                        Err(_) => {
                            // A read failure is not history exhaustion. The outer
                            // selection also cancels this retry delay on revocation.
                            tokio::time::sleep(CHAT_RECOVERY_RETRY).await;
                        }
                    }
                }
            }
        }
        Ok((snapshot, initial_history))
    };
    let (mut snapshot, mut initial_history) = match wait_for_chat_initial(
        initial,
        &out_tx,
        &mut gate,
        &mut membership_events,
        agent_workspace.as_deref(),
    )
    .await
    {
        Ok(Ok(initial)) => initial,
        Ok(Err(reason)) | Err(reason) => return reason,
    };
    subscriptions::stamp_delta_encoding(&mut snapshot, delta_encoding);
    let frame = subscriptions::build_snapshot_push(&subscription_id, 0, &snapshot);
    match wait_for_chat_initial(
        priority_tx.reserve(),
        &priority_tx,
        &mut gate,
        &mut membership_events,
        agent_workspace.as_deref(),
    )
    .await
    {
        Ok(Ok(permit)) => permit.send(crate::context::chat_frame(frame)),
        Ok(Err(_)) => return "client_closed",
        Err(reason) => return reason,
    }
    drop(priority_tx);
    // Logged only after the frame is queued, so a full/closed lane never
    // leaves a snapshot record overstating progress (the `client_closed`
    // exit above is that path's terminal record).
    subscriptions::trace_chat_snapshot(agent_id.as_str(), &subscription_id, &snapshot);
    timer.snapshot_emitted();
    let mut state = subscriptions::ChatDeltaState::new(&agent_id, delta_encoding, projection);
    state.seed_from_snapshot(&snapshot);
    let mut condensed_reconcile = CondensedReconcileTracker::default();
    if timeline == subscriptions::ChatTimelineMode::Condensed {
        condensed_reconcile.observe_container(&snapshot);
    }
    // Backpressure conflation (see `crate::conflate`): built chunk deltas are
    // conflatable per block — full-text deltas merge latest-wins (each
    // carries the FULL accumulated text, D2, so the newest supersedes);
    // incremental deltas merge by `textDelta` concat (append-only fragments
    // compose, same as `terminal:data`). The buffer sits post-state (the
    // mapper consumed every event in order) and pre-seq: `seq` is assigned
    // only when a frame actually goes out, staying contiguous. Every other
    // delta (tool calls, `stream:end` reconcile, message rows) is a barrier
    // that flushes the buffer first, so a conflated chunk always lands before
    // its turn's terminal frame.
    let mut buffer: ConflationBuffer<ChatItem> = ConflationBuffer::new();
    let mut seq: u64 = 1;
    // Some(skipped) while a recovery snapshot is owed; zero denotes an
    // explicit transcript invalidation rather than a lag marker.
    let mut pending_recovery: Option<u64> = None;
    let mut history_frame: Option<Value> = None;
    let mut history_retry_at = tokio::time::Instant::now();
    let mut history_read: Option<intent_core::BoxFuture<'static, intent_core::Result<Value>>> =
        None;
    let mut held_events = std::collections::VecDeque::new();
    loop {
        if let Some(history) = initial_history.as_mut() {
            if history_frame.is_none() && history_read.is_none() {
                history_frame = history.next_frame();
                if let Some((before, remaining)) = history.batch_request() {
                    let api = api.clone();
                    let agent_id = agent_id.clone();
                    history_read = Some(Box::pin(async move {
                        tokio::time::sleep_until(history_retry_at).await;
                        api.agent_history_batch(agent_id, Some(before), remaining)
                            .await
                    }));
                }
            }
        }
        let replay_held = initial_history.is_none();
        // Membership retains priority. Ready history frames/reads precede the
        // live backlog, and a pending read survives unrelated bus deliveries.
        tokio::select! {
            biased;
            () = out_tx.closed() => return "client_closed",
            // Drain a buffered conflated delta as soon as the lane has room.
            permit = out_tx.reserve(), if !buffer.is_empty() => match permit {
                Ok(permit) => {
                    if let Some(item) = buffer.pop() {
                        permit.send(crate::context::chat_frame(item.into_frame(&subscription_id, seq)));
                        seq += 1;
                    }
                }
                Err(_) => return "client_closed",
            },
            // Membership changes invalidate the gate's cached verdicts
            // before the next matched event is considered; the subscriber's
            // own removal from the agent's workspace tears the stream down.
            maybe = async { membership_events.as_mut().expect("guarded").recv().await },
                if membership_events.is_some() =>
            {
                match (maybe, gate.as_mut()) {
                    (Some(batch), Some(gate)) => {
                        for event in &batch {
                            gate.observe_membership_event(event);
                            if gate.is_own_unshare(event)
                                && agent_workspace.as_deref().is_none_or(|workspace| workspace == event.workspace_id.as_str())
                            {
                                return "membership_revoked";
                            }
                        }
                    }
                    _ => membership_events = None,
                }
            },
            permit = out_tx.reserve(), if history_frame.is_some() => {
                let Ok(permit) = permit else { return "client_closed"; };
                let history = history_frame.take().expect("guarded");
                if let Some(message) = history.get("message") { state.seed_history_message(message); }
                permit.send(crate::context::chat_frame(subscriptions::build_history_push(&subscription_id, seq, &history)));
                seq += 1;
                if history["complete"] == true { initial_history = None; }
            }
            result = async { history_read.as_mut().expect("guarded").await }, if history_read.is_some() => {
                history_read = None;
                match result {
                    Ok(batch) => initial_history.as_mut().expect("active read").accept_batch(batch),
                    Err(intent_core::Error::Forbidden(_) | intent_core::Error::NotFound(_)) => return "membership_revoked",
                    Err(_) => history_retry_at = tokio::time::Instant::now() + CHAT_RECOVERY_RETRY,
                }
            }
            // A pending recovery with a quiet bus: retry on a timer so the
            // client is not left stale until the next event happens to arrive.
            () = tokio::time::sleep(CHAT_RECOVERY_RETRY), if pending_recovery.is_some() => {
                if !attempt_chat_recovery(
                    api.as_ref(), &agent_id, &subscription_id, timeline, delta_encoding, projection,
                    &mut seq, &out_tx, &mut state, &mut pending_recovery, &mut condensed_reconcile, limit, progressive_history,
                ).await {
                    return "client_closed";
                }
            }
            maybe = async {
                if replay_held && !held_events.is_empty() {
                    Some(Delivery::Batch(held_events.drain(..).collect()))
                } else {
                    subscription.recv_delivery().await
                }
            } => {
                let Some(delivery) = maybe else {
                    let _ = buffer
                        .drain_all(&out_tx, |item| {
                            let frame = item.into_frame(&subscription_id, seq);
                            seq += 1;
                            crate::context::chat_frame(frame)
                        })
                        .await;
                    return "bus_closed";
                };
                let batch = match delivery {
                    // While a recovery is owed, batches are discarded — the
                    // recovery snapshot (read after they were published)
                    // supersedes them — and each delivery re-attempts the read.
                    Delivery::Batch(_) if pending_recovery.is_some() => {
                        if !attempt_chat_recovery(
                            api.as_ref(), &agent_id, &subscription_id, timeline, delta_encoding, projection,
                            &mut seq, &out_tx, &mut state, &mut pending_recovery, &mut condensed_reconcile, limit, progressive_history,
                        ).await {
                            return "client_closed";
                        }
                        continue;
                    }
                    Delivery::Batch(batch) => batch,
                    Delivery::Fence(_) | Delivery::Monitor(_) => continue,
                    Delivery::HistoryChanged => {
                        // No private row crosses the bus. Re-read using this
                        // original chat recipient and bind the replacement
                        // snapshot to its freshly retained source fences.
                        // Earlier queued deltas/history are superseded by the
                        // same bounded recovery used for transcript replacement.
                        while subscription.try_recv_delivery().is_some() {}
                        initial_history = None;
                        history_frame = None;
                        history_read = None;
                        held_events.clear();
                        buffer = ConflationBuffer::new();
                        pending_recovery = Some(0);
                        if !attempt_chat_recovery(
                            api.as_ref(), &agent_id, &subscription_id, timeline, delta_encoding, projection,
                            &mut seq, &out_tx, &mut state, &mut pending_recovery, &mut condensed_reconcile, limit, progressive_history,
                        ).await {
                            return "client_closed";
                        }
                        continue;
                    }
                    // Upstream loss: the ring dropped events before delivery,
                    // possibly this agent's turn tail. Self-heal by re-emitting
                    // a fresh bounded snapshot at the next seq (see the doc
                    // comment above). Coalesce first: discard everything still
                    // queued (all published before the snapshot read below, so
                    // the snapshot supersedes it — persisted rows land in the
                    // page, in-flight content rides the live-turn slot merge)
                    // and fold further lag markers in, so one burst triggers
                    // exactly ONE bounded recovery read. Pending conflated
                    // deltas are superseded the same way and dropped with the
                    // pre-lag mapper state.
                    Delivery::Lagged(n) => {
                        let mut skipped = n;
                        while let Some(queued) = subscription.try_recv_delivery() {
                            if let Delivery::Lagged(more) = queued {
                                skipped = skipped.saturating_add(more);
                            }
                        }
                        tracing::warn!(
                            agent = %agent_id,
                            skipped,
                            "chat subscription lagged; re-emitting a fresh snapshot to converge"
                        );
                        initial_history = None;
                        history_frame = None;
                        history_read = None;
                        held_events.clear();
                        buffer = ConflationBuffer::new();
                        pending_recovery = Some(
                            pending_recovery.unwrap_or(0).saturating_add(skipped),
                        );
                        if !attempt_chat_recovery(
                            api.as_ref(), &agent_id, &subscription_id, timeline, delta_encoding, projection,
                            &mut seq, &out_tx, &mut state, &mut pending_recovery, &mut condensed_reconcile, limit, progressive_history,
                        ).await {
                            return "client_closed";
                        }
                        continue;
                    }
                };
                // Transcript edits/replacements invalidate both the client's
                // accumulated rows and this forwarder's per-turn block state.
                // Coalesce the already-published backlog before reading, just
                // like lag recovery: replaying it after the snapshot could
                // restore deleted rows or append incremental text twice.
                if batch.iter().any(|event| {
                    event.session_id.as_deref() == Some(agent_id.as_str())
                        && event.event_type == AGENT_UPDATED
                        && (event.data.get("truncatedCount").is_some()
                            || event.data.get("replacedCount").is_some())
                }) {
                    while subscription.try_recv_delivery().is_some() {}
                    initial_history = None;
                    history_frame = None;
                    history_read = None;
                    held_events.clear();
                    buffer = ConflationBuffer::new();
                    pending_recovery = Some(0);
                    if !attempt_chat_recovery(
                        api.as_ref(), &agent_id, &subscription_id, timeline, delta_encoding, projection,
                        &mut seq, &out_tx, &mut state, &mut pending_recovery, &mut condensed_reconcile, limit, progressive_history,
                    ).await {
                        return "client_closed";
                    }
                    continue;
                }
                if initial_history.is_some() {
                    // Preserve ordered live handoff without letting historical
                    // rows overwrite newer live deltas. Bound the hold queue;
                    // overflow converges through the existing recovery path.
                    held_events.extend(batch.into_iter().filter(|event| event.session_id.as_deref() == Some(agent_id.as_str())));
                    if held_events.len() > 256 {
                        initial_history = None;
                        history_frame = None;
                        history_read = None;
                        held_events.clear();
                        pending_recovery = Some(0);
                    }
                    continue;
                }
                for event in batch {
                    // Cross-agent isolation: only this agent's stream events
                    // belong to this subscription.
                    if event.session_id.as_deref() != Some(agent_id.as_str()) {
                        continue;
                    }
                    if agent_workspace.is_none() && !event.workspace_id.as_str().is_empty() {
                        agent_workspace = Some(event.workspace_id.as_str().to_string());
                    }
                    // Delivery-time membership (multiplayer w3): chunk and
                    // tool deltas are payload-mapped, so a non-member of the
                    // agent's workspace must be refused HERE, before the
                    // mapper sees the event.
                    if let Some(gate) = gate.as_mut() {
                        if !gate.allows(&event).await {
                            continue;
                        }
                    }
                    if timeline == subscriptions::ChatTimelineMode::Condensed {
                        match event.event_type.as_str() {
                            CHAT_STREAM_DELTA | AGENT_TOOL_CALL => {
                                if state.is_superseded_message(&event) {
                                    if !emit_condensed_settlement(
                                        api.as_ref(),
                                        &agent_id,
                                        &subscription_id,
                                        delta_encoding,
                                        projection,
                                        &mut seq,
                                        &out_tx,
                                        &mut buffer,
                                        &mut state,
                                        &mut pending_recovery,
                                        &mut condensed_reconcile,
                                        limit,
                                        true,
                                    )
                                    .await
                                    {
                                        return "client_closed";
                                    }
                                    if pending_recovery.is_some() {
                                        break;
                                    }
                                }
                                let conflatable = conflate::chat_event_conflatable(&event);
                                let Some(delta) = state.live_delta(&event) else {
                                    continue;
                                };
                                condensed_reconcile.note_live_stream_event();
                                if conflatable {
                                    if let Some((key, item)) = ChatItem::from_delta(&delta) {
                                        let (sid, s) = (&subscription_id, &mut seq);
                                        match conflate::offer(&mut buffer, key, item, &out_tx, |item| {
                                            let frame = item.into_frame(sid, *s);
                                            *s += 1;
                                            crate::context::chat_frame(frame)
                                        }) {
                                            Enqueue::Closed => return "client_closed",
                                            Enqueue::Sent | Enqueue::Buffered => continue,
                                            Enqueue::Overflow(item) => {
                                                let drained = buffer
                                                    .drain_all(&out_tx, |item| {
                                                        let frame = item.into_frame(&subscription_id, seq);
                                                        seq += 1;
                                                        crate::context::chat_frame(frame)
                                                    })
                                                    .await;
                                                if !drained {
                                                    return "client_closed";
                                                }
                                                let frame = item.into_frame(&subscription_id, seq);
                                                seq += 1;
                                                if out_tx.send(crate::context::chat_frame(frame)).await.is_err() {
                                                    return "client_closed";
                                                }
                                                continue;
                                            }
                                        }
                                    }
                                }
                                let drained = buffer
                                    .drain_all(&out_tx, |item| {
                                        let frame = item.into_frame(&subscription_id, seq);
                                        seq += 1;
                                        crate::context::chat_frame(frame)
                                    })
                                    .await;
                                if !drained {
                                    return "client_closed";
                                }
                                for part in subscriptions::split_chat_delta(delta, SLIM_PAGE_BUDGET_BYTES) {
                                    let frame = subscriptions::build_delta_push(&subscription_id, seq, &part);
                                    seq += 1;
                                    if out_tx.send(crate::context::chat_frame(frame)).await.is_err() {
                                        return "client_closed";
                                    }
                                }
                            }
                            AGENT_STREAM_END => {
                                if !emit_condensed_settlement(
                                    api.as_ref(),
                                    &agent_id,
                                    &subscription_id,
                                    delta_encoding,
                                    projection,
                                    &mut seq,
                                    &out_tx,
                                    &mut buffer,
                                    &mut state,
                                    &mut pending_recovery,
                                    &mut condensed_reconcile,
                                    limit,
                                    true,
                                )
                                .await
                                {
                                    return "client_closed";
                                }
                                if pending_recovery.is_some() {
                                    break;
                                }
                            }
                            AGENT_MESSAGE => {
                                if event.data.get("role").and_then(Value::as_str) == Some("assistant") {
                                    continue;
                                }
                                if !emit_condensed_settlement(
                                    api.as_ref(),
                                    &agent_id,
                                    &subscription_id,
                                    delta_encoding,
                                    projection,
                                    &mut seq,
                                    &out_tx,
                                    &mut buffer,
                                    &mut state,
                                    &mut pending_recovery,
                                    &mut condensed_reconcile,
                                    limit,
                                    false,
                                )
                                .await
                                {
                                    return "client_closed";
                                }
                                if pending_recovery.is_some() {
                                    break;
                                }
                            }
                            _ if subscriptions::is_condensed_promoted_update(&event) => {
                                if !emit_condensed_settlement(
                                    api.as_ref(),
                                    &agent_id,
                                    &subscription_id,
                                    delta_encoding,
                                    projection,
                                    &mut seq,
                                    &out_tx,
                                    &mut buffer,
                                    &mut state,
                                    &mut pending_recovery,
                                    &mut condensed_reconcile,
                                    limit,
                                    false,
                                )
                                .await
                                {
                                    return "client_closed";
                                }
                                if pending_recovery.is_some() {
                                    break;
                                }
                            }
                            _ => {}
                        }
                        continue;
                    }
                    let conflatable = conflate::chat_event_conflatable(&event);
                    let Some(delta) = state.delta(api.as_ref(), &event).await else {
                        continue;
                    };
                    if conflatable {
                        if let Some((key, item)) = ChatItem::from_delta(&delta) {
                            let (sid, s) = (&subscription_id, &mut seq);
                            match conflate::offer(&mut buffer, key, item, &out_tx, |item| {
                                let frame = item.into_frame(sid, *s);
                                *s += 1;
                                crate::context::chat_frame(frame)
                            }) {
                                Enqueue::Closed => return "client_closed",
                                Enqueue::Sent | Enqueue::Buffered => continue,
                                // Buffer at capacity: fall back to the
                                // original blocking backpressure — flush,
                                // then send this delta at the next seq.
                                Enqueue::Overflow(item) => {
                                    let drained = buffer
                                        .drain_all(&out_tx, |item| {
                                            let frame = item.into_frame(&subscription_id, seq);
                                            seq += 1;
                                            crate::context::chat_frame(frame)
                                        })
                                        .await;
                                    if !drained {
                                        return "client_closed";
                                    }
                                    let frame = item.into_frame(&subscription_id, seq);
                                    seq += 1;
                                    if out_tx.send(crate::context::chat_frame(frame)).await.is_err() {
                                        return "client_closed";
                                    }
                                    continue;
                                }
                            }
                        }
                    }
                    // Barrier: flush conflated deltas first, then block.
                    let drained = buffer
                        .drain_all(&out_tx, |item| {
                            let frame = item.into_frame(&subscription_id, seq);
                            seq += 1;
                            crate::context::chat_frame(frame)
                        })
                        .await;
                    if !drained {
                        return "client_closed";
                    }
                    // Single-message bound (§7.1): a terminal reconcile or
                    // row delta for a large row is split so each frame
                    // stays within the read budget.
                    for part in subscriptions::split_chat_delta(delta, SLIM_PAGE_BUDGET_BYTES) {
                        let frame = subscriptions::build_delta_push(&subscription_id, seq, &part);
                        seq += 1;
                        if out_tx.send(crate::context::chat_frame(frame)).await.is_err() {
                            return "client_closed";
                        }
                    }
                }
            }


        }
    }
}

/// Retry cadence for a pending recovery whose bounded page read keeps
/// failing (see [`forward_chat_subscription`]). Long enough to give a
/// transient store failure room to clear, short enough that a quiet bus does
/// not leave the client stale for long.
const CHAT_RECOVERY_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

/// One attempt at the owed recovery snapshot: read the bounded page
/// (fallibly — see [`subscriptions::chat_recovery_snapshot`]), and on success
/// emit it at the next `seq`, reseed the mapper, and clear the pending flag.
/// On a failed read the recovery stays pending for the caller to re-attempt.
/// Returns `false` only when the outbound lane is closed (caller returns).
/// Tracks the per-subscriber condensed reconciliation boundary so that if a
/// newer request scope lands before an older scope's settlement is processed
/// (e.g. under outbound backpressure), `emit_condensed_settlement` upgrades
/// from a tail-only `timeline_delta` to a bounded `snapshot` (`resumed: false`)
/// covering both scopes instead of leaving the older scope unreconciled.
#[derive(Default)]
struct CondensedReconcileTracker {
    last_settled_seq: Option<i64>,
    unsettled_scope_seq: Option<i64>,
}

impl CondensedReconcileTracker {
    fn observe_container(&mut self, container: &Value) {
        let mut max_persisted: Option<i64> = None;
        if let Some(items) = container.get("items").and_then(Value::as_array) {
            for item in items {
                if item.get("kind").and_then(Value::as_str) == Some("reply")
                    && item.get("isStreaming") == Some(&Value::Bool(true))
                {
                    continue;
                }
                if let Some(end_seq) = item.get("endSeq").and_then(Value::as_i64) {
                    max_persisted = Some(max_persisted.map_or(end_seq, |cur| cur.max(end_seq)));
                }
            }
        }
        if let Some(s) = max_persisted {
            self.last_settled_seq = Some(s);
        } else if let Some(total) = container.get("totalMessages").and_then(Value::as_i64) {
            self.last_settled_seq = (total > 0).then_some(total - 1);
        }
        if container.get("turnInFlight") == Some(&Value::Bool(true)) {
            self.unsettled_scope_seq = Some(self.last_settled_seq.unwrap_or(0));
        } else {
            self.unsettled_scope_seq = None;
        }
    }

    fn note_live_stream_event(&mut self) {
        if self.unsettled_scope_seq.is_none() {
            self.unsettled_scope_seq = Some(self.last_settled_seq.unwrap_or(0));
        }
    }

    fn covers_replace_from(&self, replace_from: i64) -> bool {
        if self.unsettled_scope_seq.is_some_and(|u| replace_from > u) {
            return false;
        }
        match self.last_settled_seq {
            Some(settled) => replace_from <= settled.saturating_add(1),
            None => replace_from == 0,
        }
    }
}

#[expect(clippy::too_many_arguments)]
async fn emit_condensed_settlement(
    api: &dyn WorkspaceApi,
    agent_id: &AgentId,
    subscription_id: &str,
    delta_encoding: subscriptions::DeltaEncoding,
    projection: Option<intent_core::ConversationProjection>,
    seq: &mut u64,
    out_tx: &mpsc::Sender<crate::OutboundFrame>,
    buffer: &mut ConflationBuffer<ChatItem>,
    state: &mut subscriptions::ChatDeltaState,
    pending_recovery: &mut Option<u64>,
    reconcile: &mut CondensedReconcileTracker,
    limit: usize,
    reset_turn: bool,
) -> bool {
    let drained = buffer
        .drain_all(out_tx, |item| {
            let frame = item.into_frame(subscription_id, *seq);
            *seq += 1;
            crate::context::chat_frame(frame)
        })
        .await;
    if !drained {
        return false;
    }
    if reset_turn {
        state.reset_turn();
    }
    match subscriptions::condensed_chat_settlement(api, agent_id, limit).await {
        Some(subscriptions::CondensedSettlement::TimelineDelta(td)) => {
            let replace_from = td
                .get("replaceFromSeq")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            if !reconcile.covers_replace_from(replace_from) {
                // Tail advanced into a newer request scope before the subscriber
                // reconciled its prior unsettled boundary; emit a bounded reset
                // snapshot so the earlier scope cannot remain stale or missing.
                let Some(mut snap) =
                    subscriptions::condensed_chat_recovery_snapshot(api, agent_id, limit).await
                else {
                    *pending_recovery = Some(0);
                    return true;
                };
                subscriptions::stamp_delta_encoding(&mut snap, delta_encoding);
                snap["resumed"] = Value::Bool(false);
                let frame = subscriptions::build_snapshot_push(subscription_id, *seq, &snap);
                *seq += 1;
                if out_tx
                    .send(crate::context::chat_frame(frame))
                    .await
                    .is_err()
                {
                    return false;
                }
                *state = subscriptions::ChatDeltaState::new(agent_id, delta_encoding, projection);
                state.seed_from_snapshot(&snap);
                reconcile.observe_container(&snap);
                return true;
            }
            let frame = subscriptions::build_timeline_delta_push(subscription_id, *seq, &td);
            *seq += 1;
            if out_tx
                .send(crate::context::chat_frame(frame))
                .await
                .is_err()
            {
                return false;
            }
            if let Some(items) = td.get("items") {
                if reset_turn {
                    state.seed_from_condensed_items(items, false);
                } else {
                    state.seed_condensed_items_history(items);
                }
            }
            reconcile.observe_container(&td);
            true
        }
        Some(subscriptions::CondensedSettlement::ResetSnapshot(mut snap)) => {
            subscriptions::stamp_delta_encoding(&mut snap, delta_encoding);
            let frame = subscriptions::build_snapshot_push(subscription_id, *seq, &snap);
            *seq += 1;
            if out_tx
                .send(crate::context::chat_frame(frame))
                .await
                .is_err()
            {
                return false;
            }
            *state = subscriptions::ChatDeltaState::new(agent_id, delta_encoding, projection);
            state.seed_from_snapshot(&snap);
            reconcile.observe_container(&snap);
            true
        }
        None => {
            tracing::warn!(
                agent = %agent_id,
                "condensed chat settlement read failed; scheduling recovery snapshot"
            );
            *pending_recovery = Some(0);
            true
        }
    }
}

#[expect(clippy::too_many_arguments)]
async fn attempt_chat_recovery(
    api: &dyn WorkspaceApi,
    agent_id: &AgentId,
    subscription_id: &str,
    timeline: subscriptions::ChatTimelineMode,
    delta_encoding: subscriptions::DeltaEncoding,
    projection: Option<intent_core::ConversationProjection>,
    seq: &mut u64,
    out_tx: &mpsc::Sender<crate::OutboundFrame>,
    state: &mut subscriptions::ChatDeltaState,
    pending_recovery: &mut Option<u64>,
    reconcile: &mut CondensedReconcileTracker,
    limit: usize,
    progressive_history: bool,
) -> bool {
    crate::context::begin_chat_history_generation();
    let Some(mut snapshot) = (if timeline == subscriptions::ChatTimelineMode::Condensed {
        subscriptions::condensed_chat_recovery_snapshot(api, agent_id, limit).await
    } else {
        subscriptions::chat_recovery_snapshot(api, agent_id, projection, limit).await
    }) else {
        tracing::warn!(
            agent = %agent_id,
            "chat recovery read failed; keeping recovery pending"
        );
        return true;
    };
    if progressive_history && timeline != subscriptions::ChatTimelineMode::Condensed {
        subscriptions::stamp_history_complete(&mut snapshot, limit);
    }
    subscriptions::stamp_delta_encoding(&mut snapshot, delta_encoding);
    // Recovery invalidates the whole cached transcript, including older pages.
    // Lag may itself have swallowed a truncation event, so this also applies
    // when recovery was triggered by lost delivery rather than a known edit.
    snapshot["resumed"] = Value::Bool(false);
    let frame = subscriptions::build_snapshot_push(subscription_id, *seq, &snapshot);
    *seq += 1;
    if out_tx
        .send(crate::context::chat_frame(frame))
        .await
        .is_err()
    {
        return false;
    }
    *state = subscriptions::ChatDeltaState::new(agent_id, delta_encoding, projection);
    state.seed_from_snapshot(&snapshot);
    if timeline == subscriptions::ChatTimelineMode::Condensed {
        reconcile.observe_container(&snapshot);
    }
    *pending_recovery = None;
    true
}

/// The resolved scope of a TB-5 channel subscribe: `workspace_id` is `None` only
/// for the global `workspace` channel; `note_id` is `Some` only for the
/// per-note `comment` channel.
struct ChannelParams {
    workspace_id: Option<String>,
    note_id: Option<String>,
    replace_group: Option<String>,
    /// `workspace.subscribe { includeRetired }`; always `false` elsewhere.
    include_retired: bool,
    /// `comment.subscribe` snapshot page size (bounded reads); `None`
    /// elsewhere and for an unpaged snapshot.
    snapshot_limit: Option<usize>,
}

/// Parse a TB-5 channel's subscribe params into the common [`ChannelParams`]
/// scope, validating the required fields per channel (§6.2).
fn parse_channel_params(
    channel: Channel,
    params: &serde_json::Map<String, Value>,
) -> Result<ChannelParams, String> {
    match channel {
        Channel::Workspace => {
            let p = subscriptions::parse_workspace_subscribe_params(params)?;
            Ok(ChannelParams {
                workspace_id: None,
                note_id: None,
                replace_group: p.replace_group,
                include_retired: p.include_retired,
                snapshot_limit: None,
            })
        }
        Channel::Comment => {
            let p = subscriptions::parse_comment_subscribe_params(params)?;
            Ok(ChannelParams {
                workspace_id: Some(p.workspace_id),
                note_id: Some(p.note_id),
                replace_group: p.replace_group,
                include_retired: false,
                snapshot_limit: Some(p.snapshot_limit),
            })
        }
        // `note`/`task`/`agent` are all workspace-scoped collections.
        _ => {
            let p = subscriptions::parse_subscribe_params(params)?;
            Ok(ChannelParams {
                workspace_id: Some(p.workspace_id),
                note_id: None,
                replace_group: p.replace_group,
                include_retired: false,
                snapshot_limit: None,
            })
        }
    }
}

/// Per-subscription forwarder for the `note.presence` channel (multiplayer
/// w5). The seq-0 snapshot is the join's `{ viewers }` result; every later
/// `note:presence` event for the note is mapped payload-only through
/// [`subscriptions::note_presence_delta`]. Holds the viewer `lease` for its
/// whole lifetime so every exit path — unsubscribe / `replaceGroup` /
/// connection close (abort) and the subscriber's own unshare (membership
/// ends the loop) — releases it and publishes the `left`.
#[expect(clippy::too_many_arguments)]
async fn forward_note_presence_subscription(
    note_id: NoteId,
    snapshot: Value,
    mut subscription: Subscription,
    mut membership: Option<ChannelMembership>,
    subscription_id: String,
    out_tx: OutboundSender,
    timer: subscriptions::SnapshotTimer,
    lease: presence::NoteLease,
) {
    let _lease = lease;
    let frame = subscriptions::build_snapshot_push(&subscription_id, 0, &snapshot);
    if out_tx.send_bulk(frame).await.is_err() {
        return;
    }
    timer.snapshot_emitted();
    let mut seq: u64 = 1;
    while let Some(batch) = recv_visible(&mut subscription, &mut membership).await {
        for event in batch {
            let Some(delta) = subscriptions::note_presence_delta(&note_id, &event) else {
                continue;
            };
            let frame = subscriptions::build_delta_push(&subscription_id, seq, &delta);
            if out_tx.send_bulk(frame).await.is_err() {
                return;
            }
            seq += 1;
        }
    }
}

/// Per-subscription forwarder for the TB-5 channels. Mirrors
/// [`forward_note_subscription`] but dispatches snapshot + delta through the
/// channel-generic [`subscriptions::channel_snapshot`] /
/// [`subscriptions::channel_delta`] — except the task channel, which routes
/// through the stateful [`subscriptions::task_snapshot`] /
/// [`subscriptions::task_delta`] pair so spec-body edits refresh flipped
/// `specLinked` flags (monorepo#2407). Owns `seq` for strict monotonicity;
/// aborted by [`ConnSub`] on unsubscribe / disconnect.
#[expect(clippy::too_many_arguments)]
async fn forward_channel_subscription(
    api: Arc<dyn WorkspaceApi>,
    channel: Channel,
    workspace_id: WorkspaceId,
    note_id: Option<NoteId>,
    mut subscription: Subscription,
    mut membership: Option<ChannelMembership>,
    subscription_id: String,
    out_tx: OutboundSender,
    timer: subscriptions::SnapshotTimer,
    include_retired: bool,
    snapshot_limit: Option<usize>,
) {
    // The task channel's delta mapper is stateful: it tracks the spec's
    // task-link set so a spec-body edit can re-emit the rows whose
    // `specLinked` flag flipped (monorepo#2407). Seeded from the snapshot's
    // own `list_notes` read — no extra query.
    let mut spec_links = HashSet::new();
    // The workspace / agent channels serve a paged seq-0 snapshot (§6.9
    // "Paged snapshots"): the first list page plus `nextToken`.
    // The workspace subscribe fast-path bypasses router::dispatch, but its
    // seq-0 aggregate read has the same bounded-statement contract as
    // workspace.list. Give that read the canonical profiling span so the
    // runtime guardrail and real-daemon integration tests can attribute
    // sqlx statements to `workspace.subscribe`.
    let workspace_span = || {
        let span = tracing::info_span!(
            target: RPC_DISPATCH_SPAN_TARGET,
            RPC_DISPATCH_SPAN_NAME,
            method = "workspace.subscribe",
            response_bytes = tracing::field::Empty,
            encode_elapsed_ms = tracing::field::Empty,
            oversized_replacement = tracing::field::Empty,
            encode_failed = tracing::field::Empty,
            transport = tracing::field::Empty,
            conn_id = tracing::field::Empty,
            client_id = tracing::field::Empty,
        );
        crate::router::record_rpc_origin(&span);
        span
    };
    let paged = if matches!(channel, Channel::Workspace | Channel::Agent) {
        let read = subscriptions::paged_collection_snapshot(
            api.as_ref(),
            channel,
            &workspace_id,
            include_retired,
        );
        if channel == Channel::Workspace {
            read.instrument(workspace_span()).await
        } else {
            read.await
        }
    } else if let (Channel::Comment, Some(limit), Some(note)) =
        (channel, snapshot_limit, note_id.as_ref())
    {
        // Bounded reads: the comment snapshot is the first thread page.
        Some(subscriptions::comment_snapshot_page(api.as_ref(), &workspace_id, note, limit).await)
    } else {
        None
    };
    let mut snapshot_next_token = None;
    let snapshot = if let Some((page, next_token)) = paged {
        snapshot_next_token = Some(next_token);
        page
    } else if channel == Channel::Task {
        // Bounded reads: the task snapshot is the first `task.list` page.
        let (snapshot, links, next_token) =
            subscriptions::task_snapshot(api.as_ref(), &workspace_id).await;
        spec_links = links;
        snapshot_next_token = Some(next_token);
        snapshot
    } else if channel == Channel::Workspace {
        subscriptions::workspace_snapshot(api.as_ref(), include_retired)
            .instrument(workspace_span())
            .await
    } else {
        subscriptions::channel_snapshot(api.as_ref(), channel, &workspace_id, note_id.as_ref())
            .await
    };
    // The global workspace channel discloses ids through `workspace:deleted`
    // tombstones, so a non-administrator subscriber only receives them for
    // workspaces it has been shown (multiplayer w3). The seq-0 frame is one
    // page, but the client loads the rest through `workspace.list`, so the
    // set is seeded from the caller's whole membership-scoped list.
    let mut visible_workspaces =
        if channel == Channel::Workspace && crate::context::is_non_administrator_caller() {
            let next_token = snapshot_next_token.as_ref().and_then(Option::as_deref);
            Some(
                subscriptions::visible_workspace_seed(
                    api.as_ref(),
                    &snapshot,
                    next_token,
                    include_retired,
                )
                .instrument(workspace_span())
                .await,
            )
        } else {
            None
        };
    let frame = match &snapshot_next_token {
        Some(next_token) => subscriptions::build_paged_snapshot_push(
            &subscription_id,
            0,
            &snapshot,
            next_token.as_deref(),
        ),
        None => subscriptions::build_snapshot_push(&subscription_id, 0, &snapshot),
    };
    if out_tx.send_bulk(frame).await.is_err() {
        return;
    }
    timer.snapshot_emitted();
    let mut seq: u64 = 1;
    while let Some(batch) = recv_visible(&mut subscription, &mut membership).await {
        for event in batch {
            if channel == Channel::Workspace
                && event.event_type == intent_core::events::HOST_MEMBERS_CHANGED
            {
                let Ok(rows) = api
                    .list_workspaces_lite(intent_core::WorkspaceListFilter::new(
                        true,
                        include_retired,
                    ))
                    .await
                else {
                    continue;
                };
                let snapshot = serde_json::to_value(rows).unwrap_or_else(|_| json!([]));
                let next = subscriptions::visible_workspace_ids(&snapshot);
                let removed: Vec<String> = visible_workspaces
                    .as_ref()
                    .map(|old| old.difference(&next).cloned().collect())
                    .unwrap_or_default();
                let (added, updated): (Vec<_>, Vec<_>) = snapshot
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .partition(|row| {
                        visible_workspaces.as_ref().is_some_and(|old| {
                            row.get("id")
                                .and_then(Value::as_str)
                                .is_some_and(|id| !old.contains(id))
                        })
                    });
                if let Some(visible) = visible_workspaces.as_mut() {
                    *visible = next;
                }
                let delta = json!({"added":added,"updated":updated,"removedIds":removed});
                if out_tx
                    .send_bulk(subscriptions::build_delta_push(
                        &subscription_id,
                        seq,
                        &delta,
                    ))
                    .await
                    .is_err()
                {
                    return;
                }
                seq += 1;
                continue;
            }
            let delta = if channel == Channel::Task {
                subscriptions::task_delta(api.as_ref(), &workspace_id, &event, &mut spec_links)
                    .await
            } else if channel == Channel::Workspace {
                subscriptions::workspace_delta(
                    api.as_ref(),
                    &event,
                    visible_workspaces.as_mut(),
                    include_retired,
                )
                .await
            } else {
                subscriptions::channel_delta(
                    api.as_ref(),
                    channel,
                    &workspace_id,
                    note_id.as_ref(),
                    &event,
                )
                .await
            };
            if let Some(delta) = delta {
                let frame = subscriptions::build_delta_push(&subscription_id, seq, &delta);
                if out_tx.send_bulk(frame).await.is_err() {
                    return;
                }
                seq += 1;
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod read_delivery_tests;

#[cfg(test)]
mod monitor_event_tests;

#[cfg(test)]
mod app_chokepoint_tests;

#[cfg(test)]
mod replica_gate_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// A holder loss that interrupts the relay of a real `stop` (the client's
    /// bulk lane is full) still ends the capture for the client: the pump
    /// sends the synthetic stop instead of assuming the real one arrived.
    #[tokio::test]
    async fn holder_loss_during_a_blocked_traffic_stop_still_sends_a_stop() {
        let (priority, _priority_rx) = mpsc::channel(4);
        let (bulk, mut bulk_rx) = mpsc::channel(1);
        bulk.send("filler".to_owned().into()).await.unwrap();
        let out_tx = OutboundSender {
            priority,
            bulk,
            shutdown: None,
            recovery: recovery::Output::default(),
        };
        let (frames_tx, frames) = mpsc::channel(4);
        let (closed_tx, closed) = tokio::sync::watch::channel(None);
        let subs = Arc::new(std::sync::Mutex::new(vec![LocalEventSubEntry {
            subscription_id: "sub-traffic".to_owned(),
            event_types: vec![intent_core::events::REMOTE_LINK_TRAFFIC_RECORDS.to_owned()],
            workspace_id: None,
        }]));
        let pump = spawn_forwarded_stream_pump(
            crate::forward::ForwardStreamHandle {
                ack: String::new(),
                kind: crate::forward::ForwardStreamKind::RemoteLinkTraffic,
                resource_id: String::new(),
                workspace_id: String::new(),
                frames,
                closed,
                drop_guard: crate::forward::ForwardChannelDropGuard::new(|| {}),
            },
            subs,
            &Arc::new(std::sync::Mutex::new(StreamForwardLedger::default())),
            out_tx,
            Arc::new(tokio::sync::watch::channel(false).0),
            Arc::new(tokio::sync::watch::channel(None).0),
        );

        // The holder relays a real stop; the full bulk lane blocks its send.
        let real_stop = synthetic_stream_exit_event(
            crate::forward::ForwardStreamKind::RemoteLinkTraffic,
            "",
            "",
            None,
        );
        frames_tx
            .send(serde_json::to_string(&real_stop).unwrap())
            .await
            .unwrap();
        while frames_tx.capacity() < frames_tx.max_capacity() {
            tokio::task::yield_now().await;
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        closed_tx.send_replace(Some(crate::forward::ForwardChannelClose::HolderChanged));
        // Let the pump see the loss while its send is still blocked, before
        // the lane drains.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }

        let mut stops = 0;
        let drained = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
            async {
                while let Some(frame) = bulk_rx.recv().await {
                    let Ok(v) = serde_json::from_str::<Value>(&frame) else {
                        continue;
                    };
                    if v["params"]["event"]["data"]["capture"]["active"] == json!(false) {
                        stops += 1;
                    }
                }
            },
        )
        .await;
        assert!(drained.is_ok(), "the pump ends after the holder loss");
        pump.await.unwrap();
        assert_eq!(stops, 1, "the client gets exactly one stop");
    }

    #[test]
    fn holder_loss_ends_a_forwarded_traffic_capture_like_a_stop() {
        let relayed = json!({
            "active": true, "startedAt": "2026-01-01T00:00:00.000Z", "payloads": false,
            "maxRecords": 7, "maxPayloadBytes": 9, "retained": 3, "evicted": 1,
            "dropped": 2, "oversized": 4,
        });
        let event = synthetic_stream_exit_event(
            crate::forward::ForwardStreamKind::RemoteLinkTraffic,
            "",
            "",
            Some(&relayed),
        );
        assert_eq!(
            event.event_type,
            intent_core::events::REMOTE_LINK_TRAFFIC_RECORDS
        );
        assert_eq!(event.data["records"], json!([]));
        let capture = &event.data["capture"];
        assert_eq!(capture["active"], json!(false));
        assert_eq!(capture["payloads"], json!(true));
        assert!(capture.get("startedAt").is_none());
        assert_eq!(
            (
                capture["maxRecords"].clone(),
                capture["maxPayloadBytes"].clone()
            ),
            (json!(7), json!(9))
        );
        for counter in ["retained", "evicted", "dropped", "oversized"] {
            assert_eq!(capture[counter], json!(0), "{counter}");
        }
        // Without a relayed status it still has the stop's full shape.
        let bare = stopped_traffic_capture(None);
        assert_eq!(bare, intent_core::link_traffic::LinkTraffic::new().stop());
    }

    /// The holder binds a forwarded hello only when it is scoped to the
    /// re-verified caller and agrees with the envelope's `clientId` and
    /// desktop connection; otherwise the call runs un-hello'd.
    #[tokio::test]
    async fn forwarded_hello_binds_only_when_scoped_to_its_caller() {
        struct MemberApi;
        impl intent_core::WorkspaceApi for MemberApi {
            fn principal_host_role(
                &self,
                _: intent_core::PrincipalId,
            ) -> intent_core::BoxFuture<'_, intent_core::Result<intent_core::HostRole>>
            {
                Box::pin(async { Ok(intent_core::HostRole::Member) })
            }
        }
        let api: Arc<dyn intent_core::WorkspaceApi> = Arc::new(MemberApi);
        let bob = intent_core::PrincipalId::from("p-bob");
        let caller = intent_core::Caller::Wire {
            principal_id: bob.clone(),
            host_role: intent_core::HostRole::Member,
        };
        let identity = |id: &str| crate::reverse::ReverseClientIdentity {
            client_id: ClientId::from(id),
            name: Some("laptop".into()),
            capabilities: serde_json::json!({ "browserExec": true }),
            host: intent_core::ClientHostInfo::default(),
        };
        let desktop = |id: &str| intent_core::desktop::DesktopConnection {
            client_id: ClientId::from(id),
            principal_id: bob.clone(),
            connection_epoch: "epoch".into(),
        };
        let cases: [(&str, Option<&str>, Option<&str>, bool); 6] = [
            ("p-bob:desk", None, None, true),
            ("p-bob:desk", Some("p-bob:desk"), Some("p-bob:desk"), true),
            ("p-alice:desk", None, None, false),
            ("desk", None, None, false),
            ("p-bob:desk", Some("p-bob:other"), None, false),
            ("p-bob:desk", None, Some("p-bob:other"), false),
        ];
        for (hello_id, envelope_id, desktop_id, bound) in cases {
            let (tx, _rx) = mpsc::channel(1);
            let reverse = ReverseChannel::new(tx)
                .with_administrator(false)
                .with_member_authority(api.clone(), Some(&caller));
            let guard = crate::reverse::PrimaryReverseRegistry::new()
                .register(reverse.clone(), crate::reverse::ReverseTransport::Wss);
            let mut subs = ConnSubs::default();
            let envelope_id = envelope_id.map(ClientId::from);
            intent_core::desktop::with_connection(
                desktop_id.map(desktop),
                crate::context::with_request_context(true, Some(caller.clone()), async {
                    bind_forwarded_hello(
                        identity(hello_id),
                        envelope_id.as_ref(),
                        api.as_ref(),
                        &reverse,
                        &guard,
                        &mut subs,
                    )
                    .await;
                }),
            )
            .await;
            let case = format!("{hello_id} envelope={envelope_id:?} desktop={desktop_id:?}");
            assert_eq!(
                guard.bound_client_id(),
                bound.then(|| ClientId::from(hello_id)),
                "{case}"
            );
            assert_eq!(subs.hello.is_some(), bound, "{case}");
        }
    }

    #[tokio::test]
    async fn browser_sender_ingress_uses_bound_identity_and_excludes_automatic_front_doors() {
        use intent_core::browser_message::{
            accept_browser_message, accepted_browser_message, with_browser_message_ingress,
        };
        let phone = intent_core::ClientId::from("bound-phone");
        for method in [
            "agent.sendMessage",
            "agent.queueMessage",
            "agent.sendToTask",
            "agent.editAndRegenerate",
        ] {
            let frame = serde_json::json!({"method":method,"params":{"clientId":"spoofed", "messageMetadata":{"clientId":"spoofed","browserClientId":"spoofed"}}});
            let ingress = browser_message_ingress(&frame, Some(phone.clone()), true).unwrap();
            assert_eq!(ingress.client_id, Some(phone.clone()));
            assert!(ingress.is_remote_transport);
            assert!(browser_message_ingress(&frame, None, false)
                .unwrap()
                .client_id
                .is_none());
            let agent = intent_core::AgentId::new();
            with_browser_message_ingress(Some(ingress), async {
                for caller in [
                    intent_core::Caller::Daemon,
                    intent_core::Caller::Agent {
                        agent_id: agent.clone(),
                    },
                ] {
                    intent_core::with_caller(caller, async {
                        accept_browser_message(&agent, "automatic");
                    })
                    .await;
                    assert!(accepted_browser_message(&agent).is_none());
                }
                let a = agent.clone();
                assert!(tokio::spawn(async move { accepted_browser_message(&a) })
                    .await
                    .unwrap()
                    .is_none());
            })
            .await;
        }
        assert!(browser_message_ingress(
            &serde_json::json!({"method":"agent.compact","params":{"agentId":"a1"}}),
            Some(phone.clone()),
            true
        )
        .is_none());
        let compact_ingress = browser_message_ingress(
            &serde_json::json!({"method":"agent.compact","params":{"agentId":"a1","thenMessage":{"content":"continue"}}}),
            Some(phone.clone()),
            true,
        )
        .unwrap();
        assert_eq!(compact_ingress.client_id, Some(phone.clone()));
        assert!(compact_ingress.is_remote_transport);
        assert!(browser_message_ingress(
            &serde_json::json!({"method":"agent.compact","params":{"agentId":"a1","thenMessage":{"content":"wake","messageMetadata":{"type":"hook_fired"}}}}),
            Some(phone.clone()),
            true,
        )
        .is_none());
        for method in [
            "agent.appendMessage",
            "agent.retry",
            "agent.reportToParent",
            "agent.wakeOrCreate",
            "agent.sendQueuedMessageNow",
        ] {
            assert!(browser_message_ingress(
                &serde_json::json!({"method":method}),
                Some(phone.clone()),
                true,
            )
            .is_none());
        }
        assert!(browser_message_ingress(
            &serde_json::json!({"method":"workspace.create","params":{"title":"plain"}}),
            Some(phone.clone()),
            true,
        )
        .is_none());
        for key in ["initialAgent", "importSession"] {
            let ingress = browser_message_ingress(
                &serde_json::json!({"method":"workspace.create","params":{key:{"prompt":"hi"}}}),
                Some(phone.clone()),
                true,
            )
            .unwrap();
            assert_eq!(ingress.client_id, Some(phone.clone()));
            assert!(ingress.is_remote_transport);
        }
        for metadata in [
            serde_json::json!({"source":"system"}),
            serde_json::json!({"type":"pr_monitor_wake"}),
            serde_json::json!({"fromAgentId":"subagent"}),
            serde_json::json!({"source":"system", "fromPrincipalId":"spoofed"}),
        ] {
            assert!(browser_message_ingress(&serde_json::json!({"method":"agent.sendMessage","params":{"messageMetadata":metadata}}), Some(phone.clone()), true).is_none());
        }
    }

    #[tokio::test]
    async fn shutdown_fences_real_dispatch_and_waits_for_admitted_persistence() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        struct HeldWriter {
            store: intent_store::Store,
            pause: Arc<intentd_test_support::PausePoint>,
            calls: AtomicUsize,
        }
        impl WorkspaceApi for HeldWriter {
            fn list_workspaces(
                &self,
                _: intent_core::WorkspaceListFilter,
            ) -> intent_core::BoxFuture<'_, intent_core::Result<Vec<intent_core::Workspace>>>
            {
                Box::pin(async {
                    self.calls.fetch_add(1, Ordering::SeqCst);
                    self.pause.pause().await;
                    self.store.set_setting("test.admitted", "durable").await?;
                    Ok(Vec::new())
                })
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("store.db"))
            .await
            .unwrap();
        let writer = Arc::new(HeldWriter {
            store: store.clone(),
            pause: intentd_test_support::PausePoint::new("workspace.list persistence"),
            calls: AtomicUsize::new(0),
        });
        let api: Arc<dyn WorkspaceApi> = writer.clone();
        let bus = EventBus::new(store.clone());
        let (tx, _idle_peer) = outbound_channel();
        let reverse = ReverseChannel::new(tx.priority_sender());
        let primary = crate::reverse::PrimaryReverseRegistry::new();
        let guard = primary.register(reverse.clone(), crate::reverse::ReverseTransport::Wss);
        let limiter = RpcLimiter::unlimited();
        let mut subs = ConnSubs::default();
        let mut client = None;
        let frame = r#"{"jsonrpc":"2.0","id":1,"method":"workspace.list"}"#;
        assert!(
            process_frame(
                frame,
                &api,
                &bus,
                &tx,
                &mut subs,
                &reverse,
                &guard,
                None,
                None,
                &mut client,
                true,
                &limiter
            )
            .await
        );
        writer.pause.wait_reached().await;
        limiter.begin_shutdown();
        assert!(
            !process_frame(
                frame,
                &api,
                &bus,
                &tx,
                &mut subs,
                &reverse,
                &guard,
                None,
                None,
                &mut client,
                true,
                &limiter
            )
            .await
        );
        let drained = limiter.drain();
        tokio::pin!(drained);
        tokio::select! {
            biased;
            () = &mut drained => panic!("admitted writer escaped request drain"),
            () = std::future::ready(()) => {}
        }
        writer.pause.release();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            drained,
        )
        .await
        .unwrap();
        assert_eq!(writer.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            store.get_setting("test.admitted").await.unwrap().as_deref(),
            Some("durable")
        );
        // Idle peer remains alive throughout drain; no socket-close handshake.
        bus.shutdown().await.unwrap();
        store.close().await;
    }

    /// A client naming a machine's hidden home record (nodeProtocol 19) is
    /// answered as for a workspace that does not exist, before any handler
    /// runs; other workspace ids are not affected.
    #[tokio::test]
    async fn a_request_naming_a_home_record_is_answered_not_found() {
        struct NoApi;
        impl WorkspaceApi for NoApi {}
        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("store.db"))
            .await
            .unwrap();
        let api: Arc<dyn WorkspaceApi> = Arc::new(NoApi);
        let bus = EventBus::new(store.clone());
        let (tx, mut rx) = outbound_channel();
        let reverse = ReverseChannel::new(tx.priority_sender());
        let primary = crate::reverse::PrimaryReverseRegistry::new();
        let guard = primary.register(reverse.clone(), crate::reverse::ReverseTransport::Wss);
        let limiter = RpcLimiter::unlimited();
        let mut subs = ConnSubs::default();
        let mut client = None;
        let hidden = intent_core::WorkspaceId::new_home_record();
        let frame = json!({
            "jsonrpc": "2.0",
            "id": "r1",
            "method": "file.read",
            "params": { "workspaceId": hidden.as_str(), "path": "a.txt" },
        })
        .to_string();
        assert!(
            process_frame(
                &frame,
                &api,
                &bus,
                &tx,
                &mut subs,
                &reverse,
                &guard,
                None,
                None,
                &mut client,
                true,
                &limiter
            )
            .await
        );
        let reply: Value =
            serde_json::from_str(&rx.priority.try_recv().expect("answered")).unwrap();
        assert_eq!(reply["id"], "r1");
        assert_eq!(reply["error"]["code"], -32602);
        assert_eq!(reply["error"]["data"]["code"], "not-found");
        assert!(names_home_record(
            &json!({ "params": { "workspaceId": hidden.as_str() } })
        ));
        assert!(!names_home_record(
            &json!({ "params": { "workspaceId": "ws-1" } })
        ));
        assert!(!names_home_record(&json!({ "params": {} })));
        assert!(names_home_record(
            &json!({ "params": { "targetWorkspaceId": hidden.as_str() } })
        ));
        bus.shutdown().await.unwrap();
        store.close().await;
    }

    /// A cloud tenant refuses every method on `CLOUD_TENANT_REFUSED_METHODS`
    /// with `-32003` `data.code: "cloud-managed"` before any handler runs,
    /// to the administrator too; a self-hosted tenant does not (one method
    /// per refusal class).
    #[tokio::test]
    async fn a_cloud_tenant_refuses_its_refused_methods_before_any_handler() {
        struct Tenant(intent_core::TenantKind);
        impl WorkspaceApi for Tenant {
            fn tenant_kind(&self) -> intent_core::TenantKind {
                self.0
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("store.db"))
            .await
            .unwrap();
        let bus = EventBus::new(store.clone());
        for kind in [
            intent_core::TenantKind::Cloud,
            intent_core::TenantKind::SelfHosted,
        ] {
            let api: Arc<dyn WorkspaceApi> = Arc::new(Tenant(kind));
            let (tx, mut rx) = outbound_channel();
            let reverse = ReverseChannel::new(tx.priority_sender());
            let primary = crate::reverse::PrimaryReverseRegistry::new();
            let guard = primary.register(reverse.clone(), crate::reverse::ReverseTransport::Wss);
            let limiter = RpcLimiter::unlimited();
            let mut subs = ConnSubs::default();
            let mut client = None;
            // Cloud: every refused method, so dispatch stays aligned with
            // the catalog. Self-hosted control: one per refusal class.
            let methods: Vec<&str> = if kind.is_cloud() {
                catalog::CLOUD_TENANT_REFUSED_METHODS
                    .iter()
                    .map(|(method, _)| *method)
                    .collect()
            } else {
                vec![
                    "host.invite.create",
                    "pairing.getInfo",
                    "server.rotateToken",
                    "host.listDirectory",
                    "plugin.install",
                    "workspace.invite.create",
                ]
            };
            for (i, method) in methods.into_iter().enumerate() {
                let frame = json!({ "jsonrpc": "2.0", "id": i, "method": method, "params": {} })
                    .to_string();
                let open = crate::context::with_request_context(
                    true,
                    Some(intent_core::Caller::Daemon),
                    process_frame(
                        &frame,
                        &api,
                        &bus,
                        &tx,
                        &mut subs,
                        &reverse,
                        &guard,
                        None,
                        None,
                        &mut client,
                        false,
                        &limiter,
                    ),
                )
                .await;
                assert!(open, "{method}: the connection stays open");
                let reply = loop {
                    let raw = tokio::time::timeout(
                        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
                        async {
                            loop {
                                if let Ok(raw) = rx.priority.try_recv() {
                                    return raw;
                                }
                                if let Ok(raw) = rx.bulk.try_recv() {
                                    return raw;
                                }
                                tokio::task::yield_now().await;
                            }
                        },
                    )
                    .await
                    .expect("answered");
                    let value: Value = serde_json::from_str(&raw).unwrap();
                    if value["id"] == json!(i) {
                        break value;
                    }
                };
                let code = &reply["error"]["data"]["code"];
                if kind.is_cloud() {
                    assert_eq!(reply["error"]["code"], -32003, "{method}: {reply}");
                    assert_eq!(code, "cloud-managed", "{method}: {reply}");
                } else {
                    assert_ne!(code, "cloud-managed", "{method}: {reply}");
                }
            }
        }
        bus.shutdown().await.unwrap();
        store.close().await;
    }

    /// A request rejected at the outstanding-RPC cap answers `-32011 "Server
    /// overloaded"` echoing its id, and the connection stays open.
    #[tokio::test]
    async fn overload_rejection_echoes_the_request_id() {
        let (tx, mut rx) = outbound_channel();
        let open = reject_overloaded(
            "agent.list",
            Some(json!("req-7")),
            &tx,
            Overloaded {
                newly_saturated: true,
            },
        )
        .await;
        assert!(open, "the connection must stay open");
        // The overload error is a response frame → priority lane.
        let frame = rx.priority.try_recv().expect("frame queued");
        let v: Value = serde_json::from_str(&frame).unwrap();
        assert_eq!(v["jsonrpc"], "2.0");
        assert_eq!(v["id"], json!("req-7"));
        assert_eq!(v["error"]["code"], json!(OVERLOAD_ERROR_CODE));
        assert_eq!(v["error"]["message"], OVERLOAD_ERROR_MESSAGE);
    }

    /// A notification (no `id`) is dropped silently at the cap — JSON-RPC
    /// notifications never get a response (PROTOCOL §9).
    #[tokio::test]
    async fn overload_rejection_drops_notifications_without_a_frame() {
        let (tx, mut rx) = outbound_channel();
        let open = reject_overloaded(
            "agent.list",
            None,
            &tx,
            Overloaded {
                newly_saturated: false,
            },
        )
        .await;
        assert!(open, "the connection must stay open");
        assert!(
            rx.priority.try_recv().is_err() && rx.bulk.try_recv().is_err(),
            "notifications get no response"
        );
    }

    /// Regression: a completed RPC releases its limiter slot without waiting
    /// on the stalled writer. The response delivers into the slot reserved
    /// before the spawn, so [`finish_slow_path_rpc`] never blocks after the
    /// handler — permits come free even though the lane is otherwise full and
    /// nothing drains it, and a subsequent RPC still acquires a slot instead
    /// of being rejected with `-32011`. Charging the enqueue against the
    /// permit again (awaiting a lane send inside the helper) makes this test
    /// fail.
    #[tokio::test]
    async fn permits_are_released_before_the_outbound_send() {
        let limiter = RpcLimiter::new(2);
        let (tx, mut rx) = outbound_channel();
        // Stall the writer: fill the priority lane except the two slots the
        // read loop reserves for the responses below.
        for _ in 0..PRIORITY_CAPACITY - 2 {
            tx.send_priority("stall".to_string()).await.unwrap();
        }
        // Two RPCs reserve their response slots, claim both limiter slots,
        // and complete their handlers; nothing ever drains the lane.
        let mut tasks = Vec::new();
        for i in 0..2 {
            let slot = tx.reserve_priority().await.expect("reserved slot");
            let permit = limiter.try_acquire().expect("slot");
            tasks.push(tokio::spawn(async move {
                finish_slow_path_rpc(permit, async move { Some(format!("resp-{i}")) }, slot).await;
            }));
        }
        // Both permits come free while the writer is still stalled.
        let deadline = std::time::Instant::now()
            + intentd_test_support::test_timeout(std::time::Duration::from_secs(5));
        while limiter.available_permits() != Some(2) {
            assert!(
                std::time::Instant::now() < deadline,
                "permits must be released while the writer is stalled"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        // A subsequent RPC acquires a freed slot instead of `-32011`.
        let regained = limiter.try_acquire().expect("freed slot").expect("permit");
        drop(regained);
        // Once the writer drains, the responses deliver intact.
        for _ in 0..PRIORITY_CAPACITY - 2 {
            assert_eq!(rx.recv().await.as_deref(), Some("stall"));
        }
        let mut got = vec![
            rx.recv().await.expect("first response"),
            rx.recv().await.expect("second response"),
        ];
        got.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        assert_eq!(got, ["resp-0", "resp-1"]);
        for task in tasks {
            task.await.unwrap();
        }
    }

    /// A full priority lane parks the read loop's reservation WITHOUT a
    /// limiter permit being held: the slow connection stops reading frames
    /// (throttling only itself) while every `maxOutstandingRpcs` slot stays
    /// available to other connections, and no completed response is ever
    /// buffered outside the bounded lane. Draining one frame unparks the
    /// reservation.
    #[tokio::test]
    async fn full_lane_parks_the_reservation_without_pinning_a_permit() {
        let limiter = RpcLimiter::new(1);
        let (tx, mut rx) = outbound_channel();
        for _ in 0..PRIORITY_CAPACITY {
            tx.send_priority("stall".to_string()).await.unwrap();
        }
        // The slow connection's read loop parks on the reservation, holding
        // no permit while it waits.
        let parked = tokio::spawn(async move {
            let slot = tx.reserve_priority().await.expect("slot after drain");
            slot.send("late-resp".into());
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            !parked.is_finished(),
            "reservation must park on a full lane"
        );
        assert_eq!(
            limiter.available_permits(),
            Some(1),
            "a parked reservation must not pin a limiter slot"
        );
        // Other connections keep acquiring permits the whole time.
        drop(limiter.try_acquire().expect("slot").expect("permit"));
        // Draining one frame hands the freed capacity to the reservation.
        assert_eq!(rx.recv().await.as_deref(), Some("stall"));
        parked.await.unwrap();
        for _ in 0..PRIORITY_CAPACITY - 1 {
            assert_eq!(rx.recv().await.as_deref(), Some("stall"));
        }
        assert_eq!(rx.recv().await.as_deref(), Some("late-resp"));
    }

    /// Only frames that survive envelope validation are gated by the limiter;
    /// unparseable and invalid frames stay on the inline path so the router
    /// keeps owning `-32700` / `-32600` even at the cap.
    #[test]
    fn only_valid_envelopes_are_limiter_gated() {
        let parse = |raw: &str| serde_json::from_str::<Value>(raw).ok();
        assert!(is_dispatchable(
            parse(r#"{"jsonrpc":"2.0","id":1,"method":"agent.list"}"#).as_ref()
        ));
        assert!(
            is_dispatchable(parse(r#"{"jsonrpc":"2.0","method":"agent.list"}"#).as_ref()),
            "a valid notification still dispatches"
        );
        for invalid in [
            "not json",
            "[1,2,3]",
            r#"{"jsonrpc":"1.0","method":"agent.list"}"#,
            r#"{"id":1,"method":"agent.list"}"#,
            r#"{"jsonrpc":"2.0","id":1}"#,
            r#"{"jsonrpc":"2.0","id":1,"method":""}"#,
            r#"{"jsonrpc":"2.0","id":{"a":1},"method":"agent.list"}"#,
        ] {
            assert!(
                !is_dispatchable(parse(invalid).as_ref()),
                "must not be limiter-gated: {invalid}"
            );
        }
    }

    /// Pins the pre-check ↔ router equivalence: for every frame,
    /// `is_dispatchable` returns true iff `handle_message` does NOT answer
    /// with the parse/envelope errors (`-32700`/`-32600`) it owns.
    #[tokio::test]
    async fn is_dispatchable_matches_handle_message_envelope_errors() {
        struct NoopApi;
        impl WorkspaceApi for NoopApi {}

        for (raw, dispatchable) in [
            // Valid request (unknown method still dispatches: -32601, not -32600).
            (r#"{"jsonrpc":"2.0","id":1,"method":"agent.list"}"#, true),
            (r#"{"jsonrpc":"2.0","id":1,"method":"nope.method"}"#, true),
            // Valid notification (dispatched; no response frame at all).
            (r#"{"jsonrpc":"2.0","method":"agent.list"}"#, true),
            // id: null present is a valid request id.
            (r#"{"jsonrpc":"2.0","id":null,"method":"agent.list"}"#, true),
            ("not json", false),
            ("[1,2,3]", false),
            (r#""just a string""#, false),
            (r#"{"jsonrpc":"1.0","id":1,"method":"agent.list"}"#, false),
            // Invalid notification-shaped frame: still answered with -32600.
            (r#"{"jsonrpc":"1.0","method":"agent.list"}"#, false),
            (r#"{"id":1,"method":"agent.list"}"#, false),
            (r#"{"jsonrpc":"2.0","id":1}"#, false),
            (r#"{"jsonrpc":"2.0","id":1,"method":""}"#, false),
            (r#"{"jsonrpc":"2.0","id":1,"method":7}"#, false),
            (
                r#"{"jsonrpc":"2.0","id":{"a":1},"method":"agent.list"}"#,
                false,
            ),
            (
                r#"{"jsonrpc":"2.0","id":true,"method":"agent.list"}"#,
                false,
            ),
        ] {
            let parsed = serde_json::from_str::<Value>(raw).ok();
            assert_eq!(
                is_dispatchable(parsed.as_ref()),
                dispatchable,
                "is_dispatchable: {raw}"
            );
            let envelope_error = match handle_message(&NoopApi, raw).await {
                None => false,
                Some(frame) => {
                    let v: Value = serde_json::from_str(&frame).expect("valid json response");
                    matches!(v["error"]["code"].as_i64(), Some(-32700 | -32600))
                }
            };
            assert_eq!(
                dispatchable, !envelope_error,
                "handle_message envelope-error mismatch: {raw}"
            );
        }
    }

    /// A closed outbound channel is reported so the read loop can end.
    #[tokio::test]
    async fn overload_rejection_reports_a_closed_channel() {
        let (tx, rx) = outbound_channel();
        drop(rx);
        assert!(
            !reject_overloaded(
                "agent.list",
                Some(json!(1)),
                &tx,
                Overloaded {
                    newly_saturated: true,
                },
            )
            .await
        );
        assert!(
            !reject_overloaded(
                "agent.list",
                None,
                &tx,
                Overloaded {
                    newly_saturated: false,
                },
            )
            .await
        );
    }

    /// The writer-facing drain contract: `OutboundReceiver::recv` empties the
    /// priority lane before yielding any bulk frame, even when the bulk frames
    /// were queued first.
    #[tokio::test]
    async fn outbound_recv_drains_priority_before_bulk() {
        let (tx, mut rx) = outbound_channel();
        tx.send_bulk("bulk-1".to_string()).await.unwrap();
        tx.send_bulk("bulk-2".to_string()).await.unwrap();
        tx.send_priority("prio-1".to_string()).await.unwrap();
        tx.send_priority("prio-2".to_string()).await.unwrap();
        let mut order = Vec::new();
        for _ in 0..4 {
            order.push(rx.recv().await.expect("frame"));
        }
        assert_eq!(order, ["prio-1", "prio-2", "bulk-1", "bulk-2"]);
    }

    /// FIFO order holds within each lane, and interleaved sends drain
    /// priority-first at every step.
    #[tokio::test]
    async fn outbound_recv_keeps_fifo_within_each_lane() {
        let (tx, mut rx) = outbound_channel();
        tx.send_priority("p1".to_string()).await.unwrap();
        tx.send_bulk("b1".to_string()).await.unwrap();
        tx.send_priority("p2".to_string()).await.unwrap();
        assert_eq!(rx.recv().await.as_deref(), Some("p1"));
        assert_eq!(rx.recv().await.as_deref(), Some("p2"));
        assert_eq!(rx.recv().await.as_deref(), Some("b1"));
        // A priority frame queued while only bulk remains still wins the next
        // recv.
        tx.send_bulk("b2".to_string()).await.unwrap();
        tx.send_priority("p3".to_string()).await.unwrap();
        assert_eq!(rx.recv().await.as_deref(), Some("p3"));
        assert_eq!(rx.recv().await.as_deref(), Some("b2"));
    }

    /// `recv` returns `None` only after every sender is dropped AND both lanes
    /// are fully drained; frames buffered at close time are not lost.
    #[tokio::test]
    async fn outbound_recv_drains_buffered_frames_after_close() {
        let (tx, mut rx) = outbound_channel();
        tx.send_bulk("b1".to_string()).await.unwrap();
        tx.send_priority("p1".to_string()).await.unwrap();
        drop(tx);
        assert_eq!(rx.recv().await.as_deref(), Some("p1"));
        assert_eq!(rx.recv().await.as_deref(), Some("b1"));
        assert!(rx.recv().await.is_none());
        assert!(rx.recv().await.is_none(), "recv stays terminal after None");
    }

    /// `recv` wakes for a frame that arrives while it is parked (both lanes
    /// empty) — the writer must not deadlock waiting on an idle connection.
    #[tokio::test]
    async fn outbound_recv_wakes_on_late_frames() {
        let (tx, mut rx) = outbound_channel();
        let waiter = tokio::spawn(async move {
            let first = rx.recv().await;
            let second = rx.recv().await;
            (first, second)
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        tx.send_bulk("b1".to_string()).await.unwrap();
        tx.send_priority("p1".to_string()).await.unwrap();
        let (first, second) = waiter.await.unwrap();
        // Both frames are delivered; the parked recv takes whichever lane
        // wakes it first, then the follow-up recv drains the other.
        let mut got = vec![first.unwrap(), second.unwrap()];
        got.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        assert_eq!(got, ["b1", "p1"]);
    }

    /// A dropped receiver is visible to senders on both lanes (the read loop's
    /// "connection closed" signal).
    #[tokio::test]
    async fn outbound_sender_reports_closed_when_receiver_drops() {
        let (tx, rx) = outbound_channel();
        assert!(!tx.is_closed());
        drop(rx);
        assert!(tx.is_closed());
        assert!(tx.send_priority("p".to_string()).await.is_err());
        assert!(tx.send_bulk("b".to_string()).await.is_err());
        assert!(
            tx.priority_sender().send("p".into()).await.is_err(),
            "the raw priority sender observes the close too"
        );
    }

    #[tokio::test]
    async fn chat_subscribe_seq0_uses_priority_lane_and_deltas_stay_on_bulk() {
        struct OneMessageApi;
        impl WorkspaceApi for OneMessageApi {
            fn agent_get_conversation(
                &self,
                agent_id: AgentId,
                _limit: Option<i64>,
                _workspace_id: Option<WorkspaceId>,
                _page_token: Option<String>,
                _around_message_id: Option<String>,
                _around_index: Option<i64>,
                _projection: Option<intent_core::ConversationProjection>,
                _include_in_progress: bool,
            ) -> intent_core::BoxFuture<'_, intent_core::Result<Value>> {
                Box::pin(async move {
                    Ok(json!({
                        "agentId": agent_id.as_str(),
                        "messages": [
                            { "id": "m1", "role": "user", "contentBlocks": [{ "id": "m1:0", "type": "text", "text": "hello" }], "timestamp": "2026-01-01T00:00:00Z" }
                        ],
                        "totalMessages": 1,
                        "truncated": false,
                        "nextToken": null,
                        "turnInFlight": false
                    }))
                })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("store.db"))
            .await
            .unwrap();
        let api: Arc<dyn WorkspaceApi> = Arc::new(OneMessageApi);
        let bus = EventBus::new(store.clone());
        let (tx, mut rx) = outbound_channel();
        let reverse = ReverseChannel::new(tx.priority_sender());
        let primary = crate::reverse::PrimaryReverseRegistry::new();
        let guard = primary.register(reverse.clone(), crate::reverse::ReverseTransport::Wss);
        let limiter = RpcLimiter::unlimited();
        let mut subs = ConnSubs::default();
        let mut client = None;

        // Pre-fill bulk with an unrelated notification before subscribing.
        tx.send_bulk("bulk-before".to_string()).await.unwrap();

        let sub_frame = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "chat.subscribe",
            "params": { "agentId": "agent-1" }
        })
        .to_string();
        assert!(
            process_frame(
                &sub_frame,
                &api,
                &bus,
                &tx,
                &mut subs,
                &reverse,
                &guard,
                None,
                None,
                &mut client,
                true,
                &limiter,
            )
            .await
        );

        // Wait until both the `{ subscriptionId }` ACK and the spawned
        // forwarder's seq-0 snapshot are queued on the priority lane while
        // `"bulk-before"` sits in bulk, then drain through the combined
        // `rx.recv()` to prove priority overtakes bulk in FIFO order.
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            async {
                let p = tx.priority_sender();
                while p.max_capacity() - p.capacity() < 2 {
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .expect("ACK and seq-0 queued on priority lane");

        let ack: Value = serde_json::from_str(
            &tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
                rx.recv(),
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .unwrap();
        let sub_id = ack["result"]["subscriptionId"]
            .as_str()
            .unwrap()
            .to_string();

        // seq-0 snapshot must land on the priority lane ahead of queued bulk frames.
        let seq0: Value = serde_json::from_str(
            &tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
                rx.recv(),
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .unwrap();
        assert_eq!(seq0["method"], "subscription.push");
        assert_eq!(seq0["params"]["subscriptionId"], sub_id);
        assert_eq!(seq0["params"]["kind"], "snapshot");
        assert_eq!(seq0["params"]["seq"], 0);

        // Live streaming deltas stay on the bulk lane behind earlier bulk traffic.
        let _ = bus.publish_transient(&intent_store::NewEvent {
            workspace_id: WorkspaceId::from("ws-1"),
            timestamp: intent_core::now_iso(),
            event_type: CHAT_STREAM_DELTA.into(),
            actor: intent_core::EventActor {
                actor_type: intent_core::ActorType::Agent,
                ..Default::default()
            },
            session_id: Some("agent-1".into()),
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: json!({
                "agentId": "agent-1",
                "messageId": "m2",
                "blockIndex": 0,
                "blockId": "m2:0",
                "blockType": "text",
                "content": "hi"
            }),
        });

        assert_eq!(
            tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
                rx.recv(),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("bulk-before")
        );
        let delta: Value = serde_json::from_str(
            &tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
                rx.recv(),
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .unwrap();
        assert_eq!(delta["method"], "subscription.push");
        assert_eq!(delta["params"]["subscriptionId"], sub_id);
        assert_eq!(delta["params"]["kind"], "delta");
        assert_eq!(delta["params"]["seq"], 1);
        assert!(rx.priority.try_recv().is_err());

        drop(subs);
        bus.shutdown().await.unwrap();
        store.close().await;
    }

    #[tokio::test]
    async fn outbound_receiver_preserves_priority_before_bulk_across_gate_and_stash() {
        let (tx, mut rx) = outbound_channel();
        // Simulate a stashed bulk frame (as produced when priority + bulk land
        // between select arm polls) plus a closed bulk gate: priority must
        // still drain ahead of the stashed bulk frame, and bulk FIFO must keep
        // the stashed frame ahead of newer bulk frames once the gate opens.
        let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
        let mut gate = Some(gate_rx);
        rx.stashed_bulk = Some("seq-1".to_string().into());
        tx.send_priority("seq-0".into()).await.unwrap();
        tx.send_bulk("seq-2".into()).await.unwrap();

        assert_eq!(
            rx.recv_with_bulk_gate(&mut gate).await.as_deref(),
            Some("seq-0")
        );

        // With the gate closed, a new priority frame still preempts stashed_bulk.
        tx.send_priority("ping-reply".into()).await.unwrap();
        assert_eq!(
            rx.recv_with_bulk_gate(&mut gate).await.as_deref(),
            Some("ping-reply")
        );

        // Once the gate opens, stashed_bulk ("seq-1") comes out ahead of "seq-2".
        gate_tx.send(true).unwrap();
        assert_eq!(
            rx.recv_with_bulk_gate(&mut gate).await.as_deref(),
            Some("seq-1")
        );
        assert_eq!(
            rx.recv_with_bulk_gate(&mut gate).await.as_deref(),
            Some("seq-2")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn outbound_receiver_preserves_priority_before_bulk_under_concurrent_senders() {
        const ITERATIONS: usize = 500;
        let (tx, mut rx) = outbound_channel();
        let producer = tokio::spawn(async move {
            for i in 0..ITERATIONS {
                tx.send_priority(format!("seq-0:{i}")).await.unwrap();
                tx.send_bulk(format!("seq-1:{i}")).await.unwrap();
                tokio::task::yield_now().await;
            }
        });

        let mut seen_seq0 = vec![false; ITERATIONS];
        let mut received = 0usize;
        while received < ITERATIONS * 2 {
            let frame = tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
                rx.recv(),
            )
            .await
            .unwrap()
            .unwrap();
            if let Some(rest) = frame.strip_prefix("seq-0:") {
                let idx: usize = rest.parse().unwrap();
                seen_seq0[idx] = true;
            } else if let Some(rest) = frame.strip_prefix("seq-1:") {
                let idx: usize = rest.parse().unwrap();
                assert!(
                    seen_seq0[idx],
                    "cross-lane inversion: seq-1:{idx} arrived before seq-0:{idx}"
                );
            } else {
                panic!("unexpected frame: {frame:?}");
            }
            received += 1;
        }
        producer.await.unwrap();
    }

    #[tokio::test]
    async fn drafts_get_does_not_block_connection_read_loop() {
        struct BlockedDraftGetApi {
            pause: Arc<intentd_test_support::PausePoint>,
        }
        impl WorkspaceApi for BlockedDraftGetApi {
            fn draft_get(
                &self,
                workspace_id: WorkspaceId,
                agent_id: AgentId,
                client_id: ClientId,
            ) -> intent_core::BoxFuture<'_, intent_core::Result<Option<intent_core::Draft>>>
            {
                let pause = Arc::clone(&self.pause);
                Box::pin(async move {
                    pause.pause().await;
                    Ok(Some(intent_core::Draft {
                        workspace_id,
                        agent_id,
                        client_id,
                        text: "hello draft".into(),
                        attachments: None,
                        updated_at: "2026-01-01T00:00:00Z".into(),
                    }))
                })
            }

            fn agent_get_conversation(
                &self,
                agent_id: AgentId,
                _limit: Option<i64>,
                _workspace_id: Option<WorkspaceId>,
                _page_token: Option<String>,
                _around_message_id: Option<String>,
                _around_index: Option<i64>,
                _projection: Option<intent_core::ConversationProjection>,
                _include_in_progress: bool,
            ) -> intent_core::BoxFuture<'_, intent_core::Result<Value>> {
                Box::pin(async move {
                    Ok(json!({
                        "agentId": agent_id.as_str(),
                        "messages": [],
                        "totalMessages": 0,
                        "truncated": false,
                        "nextToken": null,
                        "turnInFlight": false
                    }))
                })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("store.db"))
            .await
            .unwrap();
        let pause = intentd_test_support::PausePoint::new("draft_get");
        let api: Arc<dyn WorkspaceApi> = Arc::new(BlockedDraftGetApi {
            pause: Arc::clone(&pause),
        });
        let bus = EventBus::new(store.clone());
        let (tx, mut rx) = outbound_channel();
        let reverse = ReverseChannel::new(tx.priority_sender());
        let primary = crate::reverse::PrimaryReverseRegistry::new();
        let guard = primary.register(reverse.clone(), crate::reverse::ReverseTransport::Wss);
        let limiter = RpcLimiter::unlimited();
        let mut subs = ConnSubs::default();
        let mut client = Some(ClientId::from_string("client-1"));

        let draft_frame = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "drafts.get",
            "params": { "workspaceId": "ws-1", "agentId": "agent-1" }
        })
        .to_string();
        // `process_frame` must return immediately without awaiting `draft_get`.
        let ok = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            process_frame(
                &draft_frame,
                &api,
                &bus,
                &tx,
                &mut subs,
                &reverse,
                &guard,
                None,
                None,
                &mut client,
                true,
                &limiter,
            ),
        )
        .await
        .expect("drafts.get must not block the connection read loop");
        assert!(ok);
        pause.wait_reached().await;

        // A following `chat.subscribe` dispatches and answers while `drafts.get` is still blocked.
        let sub_frame = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "chat.subscribe",
            "params": { "agentId": "agent-1" }
        })
        .to_string();
        assert!(
            process_frame(
                &sub_frame,
                &api,
                &bus,
                &tx,
                &mut subs,
                &reverse,
                &guard,
                None,
                None,
                &mut client,
                true,
                &limiter,
            )
            .await
        );
        let ack: Value = serde_json::from_str(
            &tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
                rx.priority.recv(),
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .unwrap();
        assert_eq!(ack["id"], 2);
        assert!(ack["result"]["subscriptionId"].is_string());

        let seq0: Value = serde_json::from_str(
            &tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
                rx.priority.recv(),
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .unwrap();
        assert_eq!(seq0["method"], "subscription.push");
        assert_eq!(seq0["params"]["seq"], 0);

        // Now release `draft_get` and verify its reply lands cleanly.
        pause.release();
        let draft_reply: Value = serde_json::from_str(
            &tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
                rx.priority.recv(),
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .unwrap();
        assert_eq!(draft_reply["id"], 1);
        assert_eq!(draft_reply["result"]["text"], "hello draft");

        drop(subs);
        bus.shutdown().await.unwrap();
        store.close().await;
    }

    #[tokio::test]
    async fn drafts_set_then_get_preserves_lazy_client_id_and_write_order() {
        struct MemoryDraftApi {
            drafts: std::sync::Mutex<HashMap<(String, String, String), intent_core::Draft>>,
        }
        impl WorkspaceApi for MemoryDraftApi {
            fn ensure_client(
                &self,
                _client_id: ClientId,
            ) -> intent_core::BoxFuture<'_, intent_core::Result<()>> {
                Box::pin(async { Ok(()) })
            }

            fn draft_set(
                &self,
                workspace_id: WorkspaceId,
                agent_id: AgentId,
                client_id: ClientId,
                text: String,
                attachments: Option<Value>,
            ) -> intent_core::BoxFuture<'_, intent_core::Result<Option<String>>> {
                self.drafts.lock().unwrap().insert(
                    (
                        workspace_id.0.clone(),
                        agent_id.0.clone(),
                        client_id.as_str().to_string(),
                    ),
                    intent_core::Draft {
                        workspace_id,
                        agent_id,
                        client_id,
                        text,
                        attachments,
                        updated_at: "2026-01-01T00:00:00Z".into(),
                    },
                );
                Box::pin(async { Ok(Some("2026-01-01T00:00:00Z".into())) })
            }

            fn draft_get(
                &self,
                workspace_id: WorkspaceId,
                agent_id: AgentId,
                client_id: ClientId,
            ) -> intent_core::BoxFuture<'_, intent_core::Result<Option<intent_core::Draft>>>
            {
                let draft = self
                    .drafts
                    .lock()
                    .unwrap()
                    .get(&(workspace_id.0, agent_id.0, client_id.as_str().to_string()))
                    .cloned();
                Box::pin(async move { Ok(draft) })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("store.db"))
            .await
            .unwrap();
        let api: Arc<dyn WorkspaceApi> = Arc::new(MemoryDraftApi {
            drafts: std::sync::Mutex::new(HashMap::new()),
        });
        let bus = EventBus::new(store.clone());
        let (tx, mut rx) = outbound_channel();
        let reverse = ReverseChannel::new(tx.priority_sender());
        let primary = crate::reverse::PrimaryReverseRegistry::new();
        let guard = primary.register(reverse.clone(), crate::reverse::ReverseTransport::Wss);
        let limiter = RpcLimiter::unlimited();
        let mut subs = ConnSubs::default();
        let mut client = None;

        let set_frame = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "drafts.set",
            "params": { "workspaceId": "ws-1", "agentId": "agent-1", "text": "saved" }
        })
        .to_string();
        assert!(
            process_frame(
                &set_frame,
                &api,
                &bus,
                &tx,
                &mut subs,
                &reverse,
                &guard,
                None,
                None,
                &mut client,
                true,
                &limiter,
            )
            .await
        );
        assert!(
            client.is_some(),
            "drafts.set lazily minted client_id inline"
        );

        let get_frame = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "drafts.get",
            "params": { "workspaceId": "ws-1", "agentId": "agent-1" }
        })
        .to_string();
        assert!(
            process_frame(
                &get_frame,
                &api,
                &bus,
                &tx,
                &mut subs,
                &reverse,
                &guard,
                None,
                None,
                &mut client,
                true,
                &limiter,
            )
            .await
        );

        let set_reply: Value = serde_json::from_str(
            &tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
                rx.priority.recv(),
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .unwrap();
        assert_eq!(set_reply["id"], 1);
        assert_eq!(set_reply["result"]["ok"], true);

        let get_reply: Value = serde_json::from_str(
            &tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
                rx.priority.recv(),
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .unwrap();
        assert_eq!(get_reply["id"], 2);
        assert_eq!(get_reply["result"]["text"], "saved");

        bus.shutdown().await.unwrap();
        store.close().await;
    }
}

#[cfg(test)]
#[path = "conn_terminal_replay_tests.rs"]
mod terminal_replay_tests;

#[cfg(test)]
#[path = "conn_progressive_history_tests.rs"]
mod progressive_history_tests;

#[cfg(test)]
mod condensed_timeline_tests;
