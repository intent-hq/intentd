//! Replica-side forwarded channel and app-session state (`/internal/forward`, P3a).
//!
//! Every active forwarded channel or app session is keyed on the shared peer
//! link by `(tenant_id, parent_conn_id, stream_id)` ([`ForwardChannelKey`]) so
//! notifications for one tenant or connection can never be delivered to another
//! client, even if a `stream_id` is reused.
//!
//! Delivery from the peer-link reader loop into a channel's bounded 256-frame
//! queue uses non-blocking `try_send`: if a slow client fills its queue, the
//! reader removes the channel, fires `ForwardChannelClose::SlowClient` out of
//! band (closing that client's WS with `1001`), and emits `ChannelClose` to the
//! holder without ever blocking the shared peer link.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex};

use intent_transport::{
    ForwardChannelClose, ForwardChannelDropGuard, FORWARD_CHANNEL_QUEUE_CAPACITY,
};
use serde_json::Value;
use tokio::sync::{mpsc, watch};

use super::envelope::{
    ChannelCloseReason, ForwardChannelKey, ForwardEnvelope, ForwardKind, ForwardReply,
    ForwardedCaller,
};

struct ActiveReplicaChannel {
    frames_tx: mpsc::Sender<String>,
    closed_tx: watch::Sender<Option<ForwardChannelClose>>,
    source_instance_id: String,
}

/// Per-`PeerLink` table of open forwarded channels and attached app sessions.
#[derive(Default)]
pub(crate) struct ReplicaChannelTable {
    entries: Mutex<HashMap<ForwardChannelKey, ActiveReplicaChannel>>,
}

/// Receiver half + drop guard returned when pre-registering a channel on a `PeerLink`.
pub(crate) struct RegisteredChannel {
    pub(crate) frames_rx: mpsc::Receiver<String>,
    pub(crate) closed_rx: watch::Receiver<Option<ForwardChannelClose>>,
}

impl ReplicaChannelTable {
    /// Pre-register `(tenant_id, parent_conn_id, stream_id)` BEFORE sending
    /// `ChannelOpen` / `AppSessionAttach` so any immediate `ChannelNotify`
    /// (such as the seq-0 snapshot) arriving right after `ChannelOpened` is
    /// buffered without racing the awaiting open future.
    pub(crate) fn register(
        &self,
        key: ForwardChannelKey,
        source_instance_id: String,
    ) -> RegisteredChannel {
        let (frames_tx, frames_rx) = mpsc::channel(FORWARD_CHANNEL_QUEUE_CAPACITY);
        let (closed_tx, closed_rx) = watch::channel(None);
        let mut guard = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(prev) = guard.insert(
            key,
            ActiveReplicaChannel {
                frames_tx,
                closed_tx,
                source_instance_id,
            },
        ) {
            prev.closed_tx
                .send_replace(Some(ForwardChannelClose::HolderChanged));
        }
        RegisteredChannel {
            frames_rx,
            closed_rx,
        }
    }

    /// Remove a pre-registered entry (used when `ChannelOpen`/`AppSessionAttach`
    /// fails or when the replica drops the channel).
    pub(crate) fn remove(&self, key: &ForwardChannelKey) {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(key);
    }

    /// Build a [`ForwardChannelDropGuard`] that removes `key` from `self` and
    /// emits `ForwardKind::ChannelClose` to the holder on drop.
    pub(crate) fn drop_guard(
        self: &Arc<Self>,
        key: ForwardChannelKey,
        source_instance_id: String,
        peer_tx: mpsc::Sender<ForwardEnvelope>,
    ) -> ForwardChannelDropGuard {
        let table = Arc::clone(self);
        ForwardChannelDropGuard::new(move || {
            let removed = table
                .entries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&key)
                .is_some();
            if removed {
                send_channel_close_nonblocking(&peer_tx, &key, &source_instance_id);
            }
        })
    }

    /// Handle a channel/app-session streaming reply on the peer-link reader
    /// loop. Returns `true` if `outcome` was consumed as a streaming frame, or
    /// `false` if it belongs to `PeerLink.pending` (unary or open/attach ack).
    pub(crate) fn dispatch_streaming_reply(
        &self,
        stream_id: u64,
        outcome: &ForwardReply,
        peer_tx: &mpsc::Sender<ForwardEnvelope>,
    ) -> bool {
        match outcome {
            ForwardReply::ChannelNotify {
                tenant_id,
                parent_conn_id,
                frame,
            }
            | ForwardReply::AppSessionNotify {
                tenant_id,
                parent_conn_id,
                frame,
            }
            | ForwardReply::StreamNotify {
                tenant_id,
                parent_conn_id,
                frame,
            } => {
                let key = ForwardChannelKey {
                    tenant_id: tenant_id.clone(),
                    parent_conn_id: *parent_conn_id,
                    stream_id,
                };
                let text = frame.to_string();
                let evict_slow = {
                    let guard = self
                        .entries
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let Some(entry) = guard.get(&key) else {
                        // Unknown key (mismatched tenant/conn_id, already closed,
                        // or stale notification after stream_id reuse): drop.
                        return true;
                    };
                    match entry.frames_tx.try_send(text) {
                        Ok(()) => None,
                        Err(mpsc::error::TrySendError::Full(_)) => Some(true),
                        Err(mpsc::error::TrySendError::Closed(_)) => Some(false),
                    }
                };
                if let Some(is_slow) = evict_slow {
                    let removed = self
                        .entries
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(&key);
                    if let Some(entry) = removed {
                        if is_slow {
                            entry
                                .closed_tx
                                .send_replace(Some(ForwardChannelClose::SlowClient));
                        }
                        send_channel_close_nonblocking(peer_tx, &key, &entry.source_instance_id);
                    }
                }
                true
            }
            ForwardReply::ChannelClosed {
                tenant_id,
                parent_conn_id,
                reason,
            }
            | ForwardReply::AppSessionClosed {
                tenant_id,
                parent_conn_id,
                reason,
            }
            | ForwardReply::StreamClosed {
                tenant_id,
                parent_conn_id,
                reason,
            } => {
                let key = ForwardChannelKey {
                    tenant_id: tenant_id.clone(),
                    parent_conn_id: *parent_conn_id,
                    stream_id,
                };
                let removed = self
                    .entries
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&key);
                if let Some(entry) = removed {
                    entry
                        .closed_tx
                        .send_replace(Some(map_close_reason(*reason)));
                }
                true
            }
            _ => false,
        }
    }

    /// Signal `HolderChanged` on every open channel/app session on this peer
    /// link (called when the peer mTLS link closes or drops).
    pub(crate) fn fail_all_holder_changed(&self) {
        let mut guard = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (_, entry) in guard.drain() {
            entry
                .closed_tx
                .send_replace(Some(ForwardChannelClose::HolderChanged));
        }
    }

    /// Remove all entries belonging to `(tenant_id, parent_conn_id)` when a
    /// client WebSocket drops on the replica.
    pub(crate) fn drop_parent_conn(&self, tenant_id: &str, parent_conn_id: u64) {
        let mut guard = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.retain(|k, _| !(k.tenant_id == tenant_id && k.parent_conn_id == parent_conn_id));
    }
}

fn map_close_reason(reason: ChannelCloseReason) -> ForwardChannelClose {
    match reason {
        ChannelCloseReason::Ended => ForwardChannelClose::Ended,
        ChannelCloseReason::HolderChanged => ForwardChannelClose::HolderChanged,
        ChannelCloseReason::AuthRevoked => ForwardChannelClose::AuthRevoked,
        ChannelCloseReason::AppSessionEnded => ForwardChannelClose::AppSessionEnded,
    }
}

pub(crate) fn build_channel_close_envelope(
    key: &ForwardChannelKey,
    source_instance_id: &str,
) -> ForwardEnvelope {
    ForwardEnvelope {
        tenant_id: key.tenant_id.clone(),
        source_instance_id: source_instance_id.to_owned(),
        stream_id: key.stream_id,
        parent_conn_id: key.parent_conn_id,
        kind: ForwardKind::ChannelClose,
        caller: ForwardedCaller::UnauthenticatedInvite,
        client_id: None,
        device_name: None,
        hello: None,
        is_tcp: true,
        desktop: None,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
        rpc_id: None,
        method: String::new(),
        params: Value::Null,
        deadline_ms: 0,
    }
}

pub(crate) fn build_app_frame_envelope(
    key: &ForwardChannelKey,
    source_instance_id: &str,
    raw: String,
) -> ForwardEnvelope {
    ForwardEnvelope {
        tenant_id: key.tenant_id.clone(),
        source_instance_id: source_instance_id.to_owned(),
        stream_id: key.stream_id,
        parent_conn_id: key.parent_conn_id,
        kind: ForwardKind::AppSessionFrame,
        caller: ForwardedCaller::UnauthenticatedInvite,
        client_id: None,
        device_name: None,
        hello: None,
        is_tcp: true,
        desktop: None,
        client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
        rpc_id: None,
        method: String::new(),
        params: Value::String(raw),
        deadline_ms: 0,
    }
}

/// Send `ForwardKind::ChannelClose` without ever blocking the peer-link reader
/// task (tries `try_send` first, spawning a detached send only if the peer
/// outbound queue is transiently full).
pub(crate) fn send_channel_close_nonblocking(
    peer_tx: &mpsc::Sender<ForwardEnvelope>,
    key: &ForwardChannelKey,
    source_instance_id: &str,
) {
    let env = build_channel_close_envelope(key, source_instance_id);
    if let Err(mpsc::error::TrySendError::Full(env)) = peer_tx.try_send(env) {
        let tx = peer_tx.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = tx.send(env).await;
            });
        }
    }
}
