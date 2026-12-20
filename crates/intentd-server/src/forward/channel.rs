//! Holder-side forwarded channel and app-session lifecycle (`/internal/forward`, P3a).
//!
//! Every open forwarded channel (`agent.subscribe`, `agent.workers.subscribe`,
//! `chat.subscribe`, `workspace.subscribe`) and forwarded `app.session.attach`
//! session is keyed by `(tenant_id, parent_conn_id, stream_id)` so a shared
//! peer link can never leak notifications across tenants or connections.
//!
//! Each open channel / app session also watches:
//! - the tenant's [`TenantFence`] (loss -> `ChannelCloseReason::HolderChanged`),
//! - live credential revocations (`api.subscribe_principal_revocations()`),
//! - host-member changes (`HOST_MEMBERS_CHANGED` -> re-check `replica_credential_current`),
//! - legacy owner token rotation (`token_store.subscribe_token_hash_changes()`),
//!
//! closing promptly with `ChannelCloseReason::AuthRevoked` if access is lost
//! while the channel is open.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::tenant_fence::TenantFence;
use intent_core::{Caller, HostRole, PrincipalId, WorkspaceApi};
use intent_services::SubscriptionFilter;
use intent_transport::{
    AsyncTokenStore, ForwardStreamKind, ForwardedAppStart, ForwardedChannelStart,
    ForwardedStreamStart, OpenedForwardedAppSession, OpenedForwardedChannel, OpenedForwardedStream,
};
use serde_json::Value;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::AbortHandle;

use super::envelope::{
    ChannelCloseReason, ForwardChannelKey, ForwardEnvelope, ForwardReply, ForwardReplyFrame,
    ForwardedCaller,
};
use super::server::{
    build_jsonrpc_frame, verify_forwarded_caller, ForwardTargetLookup, VerifiedCaller,
};

/// Bounded per-app-session inbound frame queue on the holder.
const HOLDER_APP_FRAME_QUEUE: usize = 256;

struct ChannelSlot {
    abort: AbortHandle,
    app_frames: Option<mpsc::Sender<String>>,
}

type OpenedAppSessionsMap = HashMap<(String, u64), Vec<(Arc<dyn WorkspaceApi>, String)>>;

#[derive(Default)]
struct HolderRegistryState {
    pending_opens: HashSet<ForwardChannelKey>,
    channels: HashMap<ForwardChannelKey, ChannelSlot>,
    opened_app_sessions: OpenedAppSessionsMap,
}

/// Holder-side registry of open forwarded channels, attached app sessions, and
/// `app.session.open` sessions owned by one `/internal/forward` peer link.
///
/// `pending_opens`, `channels`, and `opened_app_sessions` share one mutex so
/// pending-to-active transitions and `ChannelClose` / `ParentConnDropped` /
/// `drop_all` sweeps are strictly atomic.
#[derive(Default)]
pub(crate) struct HolderChannelRegistry {
    state: Mutex<HolderRegistryState>,
}

impl HolderChannelRegistry {
    /// Mark `key` as in-flight synchronously on the peer-link read loop.
    pub(crate) fn begin_pending(&self, key: ForwardChannelKey) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pending_opens
            .insert(key);
    }

    /// Remove `key` from `pending_opens`, returning `true` if it was still live
    /// (not cancelled by `ChannelClose`, `ParentConnDropped`, or `drop_all`).
    pub(crate) fn finish_pending(&self, key: &ForwardChannelKey) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pending_opens
            .remove(key)
    }

    /// Record `app.session.open` session IDs created by a forwarded unary call
    /// for `key` so they are ended when that client disconnects
    /// (`ParentConnDropped`) or the peer link drops. Atomically checks and
    /// transitions `pending_opens` -> `opened_app_sessions` under one lock;
    /// if `key` was already cancelled concurrently, ends the sessions immediately.
    pub(crate) fn record_opened_app_sessions(
        &self,
        key: &ForwardChannelKey,
        api: &Arc<dyn WorkspaceApi>,
        session_ids: Vec<String>,
    ) {
        if session_ids.is_empty() {
            return;
        }
        let still_live = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.pending_opens.remove(key) {
                let entry = state
                    .opened_app_sessions
                    .entry((key.tenant_id.clone(), key.parent_conn_id))
                    .or_default();
                for sid in &session_ids {
                    entry.push((Arc::clone(api), sid.clone()));
                }
                true
            } else {
                false
            }
        };
        if !still_live {
            let pairs = session_ids
                .into_iter()
                .map(|sid| (Arc::clone(api), sid))
                .collect();
            end_opened_sessions(pairs);
        }
    }

    /// Close one forwarded channel or app session by exact `(tenant_id, parent_conn_id, stream_id)`.
    pub(crate) fn close_channel(&self, key: &ForwardChannelKey) {
        let slot = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.pending_opens.remove(key);
            state.channels.remove(key)
        };
        if let Some(slot) = slot {
            slot.abort.abort();
        }
    }

    /// Forward one raw JSON-RPC frame from an attached app WS on the replica to
    /// its holder-side `OpenedForwardedAppSession`.
    pub(crate) fn forward_app_frame(
        &self,
        key: &ForwardChannelKey,
        raw: String,
        out_tx: &mpsc::Sender<ForwardReplyFrame>,
    ) {
        let tx = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .channels
            .get(key)
            .and_then(|slot| slot.app_frames.clone());
        if let Some(tx) = tx {
            if tx.try_send(raw).is_err() {
                // Slow/overwhelmed app session or already closed: tear down and
                // notify the replica so it does not keep a zombie app WS open.
                self.close_channel(key);
                let frame = ForwardReplyFrame {
                    stream_id: key.stream_id,
                    outcome: ForwardReply::AppSessionClosed {
                        tenant_id: key.tenant_id.clone(),
                        parent_conn_id: key.parent_conn_id,
                        reason: ChannelCloseReason::Ended,
                    },
                };
                if let Err(mpsc::error::TrySendError::Full(frame)) = out_tx.try_send(frame) {
                    let tx = out_tx.clone();
                    tokio::spawn(async move {
                        let _ = tx.send(frame).await;
                    });
                }
            }
        }
    }

    /// Tear down all forwarded channels, attached app sessions, and opened app
    /// sessions belonging to `(tenant_id, parent_conn_id)` atomically.
    pub(crate) fn drop_parent_conn(&self, tenant_id: &str, parent_conn_id: u64) {
        let (aborts, sessions) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state
                .pending_opens
                .retain(|k| !(k.tenant_id == tenant_id && k.parent_conn_id == parent_conn_id));
            let to_drop: Vec<ForwardChannelKey> = state
                .channels
                .keys()
                .filter(|k| k.tenant_id == tenant_id && k.parent_conn_id == parent_conn_id)
                .cloned()
                .collect();
            let mut aborts = Vec::with_capacity(to_drop.len());
            for key in to_drop {
                if let Some(slot) = state.channels.remove(&key) {
                    aborts.push(slot.abort);
                }
            }
            let sessions = state
                .opened_app_sessions
                .remove(&(tenant_id.to_owned(), parent_conn_id));
            (aborts, sessions)
        };
        for abort in aborts {
            abort.abort();
        }
        if let Some(sessions) = sessions {
            end_opened_sessions(sessions);
        }
    }

    /// Tear down every forwarded channel, attached app session, and opened app
    /// session on this peer link atomically (called when the peer link disconnects).
    pub(crate) fn drop_all(&self) {
        let (aborts, all_sessions) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.pending_opens.clear();
            let aborts: Vec<AbortHandle> =
                state.channels.drain().map(|(_, slot)| slot.abort).collect();
            let all_sessions: Vec<(Arc<dyn WorkspaceApi>, String)> = state
                .opened_app_sessions
                .drain()
                .flat_map(|(_, v)| v)
                .collect();
            (aborts, all_sessions)
        };
        for abort in aborts {
            abort.abort();
        }
        if !all_sessions.is_empty() {
            end_opened_sessions(all_sessions);
        }
    }

    /// Open a forwarded stream (`host.execStream`, `terminal.create`,
    /// `remoteLinkTraffic.start`) on the holder (`StreamOpen`, P3b).
    pub(crate) async fn handle_stream_open(
        self: Arc<Self>,
        envelope: ForwardEnvelope,
        targets: Arc<dyn ForwardTargetLookup>,
        out_tx: mpsc::Sender<ForwardReplyFrame>,
    ) {
        let key = ForwardChannelKey {
            tenant_id: envelope.tenant_id.clone(),
            parent_conn_id: envelope.parent_conn_id,
            stream_id: envelope.stream_id,
        };
        let verified = match verify_forwarded_caller(&envelope, targets.as_ref()).await {
            Ok(v) => v,
            Err(reply) => {
                let _ = out_tx
                    .send(ForwardReplyFrame {
                        stream_id: key.stream_id,
                        outcome: reply,
                    })
                    .await;
                return;
            }
        };

        let raw_request =
            build_jsonrpc_frame(&envelope.method, &envelope.params, envelope.rpc_id.as_ref());
        let client_id = envelope.client_id.map(intent_core::ClientId);
        let auth_watch = AccessWatch::new(
            &verified,
            &envelope.caller,
            verified.target.ws.token_store(),
            verified.target.ws.bus(),
        );
        if !auth_watch
            .recheck_current(verified.target.fence.as_ref())
            .await
        {
            let outcome = if verified
                .target
                .fence
                .as_ref()
                .is_some_and(TenantFence::is_fenced)
            {
                ForwardReply::NotHolder
            } else {
                ForwardReply::AuthRevoked {
                    reason: "credential revoked before stream open".to_owned(),
                }
            };
            self.finish_pending(&key);
            let _ = out_tx
                .send(ForwardReplyFrame {
                    stream_id: key.stream_id,
                    outcome,
                })
                .await;
            return;
        }

        let deadline = Duration::from_millis(envelope.deadline_ms.max(1));
        let Ok(started) = tokio::time::timeout(
            deadline,
            verified.target.ws.open_forwarded_stream(
                &envelope.method,
                &raw_request,
                verified.caller.clone(),
                Some(verified.credential.clone()),
                verified.desktop.clone(),
                client_id,
                true,
            ),
        )
        .await
        else {
            self.finish_pending(&key);
            return;
        };

        let opened = match started {
            ForwardedStreamStart::Opened(s) => s,
            ForwardedStreamStart::Response(frame) => {
                self.finish_pending(&key);
                let parsed = frame.and_then(|s| serde_json::from_str::<Value>(&s).ok());
                let _ = out_tx
                    .send(ForwardReplyFrame {
                        stream_id: key.stream_id,
                        outcome: ForwardReply::RpcResponse(parsed),
                    })
                    .await;
                return;
            }
        };

        let Ok(ack_val) = serde_json::from_str::<Value>(&opened.ack) else {
            self.finish_pending(&key);
            let _ = out_tx
                .send(ForwardReplyFrame {
                    stream_id: key.stream_id,
                    outcome: ForwardReply::RpcResponse(None),
                })
                .await;
            return;
        };
        let resource_id = opened.resource_id.clone();

        let (start_tx, start_rx) = tokio::sync::oneshot::channel::<()>();
        let task_key = key.clone();
        let fence = verified.target.fence.clone();
        let out_tx_task = out_tx.clone();
        let self_ref = Arc::clone(&self);
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state.pending_opens.remove(&key) {
                return;
            }
            let handle = tokio::spawn(async move {
                if start_rx.await.is_err() {
                    return;
                }
                drive_holder_stream(opened, task_key.clone(), fence, auth_watch, out_tx_task).await;
                self_ref
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .channels
                    .remove(&task_key);
            });
            if let Some(prev) = state.channels.insert(
                key.clone(),
                ChannelSlot {
                    abort: handle.abort_handle(),
                    app_frames: None,
                },
            ) {
                prev.abort.abort();
            }
        }

        if out_tx
            .send(ForwardReplyFrame {
                stream_id: key.stream_id,
                outcome: ForwardReply::StreamOpened {
                    tenant_id: key.tenant_id.clone(),
                    parent_conn_id: key.parent_conn_id,
                    ack: ack_val,
                    resource_id,
                },
            })
            .await
            .is_err()
        {
            self.close_channel(&key);
            return;
        }
        let _ = start_tx.send(());
    }

    /// Open a forwarded subscription channel (`ChannelOpen`).
    pub(crate) async fn handle_channel_open(
        self: Arc<Self>,
        envelope: ForwardEnvelope,
        targets: Arc<dyn ForwardTargetLookup>,
        out_tx: mpsc::Sender<ForwardReplyFrame>,
    ) {
        let key = ForwardChannelKey {
            tenant_id: envelope.tenant_id.clone(),
            parent_conn_id: envelope.parent_conn_id,
            stream_id: envelope.stream_id,
        };
        let verified = match verify_forwarded_caller(&envelope, targets.as_ref()).await {
            Ok(v) => v,
            Err(reply) => {
                let _ = out_tx
                    .send(ForwardReplyFrame {
                        stream_id: key.stream_id,
                        outcome: reply,
                    })
                    .await;
                return;
            }
        };

        let raw_request =
            build_jsonrpc_frame(&envelope.method, &envelope.params, envelope.rpc_id.as_ref());
        let client_id = envelope.client_id.map(intent_core::ClientId);
        let auth_watch = AccessWatch::new(
            &verified,
            &envelope.caller,
            verified.target.ws.token_store(),
            verified.target.ws.bus(),
        );
        if !auth_watch
            .recheck_current(verified.target.fence.as_ref())
            .await
        {
            let outcome = if verified
                .target
                .fence
                .as_ref()
                .is_some_and(TenantFence::is_fenced)
            {
                ForwardReply::NotHolder
            } else {
                ForwardReply::AuthRevoked {
                    reason: "credential revoked before channel open".to_owned(),
                }
            };
            self.finish_pending(&key);
            let _ = out_tx
                .send(ForwardReplyFrame {
                    stream_id: key.stream_id,
                    outcome,
                })
                .await;
            return;
        }

        let deadline = Duration::from_millis(envelope.deadline_ms.max(1));
        let Ok(started) = tokio::time::timeout(
            deadline,
            verified.target.ws.open_forwarded_channel(
                &raw_request,
                verified.caller.clone(),
                Some(verified.credential.clone()),
                verified.desktop.clone(),
                client_id,
                true,
            ),
        )
        .await
        else {
            self.finish_pending(&key);
            let fenced_after = verified
                .target
                .fence
                .as_ref()
                .is_some_and(TenantFence::is_fenced);
            let outcome = if fenced_after {
                ForwardReply::HolderChanged
            } else {
                ForwardReply::RpcResponse(envelope.rpc_id.as_ref().and_then(|id| {
                    serde_json::from_str(&super::envelope::forward_timeout_frame(id, true)).ok()
                }))
            };
            let _ = out_tx
                .send(ForwardReplyFrame {
                    stream_id: key.stream_id,
                    outcome,
                })
                .await;
            return;
        };

        let fenced_after = verified
            .target
            .fence
            .as_ref()
            .is_some_and(TenantFence::is_fenced);

        match started {
            ForwardedChannelStart::NotOpened(frame) => {
                self.finish_pending(&key);
                let parsed = frame
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<Value>(s).ok());
                let outcome =
                    if fenced_after && parsed.as_ref().is_none_or(|v| v.get("error").is_some()) {
                        ForwardReply::HolderChanged
                    } else {
                        ForwardReply::RpcResponse(parsed)
                    };
                let _ = out_tx
                    .send(ForwardReplyFrame {
                        stream_id: key.stream_id,
                        outcome,
                    })
                    .await;
            }
            ForwardedChannelStart::Opened(opened) => {
                let Ok(ack_val) = serde_json::from_str::<Value>(&opened.ack) else {
                    self.finish_pending(&key);
                    let _ = out_tx
                        .send(ForwardReplyFrame {
                            stream_id: key.stream_id,
                            outcome: ForwardReply::HolderChanged,
                        })
                        .await;
                    return;
                };
                let subscription_id = opened.subscription_id.clone();
                let reg = Arc::clone(&self);
                let key_for_task = key.clone();
                let out_for_task = out_tx.clone();
                let fence = verified.target.fence.clone();

                // Atomically transition `pending_opens` -> `channels` under one
                // lock so a concurrent `ChannelClose`/`ParentConnDropped`/`drop_all`
                // sweep can never run between the check and registration.
                {
                    let mut state = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if !state.pending_opens.remove(&key) {
                        return;
                    }
                    let handle = tokio::spawn(async move {
                        drive_holder_channel(
                            *opened,
                            key_for_task.clone(),
                            fence,
                            auth_watch,
                            out_for_task,
                        )
                        .await;
                        reg.state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .channels
                            .remove(&key_for_task);
                    });
                    if let Some(prev) = state.channels.insert(
                        key.clone(),
                        ChannelSlot {
                            abort: handle.abort_handle(),
                            app_frames: None,
                        },
                    ) {
                        prev.abort.abort();
                    }
                }

                let _ = out_tx
                    .send(ForwardReplyFrame {
                        stream_id: key.stream_id,
                        outcome: ForwardReply::ChannelOpened {
                            tenant_id: key.tenant_id,
                            parent_conn_id: key.parent_conn_id,
                            ack: ack_val,
                            subscription_id,
                        },
                    })
                    .await;
            }
        }
    }

    /// Open a forwarded `app.session.attach` whole-socket session (`AppSessionAttach`).
    pub(crate) async fn handle_app_session_attach(
        self: Arc<Self>,
        envelope: ForwardEnvelope,
        targets: Arc<dyn ForwardTargetLookup>,
        out_tx: mpsc::Sender<ForwardReplyFrame>,
    ) {
        let key = ForwardChannelKey {
            tenant_id: envelope.tenant_id.clone(),
            parent_conn_id: envelope.parent_conn_id,
            stream_id: envelope.stream_id,
        };
        let verified = match verify_forwarded_caller(&envelope, targets.as_ref()).await {
            Ok(v) => v,
            Err(reply) => {
                let _ = out_tx
                    .send(ForwardReplyFrame {
                        stream_id: key.stream_id,
                        outcome: reply,
                    })
                    .await;
                return;
            }
        };

        let raw_request =
            build_jsonrpc_frame(&envelope.method, &envelope.params, envelope.rpc_id.as_ref());
        let client_id = envelope.client_id.map(intent_core::ClientId);
        let auth_watch = AccessWatch::new(
            &verified,
            &envelope.caller,
            verified.target.ws.token_store(),
            verified.target.ws.bus(),
        );
        if !auth_watch
            .recheck_current(verified.target.fence.as_ref())
            .await
        {
            let outcome = if verified
                .target
                .fence
                .as_ref()
                .is_some_and(TenantFence::is_fenced)
            {
                ForwardReply::NotHolder
            } else {
                ForwardReply::AuthRevoked {
                    reason: "credential revoked before app session attach".to_owned(),
                }
            };
            self.finish_pending(&key);
            let _ = out_tx
                .send(ForwardReplyFrame {
                    stream_id: key.stream_id,
                    outcome,
                })
                .await;
            return;
        }

        let deadline = Duration::from_millis(envelope.deadline_ms.max(1));
        let Ok(started) = tokio::time::timeout(
            deadline,
            verified.target.ws.open_forwarded_app_session(
                &raw_request,
                verified.caller.clone(),
                Some(verified.credential.clone()),
                verified.desktop.clone(),
                client_id,
                true,
            ),
        )
        .await
        else {
            self.finish_pending(&key);
            let fenced_after = verified
                .target
                .fence
                .as_ref()
                .is_some_and(TenantFence::is_fenced);
            let outcome = if fenced_after {
                ForwardReply::HolderChanged
            } else {
                ForwardReply::RpcResponse(envelope.rpc_id.as_ref().and_then(|id| {
                    serde_json::from_str(&super::envelope::forward_timeout_frame(id, true)).ok()
                }))
            };
            let _ = out_tx
                .send(ForwardReplyFrame {
                    stream_id: key.stream_id,
                    outcome,
                })
                .await;
            return;
        };

        let fenced_after = verified
            .target
            .fence
            .as_ref()
            .is_some_and(TenantFence::is_fenced);

        match started {
            ForwardedAppStart::Rejected(frame) => {
                self.finish_pending(&key);
                let parsed = frame
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<Value>(s).ok());
                let outcome =
                    if fenced_after && parsed.as_ref().is_none_or(|v| v.get("error").is_some()) {
                        ForwardReply::HolderChanged
                    } else {
                        ForwardReply::RpcResponse(parsed)
                    };
                let _ = out_tx
                    .send(ForwardReplyFrame {
                        stream_id: key.stream_id,
                        outcome,
                    })
                    .await;
            }
            ForwardedAppStart::Attached(session) => {
                let ack_val = if session.ack.is_empty() {
                    Value::Null
                } else {
                    let Ok(v) = serde_json::from_str::<Value>(&session.ack) else {
                        self.finish_pending(&key);
                        let _ = out_tx
                            .send(ForwardReplyFrame {
                                stream_id: key.stream_id,
                                outcome: ForwardReply::HolderChanged,
                            })
                            .await;
                        return;
                    };
                    v
                };
                let (frame_tx, frame_rx) = mpsc::channel::<String>(HOLDER_APP_FRAME_QUEUE);
                let reg = Arc::clone(&self);
                let key_for_task = key.clone();
                let out_for_task = out_tx.clone();
                let fence = verified.target.fence.clone();

                // Atomically transition `pending_opens` -> `channels` under one lock.
                {
                    let mut state = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if !state.pending_opens.remove(&key) {
                        return;
                    }
                    let handle = tokio::spawn(async move {
                        drive_holder_app_session(
                            *session,
                            frame_rx,
                            key_for_task.clone(),
                            fence,
                            auth_watch,
                            out_for_task,
                        )
                        .await;
                        reg.state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .channels
                            .remove(&key_for_task);
                    });
                    if let Some(prev) = state.channels.insert(
                        key.clone(),
                        ChannelSlot {
                            abort: handle.abort_handle(),
                            app_frames: Some(frame_tx),
                        },
                    ) {
                        prev.abort.abort();
                    }
                }

                let _ = out_tx
                    .send(ForwardReplyFrame {
                        stream_id: key.stream_id,
                        outcome: ForwardReply::AppSessionAttached {
                            tenant_id: key.tenant_id,
                            parent_conn_id: key.parent_conn_id,
                            ack: ack_val,
                        },
                    })
                    .await;
            }
        }
    }
}

async fn drive_holder_channel(
    mut opened: OpenedForwardedChannel,
    key: ForwardChannelKey,
    fence: Option<TenantFence>,
    mut auth_watch: AccessWatch,
    out_tx: mpsc::Sender<ForwardReplyFrame>,
) {
    loop {
        tokio::select! {
            biased;
            () = wait_fence(fence.as_ref()) => {
                let _ = out_tx
                    .send(ForwardReplyFrame {
                        stream_id: key.stream_id,
                        outcome: ForwardReply::ChannelClosed {
                            tenant_id: key.tenant_id,
                            parent_conn_id: key.parent_conn_id,
                            reason: ChannelCloseReason::HolderChanged,
                        },
                    })
                    .await;
                break;
            }
            () = auth_watch.wait_revoked(fence.as_ref()) => {
                let reason = if fence.as_ref().is_some_and(TenantFence::is_fenced) {
                    ChannelCloseReason::HolderChanged
                } else {
                    ChannelCloseReason::AuthRevoked
                };
                let _ = out_tx
                    .send(ForwardReplyFrame {
                        stream_id: key.stream_id,
                        outcome: ForwardReply::ChannelClosed {
                            tenant_id: key.tenant_id,
                            parent_conn_id: key.parent_conn_id,
                            reason,
                        },
                    })
                    .await;
                break;
            }
            frame = opened.next_frame() => if let Some(text) = frame {
                let Ok(val) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                if out_tx
                    .send(ForwardReplyFrame {
                        stream_id: key.stream_id,
                        outcome: ForwardReply::ChannelNotify {
                            tenant_id: key.tenant_id.clone(),
                            parent_conn_id: key.parent_conn_id,
                            frame: val,
                        },
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            } else {
                let reason = if fence.as_ref().is_some_and(TenantFence::is_fenced) {
                    ChannelCloseReason::HolderChanged
                } else {
                    ChannelCloseReason::Ended
                };
                let _ = out_tx
                    .send(ForwardReplyFrame {
                        stream_id: key.stream_id,
                        outcome: ForwardReply::ChannelClosed {
                            tenant_id: key.tenant_id,
                            parent_conn_id: key.parent_conn_id,
                            reason,
                        },
                    })
                    .await;
                break;
            }
        }
    }
}

async fn drive_holder_app_session(
    mut session: OpenedForwardedAppSession,
    mut frame_rx: mpsc::Receiver<String>,
    key: ForwardChannelKey,
    fence: Option<TenantFence>,
    mut auth_watch: AccessWatch,
    out_tx: mpsc::Sender<ForwardReplyFrame>,
) {
    struct AbortTaskOnDrop(tokio::task::AbortHandle);
    impl Drop for AbortTaskOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }

    let mut app_end = session.end_signal();
    // Drain app responses in a dedicated task independent of inbound dispatch
    // so `dispatch_app_frame` reserving a priority outbound slot can never
    // self-deadlock on a full outbound queue when inbound frames are ready.
    let (drain_done_tx, mut drain_done_rx) = tokio::sync::oneshot::channel::<()>();
    let _drain_guard = session.take_outbound().map(|mut outbound| {
        let key_out = key.clone();
        let tx_out = out_tx.clone();
        let handle = tokio::spawn(async move {
            while let Some(text) = outbound.next_frame().await {
                let Ok(val) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                if tx_out
                    .send(ForwardReplyFrame {
                        stream_id: key_out.stream_id,
                        outcome: ForwardReply::AppSessionNotify {
                            tenant_id: key_out.tenant_id.clone(),
                            parent_conn_id: key_out.parent_conn_id,
                            frame: val,
                        },
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
            let _ = drain_done_tx.send(());
        });
        AbortTaskOnDrop(handle.abort_handle())
    });

    let close_reason: Option<ChannelCloseReason> = loop {
        tokio::select! {
            biased;
            () = wait_fence(fence.as_ref()) => {
                break Some(ChannelCloseReason::HolderChanged);
            }
            () = auth_watch.wait_revoked(fence.as_ref()) => {
                let reason = if fence.as_ref().is_some_and(TenantFence::is_fenced) {
                    ChannelCloseReason::HolderChanged
                } else {
                    ChannelCloseReason::AuthRevoked
                };
                break Some(reason);
            }
            () = wait_app_ended(&mut app_end) => {
                let reason = if fence.as_ref().is_some_and(TenantFence::is_fenced) {
                    ChannelCloseReason::HolderChanged
                } else {
                    ChannelCloseReason::AppSessionEnded
                };
                break Some(reason);
            }
            _ = &mut drain_done_rx => {
                let reason = if fence.as_ref().is_some_and(TenantFence::is_fenced) {
                    ChannelCloseReason::HolderChanged
                } else {
                    ChannelCloseReason::AppSessionEnded
                };
                break Some(reason);
            }
            inbound = frame_rx.recv() => match inbound {
                Some(raw) => {
                    // Race dispatch against fence/revocation/app_end so a slow
                    // handler never delays session teardown.
                    let dispatched = tokio::select! {
                        biased;
                        () = wait_fence(fence.as_ref()) => {
                            break Some(ChannelCloseReason::HolderChanged);
                        }
                        () = auth_watch.wait_revoked(fence.as_ref()) => {
                            let reason = if fence.as_ref().is_some_and(TenantFence::is_fenced) {
                                ChannelCloseReason::HolderChanged
                            } else {
                                ChannelCloseReason::AuthRevoked
                            };
                            break Some(reason);
                        }
                        () = wait_app_ended(&mut app_end) => {
                            let reason = if fence.as_ref().is_some_and(TenantFence::is_fenced) {
                                ChannelCloseReason::HolderChanged
                            } else {
                                ChannelCloseReason::AppSessionEnded
                            };
                            break Some(reason);
                        }
                        ok = session.dispatch_frame(&raw) => ok,
                    };
                    if !dispatched {
                        let reason = if fence.as_ref().is_some_and(TenantFence::is_fenced) {
                            ChannelCloseReason::HolderChanged
                        } else {
                            ChannelCloseReason::AppSessionEnded
                        };
                        break Some(reason);
                    }
                }
                None => break None,
            },
        }
    };

    if let Some(reason) = close_reason {
        let _ = out_tx
            .send(ForwardReplyFrame {
                stream_id: key.stream_id,
                outcome: ForwardReply::AppSessionClosed {
                    tenant_id: key.tenant_id,
                    parent_conn_id: key.parent_conn_id,
                    reason,
                },
            })
            .await;
    }
}

async fn wait_fence(fence: Option<&TenantFence>) {
    match fence {
        Some(f) => f.fenced().await,
        None => std::future::pending().await,
    }
}

async fn wait_app_ended(rx: &mut Option<watch::Receiver<bool>>) {
    let Some(rx) = rx else {
        return std::future::pending().await;
    };
    loop {
        let ended = *rx.borrow_and_update();
        if ended {
            return;
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

fn stream_event_matches(
    kind: ForwardStreamKind,
    resource_id: &str,
    event: &intent_core::Event,
) -> bool {
    match kind {
        ForwardStreamKind::HostExecStream => {
            event.data.get("requestId").and_then(Value::as_str) == Some(resource_id)
        }
        ForwardStreamKind::Terminal => {
            event.data.get("terminalId").and_then(Value::as_str) == Some(resource_id)
        }
        ForwardStreamKind::RemoteLinkTraffic => {
            event.event_type == intent_core::events::REMOTE_LINK_TRAFFIC_RECORDS
        }
    }
}

fn stream_event_is_terminal(kind: ForwardStreamKind, event: &intent_core::Event) -> bool {
    match kind {
        ForwardStreamKind::HostExecStream => {
            event.event_type == intent_core::events::HOST_EXEC_EXIT
        }
        ForwardStreamKind::Terminal => event.event_type == intent_core::events::TERMINAL_EXIT,
        ForwardStreamKind::RemoteLinkTraffic => false,
    }
}

async fn drive_holder_stream(
    mut opened: OpenedForwardedStream,
    key: ForwardChannelKey,
    fence: Option<TenantFence>,
    mut auth_watch: AccessWatch,
    out_tx: mpsc::Sender<ForwardReplyFrame>,
) {
    let kind = opened.kind;
    let resource_id = opened.resource_id.clone();
    loop {
        tokio::select! {
            biased;
            () = wait_fence(fence.as_ref()) => {
                let _ = out_tx
                    .send(ForwardReplyFrame {
                        stream_id: key.stream_id,
                        outcome: ForwardReply::StreamClosed {
                            tenant_id: key.tenant_id,
                            parent_conn_id: key.parent_conn_id,
                            reason: ChannelCloseReason::HolderChanged,
                        },
                    })
                    .await;
                break;
            }
            () = auth_watch.wait_revoked(fence.as_ref()) => {
                let reason = if fence.as_ref().is_some_and(TenantFence::is_fenced) {
                    ChannelCloseReason::HolderChanged
                } else {
                    ChannelCloseReason::AuthRevoked
                };
                let _ = out_tx
                    .send(ForwardReplyFrame {
                        stream_id: key.stream_id,
                        outcome: ForwardReply::StreamClosed {
                            tenant_id: key.tenant_id,
                            parent_conn_id: key.parent_conn_id,
                            reason,
                        },
                    })
                    .await;
                break;
            }
            batch = opened.subscription.recv() => {
                let Some(events) = batch else {
                    let reason = if fence.as_ref().is_some_and(TenantFence::is_fenced) {
                        ChannelCloseReason::HolderChanged
                    } else {
                        ChannelCloseReason::Ended
                    };
                    let _ = out_tx
                        .send(ForwardReplyFrame {
                            stream_id: key.stream_id,
                            outcome: ForwardReply::StreamClosed {
                                tenant_id: key.tenant_id,
                                parent_conn_id: key.parent_conn_id,
                                reason,
                            },
                        })
                        .await;
                    break;
                };
                let mut terminated = false;
                for event in events {
                    if !stream_event_matches(kind, &resource_id, &event) {
                        continue;
                    }
                    let is_term = stream_event_is_terminal(kind, &event);
                    let Ok(val) = serde_json::to_value(&event) else {
                        continue;
                    };
                    if out_tx
                        .send(ForwardReplyFrame {
                            stream_id: key.stream_id,
                            outcome: ForwardReply::StreamNotify {
                                tenant_id: key.tenant_id.clone(),
                                parent_conn_id: key.parent_conn_id,
                                frame: val,
                            },
                        })
                        .await
                        .is_err()
                    {
                        return;
                    }
                    if is_term {
                        terminated = true;
                        break;
                    }
                }
                if terminated {
                    let _ = out_tx
                        .send(ForwardReplyFrame {
                            stream_id: key.stream_id,
                            outcome: ForwardReply::StreamClosed {
                                tenant_id: key.tenant_id,
                                parent_conn_id: key.parent_conn_id,
                                reason: ChannelCloseReason::Ended,
                            },
                        })
                        .await;
                    break;
                }
            }
        }
    }
}

/// Watches live credential revocation, host membership removal, and legacy
/// token rotation on the holder while a forwarded channel, stream, or tunnel is open.
pub(crate) struct AccessWatch {
    api: Arc<dyn WorkspaceApi>,
    principal_id: PrincipalId,
    host_role: HostRole,
    token_hash: String,
    is_legacy: bool,
    revocations: Option<broadcast::Receiver<intent_core::PrincipalRevocation>>,
    role_changes: Option<intent_services::Subscription>,
    token_changes: Option<watch::Receiver<Option<String>>>,
    /// A cloud sign-in's session: re-checked on a timer, since a revocation
    /// (a sign-out, say) may end it without a principal revocation or a
    /// roster change.
    cloud_session: Option<intent_core::cloud_session::CloudSession>,
    /// That timer: one interval for the watch's life, so other events (a
    /// revocation of another principal, say) never push the next check
    /// back.
    cloud_recheck: Option<tokio::time::Interval>,
}

impl AccessWatch {
    pub(crate) fn new(
        verified: &VerifiedCaller,
        raw_caller: &ForwardedCaller,
        token_store: Option<&AsyncTokenStore>,
        bus: Option<&intent_services::EventBus>,
    ) -> Self {
        let cloud_session = match raw_caller {
            ForwardedCaller::Cloud { session, .. } => Some(session.clone()),
            _ => None,
        };
        let (host_role, token_hash, is_legacy) = match raw_caller {
            ForwardedCaller::Principal {
                host_role,
                token_hash,
                ..
            } => (*host_role, token_hash.clone(), false),
            ForwardedCaller::Cloud { host_role, .. } => (*host_role, String::new(), false),
            ForwardedCaller::LegacyOwner { token_hash, .. } => {
                (HostRole::Owner, token_hash.clone(), true)
            }
            _ => (HostRole::Guest, String::new(), false),
        };
        let revocations = verified.api.subscribe_principal_revocations();
        let role_changes = if is_legacy {
            None
        } else {
            bus.map(|b| {
                b.subscribe(SubscriptionFilter {
                    event_types: vec![intent_core::events::HOST_MEMBERS_CHANGED.to_string()],
                    batch_window: None,
                    ..Default::default()
                })
            })
        };
        let token_changes = if is_legacy {
            token_store.map(AsyncTokenStore::subscribe_token_hash_changes)
        } else {
            None
        };
        Self {
            api: Arc::clone(&verified.api),
            principal_id: verified.principal_id.clone(),
            host_role,
            token_hash,
            is_legacy,
            revocations,
            role_changes,
            token_changes,
            cloud_recheck: cloud_session.as_ref().map(|_| cloud_recheck_interval()),
            cloud_session,
        }
    }

    pub(crate) async fn wait_revoked(&mut self, fence: Option<&TenantFence>) {
        loop {
            tokio::select! {
                rev = recv_revocation(&mut self.revocations) => match rev {
                    Ok(r) if r.principal_id == self.principal_id => return,
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        if !self.recheck_current(fence).await {
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        return;
                    }
                },
                changed = recv_role_change(&mut self.role_changes) => {
                    if !changed {
                        self.role_changes = None;
                        continue;
                    }
                    if !self.recheck_current(fence).await {
                        return;
                    }
                }
                () = wait_token_change(&mut self.token_changes, &self.token_hash) => {
                    return;
                }
                () = cloud_recheck_tick(&mut self.cloud_recheck) => {
                    if !self.recheck_current(fence).await {
                        return;
                    }
                }
            }
        }
    }

    pub(crate) async fn recheck_current(&self, fence: Option<&TenantFence>) -> bool {
        if fence.is_some_and(TenantFence::is_fenced) {
            return false;
        }
        if self.is_legacy {
            return true;
        }
        if let Some(session) = &self.cloud_session {
            return matches!(
                self.api
                    .cloud_credential_current(
                        self.principal_id.clone(),
                        session.clone(),
                        self.host_role,
                    )
                    .await,
                Ok(true)
            );
        }
        matches!(
            self.api
                .replica_credential_current(
                    self.principal_id.clone(),
                    self.token_hash.clone(),
                    self.host_role,
                )
                .await,
            Ok(true)
        )
    }
}

/// How often a forwarded cloud channel re-checks its session, as a
/// connection does ([`intent_transport`]'s credential recheck).
const CLOUD_RECHECK: std::time::Duration = std::time::Duration::from_secs(2);

/// Ticks every [`CLOUD_RECHECK`], first one period from now; a late tick
/// does not bunch up the next ones.
fn cloud_recheck_interval() -> tokio::time::Interval {
    let mut interval =
        tokio::time::interval_at(tokio::time::Instant::now() + CLOUD_RECHECK, CLOUD_RECHECK);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

/// The next tick of a cloud watch's interval; never for any other caller.
async fn cloud_recheck_tick(interval: &mut Option<tokio::time::Interval>) {
    match interval {
        Some(interval) => {
            interval.tick().await;
        }
        None => std::future::pending::<()>().await,
    }
}

async fn recv_revocation(
    rx: &mut Option<broadcast::Receiver<intent_core::PrincipalRevocation>>,
) -> Result<intent_core::PrincipalRevocation, broadcast::error::RecvError> {
    match rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

async fn recv_role_change(sub: &mut Option<intent_services::Subscription>) -> bool {
    match sub {
        Some(s) => s.recv().await.is_some(),
        None => std::future::pending().await,
    }
}

async fn wait_token_change(rx: &mut Option<watch::Receiver<Option<String>>>, expected_hash: &str) {
    let Some(rx) = rx else {
        return std::future::pending().await;
    };
    loop {
        let changed = rx
            .borrow_and_update()
            .as_deref()
            .is_some_and(|h| h != expected_hash);
        if changed {
            return;
        }
        if rx.changed().await.is_err() {
            return std::future::pending().await;
        }
    }
}

fn end_opened_sessions(sessions: Vec<(Arc<dyn WorkspaceApi>, String)>) {
    let mut by_api: Vec<(Arc<dyn WorkspaceApi>, Vec<String>)> = Vec::new();
    for (api, sid) in sessions {
        if let Some((_, ids)) = by_api.iter_mut().find(|(a, _)| Arc::ptr_eq(a, &api)) {
            ids.push(sid);
        } else {
            by_api.push((api, vec![sid]));
        }
    }
    for (api, ids) in by_api {
        tokio::spawn(intent_core::caller::with_caller(
            Caller::Daemon,
            async move {
                api.app_sessions_end(ids).await;
            },
        ));
    }
}

#[cfg(test)]
mod cloud_recheck_tests {
    use super::{cloud_recheck_interval, cloud_recheck_tick, CLOUD_RECHECK};
    use std::time::Duration;

    /// Other events (other principals' revocations, say) waking the watch
    /// every 500 ms do not push its cloud re-check back: it still comes
    /// one period after the watch started.
    #[tokio::test(start_paused = true)]
    async fn unrelated_wakes_do_not_postpone_the_cloud_recheck() {
        let mut interval = Some(cloud_recheck_interval());
        let start = tokio::time::Instant::now();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                if tx.send(()).is_err() {
                    return;
                }
            }
        });
        // fixed-deadline: allow — a paused clock: a postponed re-check never fires, and this ends the loop
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                tokio::select! {
                    Some(()) = rx.recv() => {}
                    () = cloud_recheck_tick(&mut interval) => return,
                }
            }
        })
        .await
        .expect("the cloud re-check fires while other events keep coming");
        // elapsed-assert: allow — a paused clock, which advances only to the next timer
        assert_eq!(start.elapsed(), CLOUD_RECHECK);
    }
}
