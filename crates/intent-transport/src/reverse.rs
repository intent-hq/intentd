//! Daemon→client reverse JSON-RPC channel (§5.14, §12.4).
//!
//! Mirrors the ACP client-served pattern (PROTOCOL §6.7, `intent-acp`): the
//! daemon issues a JSON-RPC *request* TO the connected frontend and awaits the
//! frontend's response. This is the transport-side primitive that powers
//! FE-served intents such as `host.openExternal` on a remote/headless daemon —
//! "open this URL on the user's machine" is dispatched to the client rather
//! than executed on the daemon host.
//!
//! Frames are pushed through the connection's existing outbound queue (so they
//! never interleave with responses/notifications), and the client's replies are
//! delivered back via [`ReverseChannel::route_response`], called from the
//! connection's inbound loop. Reverse-request ids are minted with a distinct
//! `rev-<n>` prefix so an inbound response is unambiguously a reply to a
//! daemon-initiated request (a client *request* always carries a `method`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};

/// Default reverse-request timeout. GUI intents are interactive, so this is more
/// generous than the ACP request timeout.
pub(crate) const DEFAULT_REVERSE_TIMEOUT: Duration = Duration::from_secs(30);

/// Screenshot reverse requests must settle before the agent JavaScript tool's
/// 30-second outer deadline so the caller receives the transport error.
pub(crate) const SCREENSHOT_REVERSE_TIMEOUT: Duration = Duration::from_secs(20);

/// Select the reverse deadline without changing the global default. A mixed
/// `browser.exec` batch uses the screenshot deadline when any action captures
/// an image because the full batch shares one reverse response.
pub(crate) fn request_timeout(method: &str, params: &Value) -> Duration {
    let includes_screenshot = method == "browser.exec"
        && params
            .get("actions")
            .and_then(Value::as_array)
            .is_some_and(|actions| {
                actions.iter().any(|action| {
                    action.get("action").and_then(Value::as_str) == Some("screenshot")
                })
            });
    if includes_screenshot {
        SCREENSHOT_REVERSE_TIMEOUT
    } else {
        DEFAULT_REVERSE_TIMEOUT
    }
}

/// A JSON-RPC error returned by the client to a reverse request.
#[derive(Debug, Clone)]
pub struct ReverseError {
    pub code: i64,
    pub message: String,
    pub data: Option<Value>,
    /// Set only when the daemon gave up waiting (no reply within the
    /// deadline), never for an error the client itself returned.
    pub timed_out: bool,
}

type PendingSender = oneshot::Sender<Result<Value, ReverseError>>;

struct ReverseState {
    requests: HashMap<String, PendingSender>,
    closed: bool,
}

type Pending = Arc<Mutex<ReverseState>>;

/// Remove the registration even when the caller drops the request future.
struct PendingRequest<'a> {
    pending: &'a Mutex<ReverseState>,
    id: &'a str,
}

impl Drop for PendingRequest<'_> {
    fn drop(&mut self) {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .requests
            .remove(self.id);
    }
}

/// Daemon→client reverse-RPC channel for one connection. Cheap to clone (`Arc`
/// inside); cloning shares the same pending map and id counter.
///
/// Administrator channels retain the existing reverse surface. A member can
/// receive only workspace-scoped `browser.exec`, checked against current
/// durable authority on each request. Hello metadata never grants that role.
#[derive(Clone)]
pub struct ReverseChannel {
    out_tx: mpsc::Sender<crate::OutboundFrame>,
    pending: Pending,
    next_id: Arc<AtomicU64>,
    administrator: bool,
    browser_member: Arc<std::sync::atomic::AtomicBool>,
    member_authority: Option<(Arc<dyn intent_core::WorkspaceApi>, intent_core::PrincipalId)>,
}

impl ReverseChannel {
    /// Build a channel that pushes reverse requests through `out_tx` (the
    /// connection's outbound frame queue). The connection is taken to be the
    /// administrator's (the legacy single-user default); see
    /// [`ReverseChannel::with_administrator`].
    #[must_use]
    pub fn new(out_tx: mpsc::Sender<crate::OutboundFrame>) -> Self {
        Self {
            out_tx,
            pending: Arc::new(Mutex::new(ReverseState {
                requests: HashMap::new(),
                closed: false,
            })),
            next_id: Arc::new(AtomicU64::new(0)),
            administrator: true,
            browser_member: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            member_authority: None,
        }
    }

    /// Record whether the connection this channel serves is bound to the
    /// daemon's administrator. Non-administrator channels fail closed unless
    /// bound member authority separately permits a scoped browser request.
    #[must_use]
    pub fn with_administrator(mut self, administrator: bool) -> Self {
        self.administrator = administrator;
        self
    }

    /// Whether the connection this channel serves is the administrator's.
    #[must_use]
    pub fn is_administrator(&self) -> bool {
        self.administrator
    }

    pub(crate) fn with_member_authority(
        mut self,
        api: Arc<dyn intent_core::WorkspaceApi>,
        caller: Option<&intent_core::Caller>,
    ) -> Self {
        if let Some(intent_core::Caller::Wire {
            principal_id,
            host_role,
        }) = caller
        {
            if *host_role != intent_core::HostRole::Owner {
                self.administrator = false;
                self.member_authority = Some((api, principal_id.clone()));
            }
        }
        self
    }

    pub(crate) fn set_browser_member(&self, allowed: bool) {
        self.browser_member.store(allowed, Ordering::Release);
    }

    pub(crate) fn may_host_browser(&self) -> bool {
        self.administrator
            || (self.member_authority.is_some() && self.browser_member.load(Ordering::Acquire))
    }

    async fn member_may_receive(&self, method: &str, params: &Value) -> bool {
        let Some((api, principal_id)) = &self.member_authority else {
            return false;
        };
        if !matches!(method, "browser.exec" | "desktop.control")
            || !api
                .principal_host_role(principal_id.clone())
                .await
                .is_ok_and(|role| role == intent_core::HostRole::Member)
        {
            return false;
        }
        let Some(workspace) = params["workspaceId"].as_str().filter(|id| !id.is_empty()) else {
            return false;
        };
        // An owner/agent dispatch must be authorized against the receiving
        // person's scope too, so chief tabs can never fall back to a member.
        intent_core::with_caller(
            intent_core::Caller::Wire {
                principal_id: principal_id.clone(),
                host_role: intent_core::HostRole::Guest,
            },
            api.get_workspace(intent_core::WorkspaceId::from(workspace)),
        )
        .await
        .is_ok()
    }

    /// Mint the next `rev-<n>` reverse-request id.
    fn mint_id(&self) -> String {
        let n = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        format!("rev-{n}")
    }

    /// Issue a reverse request to the connected client and await its response.
    /// Fails if the connection is closed, the response channel is dropped, or
    /// the client does not reply within `timeout`.
    ///
    /// # Errors
    ///
    /// Returns [`ReverseError`] if the connection is bound to a
    /// non-administrator principal (`-32003`, nothing is sent), the connection
    /// is closed, the response channel is dropped, or the client does not
    /// reply within `timeout`.
    ///
    /// # Panics
    ///
    /// Panics if the pending-request mutex is poisoned (a prior panic while holding the lock).
    pub async fn request(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, ReverseError> {
        if !self.administrator && !self.member_may_receive(method, &params).await {
            return Err(ReverseError {
                timed_out: false,
                data: None,
                code: i64::from(crate::catalog::FORBIDDEN_ERROR_CODE),
                message: format!(
                    "{}: reverse RPC {method} is outside this connection's authority",
                    crate::catalog::FORBIDDEN_ERROR_MESSAGE
                ),
            });
        }
        let id = self.mint_id();
        let (tx, mut rx) = oneshot::channel();
        {
            let mut state = self.pending.lock().expect("reverse pending poisoned");
            if state.closed {
                return Err(ReverseError {
                    timed_out: false,
                    data: None,
                    code: 0,
                    message: "client connection closed".to_string(),
                });
            }
            state.requests.insert(id.clone(), tx);
        }
        let _registration = PendingRequest {
            pending: &self.pending,
            id: &id,
        };

        let frame = serde_json::to_string(&json!({
            "jsonrpc": "2.0", "id": id, "method": method, "params": params,
        }))
        .unwrap_or_default();
        match tokio::time::timeout(timeout, async {
            tokio::select! {
                result = &mut rx => return result.unwrap_or_else(|_| Err(ReverseError {
                timed_out: false,
                data: None,
                    code: 0,
                    message: "client connection closed".to_string(),
                })),
                result = self.out_tx.send(frame.into()) => result.map_err(|_| ReverseError {
                timed_out: false,
                data: None,
                    code: 0,
                    message: "client connection closed".to_string(),
                })?,
            }
            rx.await.map_err(|_| ReverseError {
                timed_out: false,
                data: None,
                code: 0,
                message: "reverse response channel dropped".to_string(),
            })?
        })
        .await
        {
            Ok(result) => result,
            Err(_) => Err(ReverseError {
                timed_out: true,
                data: None,
                code: 0,
                message: format!("reverse request timed out: {method}"),
            }),
        }
    }

    /// Try to route an inbound frame as a response to a pending reverse request.
    /// Returns `true` when the frame was a reverse reply (a string `rev-*` id,
    /// no `method`) addressed to one of our pending requests and was delivered;
    /// otherwise `false`, so the caller continues normal classification.
    pub(crate) fn route_response(&self, value: &Value) -> bool {
        let Some(obj) = value.as_object() else {
            return false;
        };
        if obj.contains_key("method") {
            return false;
        }
        let Some(id) = obj.get("id").and_then(Value::as_str) else {
            return false;
        };
        let sender = self
            .pending
            .lock()
            .expect("reverse pending poisoned")
            .requests
            .remove(id);
        let Some(sender) = sender else {
            return false;
        };
        if let Some(err) = obj.get("error") {
            let _ = sender.send(Err(ReverseError {
                timed_out: false,
                data: err.get("data").cloned(),
                code: err.get("code").and_then(Value::as_i64).unwrap_or(0),
                message: err
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
            }));
        } else {
            let _ = sender.send(Ok(obj.get("result").cloned().unwrap_or(Value::Null)));
        }
        true
    }

    /// Fail all accepted requests when the owning client connection closes.
    /// This also wakes requests whose frames already left the outbound queue.
    pub(crate) fn close(&self) {
        let pending = {
            let mut state = self.pending.lock().expect("reverse pending poisoned");
            state.closed = true;
            std::mem::take(&mut state.requests)
        };
        for (_, sender) in pending {
            let _ = sender.send(Err(ReverseError {
                timed_out: false,
                data: None,
                code: 0,
                message: "client connection closed".to_string(),
            }));
        }
    }
}

pub mod cluster;
pub mod primary;
pub use cluster::{
    ClusterReverseBridge, LocalDesktopEntry, RemoteDesktopEntry, RemoteReverseError,
};
pub use primary::{
    BindingReservation, ClaimedHello, ClientPresence, ClientTransition, HelloBinding, HelloClaim,
    LiveClient, PrimaryReverseGuard, PrimaryReverseRegistry, ResolvedClient, ReverseClientIdentity,
    ReverseTransport, CLIENT_CONNECTED, CLIENT_DISCONNECTED,
};

#[cfg(test)]
mod tests;
