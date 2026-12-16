//! Method routing on a replica (stage D): a tenant served by a process that
//! does not hold its lease runs only the methods `replica_gate` decides are
//! `Local`, and refuses every other one, router and fast path alike, with
//! `-32003` `owner-required` before any handler runs.
//!
//! A stub `WorkspaceApi` says it is a replica and records every handler a
//! frame reaches. Every other trait method keeps its default, which fails
//! with `-32603`, so a refused frame that slipped through would answer
//! something other than `owner-required`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::caller::WireCredential;
use intent_core::{BoxFuture, Caller, HostRole, PrincipalId, Result, WorkspaceApi};
use serde_json::{json, Map, Value};

use super::*;
use crate::replica_gate::{self, ReplicaDecision};

const HOLDER: &str = "orch-a";

#[derive(Default)]
struct ReplicaStub {
    /// The lease holder the stub's watcher "last read".
    holder: Mutex<Option<String>>,
    /// Every handler a frame reached, with whether it ran inside a
    /// request-write scope.
    reached: Mutex<Vec<(String, bool)>>,
    /// The credentials that still resolve (`(principal, token hash)`).
    live_credentials: Mutex<Vec<(PrincipalId, String)>>,
    /// Credential checks made.
    credential_checks: Mutex<u32>,
    /// The principals' host role as the store has it now (`None`: as
    /// admitted).
    role_now: Mutex<Option<HostRole>>,
    /// Off a replica: the same stub as an owner.
    owner: bool,
}

impl ReplicaStub {
    fn reach(&self, what: &str) {
        self.reached
            .lock()
            .unwrap()
            .push((what.to_owned(), intent_core::request_scope::is_set()));
    }

    fn reached(&self) -> Vec<(String, bool)> {
        self.reached.lock().unwrap().clone()
    }
}

impl WorkspaceApi for ReplicaStub {
    fn is_replica(&self) -> bool {
        !self.owner
    }

    fn replica_lease_holder(&self) -> Option<String> {
        if self.owner {
            return None;
        }
        self.holder.lock().unwrap().clone()
    }

    fn replica_scope(&self) -> Option<intent_core::request_scope::ScopeLog> {
        (!self.owner).then(intent_core::request_scope::ScopeLog::default)
    }

    fn replica_credential_current(
        &self,
        principal_id: PrincipalId,
        token_hash: String,
        admitted_role: HostRole,
    ) -> BoxFuture<'_, Result<bool>> {
        *self.credential_checks.lock().unwrap() += 1;
        let live = self
            .live_credentials
            .lock()
            .unwrap()
            .iter()
            .any(|(p, h)| *p == principal_id && *h == token_hash);
        let same_role = self
            .role_now
            .lock()
            .unwrap()
            .is_none_or(|now| now == admitted_role);
        Box::pin(async move { Ok(live && same_role) })
    }

    fn home_route<'a>(
        &'a self,
        method: &'a str,
        _params: &'a Map<String, Value>,
    ) -> BoxFuture<'a, Option<std::result::Result<Value, intent_core::node_link::HomeCallFailure>>>
    {
        self.reach(&format!("home_route {method}"));
        Box::pin(async { None })
    }

    fn update_workspace(
        &self,
        _: intent_core::WorkspaceId,
        _: intent_core::WorkspaceUpdate,
    ) -> BoxFuture<'_, Result<intent_core::Workspace>> {
        self.reach("workspace.update");
        Box::pin(async { Err(intent_core::Error::NotFound("stub".into())) })
    }

    fn archive_workspace(
        &self,
        _: intent_core::WorkspaceId,
        _: Option<intent_core::AgentId>,
    ) -> BoxFuture<'_, Result<intent_core::Workspace>> {
        self.reach("workspace.archive");
        Box::pin(async { Err(intent_core::Error::NotFound("stub".into())) })
    }

    fn ensure_client(&self, _: intent_core::ClientId) -> BoxFuture<'_, Result<()>> {
        self.reach("ensure_client");
        Box::pin(async { Ok(()) })
    }

    fn draft_set(
        &self,
        _: intent_core::WorkspaceId,
        _: intent_core::AgentId,
        _: intent_core::ClientId,
        _: String,
        _: Option<Value>,
    ) -> BoxFuture<'_, Result<Option<String>>> {
        self.reach("drafts.set");
        Box::pin(async { Ok(Some("2026-12-03T00:00:00Z".into())) })
    }

    fn draft_clear(
        &self,
        _: intent_core::WorkspaceId,
        _: intent_core::AgentId,
        _: intent_core::ClientId,
    ) -> BoxFuture<'_, Result<()>> {
        self.reach("drafts.clear");
        Box::pin(async { Ok(()) })
    }

    fn app_session_attach(
        &self,
        _: String,
    ) -> BoxFuture<'_, Result<intent_core::apps::AppAttachment>> {
        self.reach("app.session.attach");
        Box::pin(async { Err(intent_core::Error::NotFound("stub".into())) })
    }

    fn presence_update(
        &self,
        _connection_id: String,
        _params: Value,
    ) -> BoxFuture<'_, Result<Value>> {
        self.reach("presence.update");
        Box::pin(async { Ok(json!({})) })
    }
}

struct Conn {
    api: Arc<dyn WorkspaceApi>,
    stub: Arc<ReplicaStub>,
    bus: EventBus,
    tx: OutboundSender,
    rx: OutboundReceiver,
    reverse: ReverseChannel,
    guard: crate::reverse::PrimaryReverseGuard,
    _primary: Arc<crate::reverse::PrimaryReverseRegistry>,
    limiter: RpcLimiter,
    subs: ConnSubs,
    client: Option<intent_core::ClientId>,
    caller: Caller,
    credential: Option<WireCredential>,
    next_id: u64,
    _dir: tempfile::TempDir,
}

impl Conn {
    async fn new(stub: ReplicaStub, role: HostRole) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("store.db"))
            .await
            .unwrap();
        let stub = Arc::new(stub);
        let api: Arc<dyn WorkspaceApi> = stub.clone();
        let (tx, rx) = outbound_channel();
        let reverse = ReverseChannel::new(tx.priority_sender());
        let primary = Arc::new(crate::reverse::PrimaryReverseRegistry::new());
        let guard = primary.register(reverse.clone(), crate::reverse::ReverseTransport::Wss);
        Self {
            api,
            stub,
            bus: EventBus::new(store),
            tx,
            rx,
            reverse,
            guard,
            _primary: primary,
            limiter: RpcLimiter::unlimited(),
            subs: ConnSubs::default(),
            client: None,
            caller: Caller::Wire {
                principal_id: PrincipalId::new(),
                host_role: role,
            },
            credential: None,
            next_id: 0,
            _dir: dir,
        }
    }

    async fn replica(role: HostRole) -> Self {
        let stub = ReplicaStub::default();
        *stub.holder.lock().unwrap() = Some(HOLDER.to_owned());
        Self::new(stub, role).await
    }

    /// Feed one raw frame; whether the connection stays open.
    async fn feed(&mut self, frame: &str) -> bool {
        // The frame future must be built inside the caller scope: it
        // captures the request context when it is created.
        crate::context::with_credential_context(
            true,
            Some(self.caller.clone()),
            self.credential.clone(),
            None,
            async {
                process_frame(
                    frame,
                    &self.api,
                    &self.bus,
                    &self.tx,
                    &mut self.subs,
                    &self.reverse,
                    &self.guard,
                    None,
                    None,
                    &mut self.client,
                    true,
                    &self.limiter,
                )
                .await
            },
        )
        .await
    }

    /// Send one raw frame and return the next reply frame.
    async fn raw(&mut self, frame: &str) -> Value {
        assert!(self.feed(frame).await, "the connection stays open");
        let reply = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            self.rx.recv_priority(),
        )
        .await
        .unwrap_or_else(|_| panic!("a reply to {frame}"))
        .expect("channel open");
        serde_json::from_str(&reply).unwrap()
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        self.next_id += 1;
        let frame =
            json!({ "jsonrpc": "2.0", "id": self.next_id, "method": method, "params": params })
                .to_string();
        self.raw(&frame).await
    }
}

#[track_caller]
fn assert_owner_required(reply: &Value, method: &str, holder: Option<&str>) {
    assert_eq!(reply["error"]["code"], -32003, "{method}: {reply}");
    assert_eq!(
        reply["error"]["data"],
        json!({
            "code": "owner-required",
            "method": method,
            "leaseHolder": holder,
            "retryable": true,
        }),
        "{method}: {reply}"
    );
    let message = reply["error"]["message"].as_str().unwrap_or_default();
    assert!(
        message.starts_with(&format!("{method} runs only on the tenant's lease holder")),
        "{method}: {message}"
    );
}

fn is_owner_required(reply: &Value) -> bool {
    reply["error"]["data"]["code"] == "owner-required"
}

/// Params that make a frame classify as the method it names: the router
/// form of `agent.subscribe`/`agent.unsubscribe` carries `eventTypes` /
/// `workspaceId`, the channel form neither.
fn sweep_params(method: &str) -> Value {
    match method {
        "agent.subscribe" => json!({ "workspaceId": "ws-1", "eventTypes": ["agent:*"] }),
        "agent.unsubscribe" => json!({ "workspaceId": "ws-1", "subscriptionId": "s" }),
        _ => json!({ "workspaceId": "ws-1", "agentId": "a-1", "text": "t" }),
    }
}

/// Every client-callable method the decision table refuses answers
/// `owner-required` at the connection, naming the lease holder, and reaches
/// no handler; every method it serves gets past the gate.
#[tokio::test]
async fn every_refused_method_is_owner_required_before_any_handler() {
    let mut conn = Conn::replica(HostRole::Owner).await;
    let mut refused = 0;
    for method in crate::catalog::tests::client_callable_universe() {
        // Stops this test process's daemon; it has its own test below.
        if method == "system.shutdown" {
            continue;
        }
        let params = sweep_params(&method);
        let before = conn.stub.reached().len();
        let reply = conn.call(&method, params.clone()).await;
        let decision = replica_gate::call_decision(&method, params.as_object().unwrap(), false);
        match decision {
            ReplicaDecision::Refuse | ReplicaDecision::Forward => {
                assert_owner_required(&reply, &method, Some(HOLDER));
                let reached = conn.stub.reached();
                assert_eq!(
                    &reached[before..],
                    &[] as &[(String, bool)],
                    "{method}: a refused call reached a handler"
                );
                refused += 1;
            }
            ReplicaDecision::Local | ReplicaDecision::LocalUnscoped => {
                assert!(!is_owner_required(&reply), "{method}: served: {reply}");
            }
        }
    }
    assert!(refused > 300, "the sweep covered the catalog ({refused})");
    // The channel form of `agent.subscribe` is refused too (its snapshot is
    // the owner's live agent list); the channel unsubscribe is local.
    let reply = conn
        .call("agent.subscribe", json!({ "workspaceId": "ws-1" }))
        .await;
    assert_owner_required(&reply, "agent.subscribe", Some(HOLDER));
    let reply = conn
        .call("agent.unsubscribe", json!({ "subscriptionId": "s" }))
        .await;
    assert!(!is_owner_required(&reply), "{reply}");
}

/// A refusal names the lease holder the replica's watcher last read, and
/// `null` while no live lease exists.
#[tokio::test]
async fn refusals_name_the_current_lease_holder() {
    let mut conn = Conn::replica(HostRole::Owner).await;
    let reply = conn.call("host.exec", json!({ "command": "true" })).await;
    assert_owner_required(&reply, "host.exec", Some(HOLDER));
    *conn.stub.holder.lock().unwrap() = None;
    let reply = conn
        .call("browser.listTabs", json!({ "workspaceId": "ws-1" }))
        .await;
    assert_owner_required(&reply, "browser.listTabs", None);
    *conn.stub.holder.lock().unwrap() = Some("orch-c".into());
    let reply = conn.call("settings.update", json!({ "changes": {} })).await;
    assert_owner_required(&reply, "settings.update", Some("orch-c"));
}

/// The collaborator allowlist runs first: a guest calling a method outside
/// it gets the connection-level `-32003` without `data`; a method a guest
/// may call but the replica does not serve is `owner-required`.
#[tokio::test]
async fn a_guest_gets_the_allowlist_refusal_first() {
    let mut conn = Conn::replica(HostRole::Guest).await;
    let reply = conn.call("host.exec", json!({ "command": "true" })).await;
    assert_eq!(reply["error"]["code"], -32003, "{reply}");
    assert!(reply["error"].get("data").is_none(), "{reply}");
    let reply = conn
        .call(
            "agent.sendMessage",
            json!({ "workspaceId": "ws-1", "agentId": "a", "message": "hi" }),
        )
        .await;
    assert_owner_required(&reply, "agent.sendMessage", Some(HOLDER));
}

/// A refused notification gets no reply and leaves the connection open.
#[tokio::test]
async fn a_refused_notification_gets_no_reply() {
    let mut conn = Conn::replica(HostRole::Owner).await;
    let open = conn
        .feed(r#"{"jsonrpc":"2.0","method":"workspace.archive","params":{"workspaceId":"w"}}"#)
        .await;
    assert!(open);
    assert!(conn.rx.priority.try_recv().is_err(), "no reply");
    assert!(conn.stub.reached().is_empty());
}

/// `app.session.attach` is answered before the other gates; on a replica
/// it is refused there too (a replica has no app sessions).
#[tokio::test]
async fn app_session_attach_is_refused_on_a_replica() {
    let mut conn = Conn::replica(HostRole::Owner).await;
    let reply = conn
        .call("app.session.attach", json!({ "token": "tok-1" }))
        .await;
    assert_owner_required(&reply, "app.session.attach", Some(HOLDER));
    assert!(conn.stub.reached().is_empty());
    assert!(conn.subs.app.bound().is_none());
}

/// The router refuses before the retired-workspace gate and home routing:
/// a home-routed method on a replica never reaches `home_route`, and a
/// `workspace.update` carrying an owner field is refused while a
/// request-safe one runs, inside the replica's scope.
#[tokio::test]
async fn the_router_refuses_before_home_routing() {
    let stub = Arc::new(ReplicaStub::default());
    *stub.holder.lock().unwrap() = Some(HOLDER.into());
    let call = |method: &str, params: Value| {
        let stub = stub.clone();
        let msg =
            json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }).to_string();
        async move {
            let reply = crate::router::handle_message(stub.as_ref(), &msg)
                .await
                .expect("a reply");
            serde_json::from_str::<Value>(&reply).unwrap()
        }
    };
    for (method, params) in [
        (
            "file.read",
            json!({ "workspaceId": "w", "path": "README.md" }),
        ),
        ("git.status", json!({ "workspaceId": "w" })),
        ("workspace.archive", json!({ "workspaceId": "w" })),
        (
            "workspace.update",
            json!({ "workspaceId": "w", "archived": true }),
        ),
        ("app.storage.set", json!({ "key": "k", "value": 1 })),
        ("workspace.get", json!({ "workspaceId": "w" })),
    ] {
        let reply = call(method, params).await;
        assert_owner_required(&reply, method, Some(HOLDER));
    }
    assert!(
        stub.reached().is_empty(),
        "nothing reached a handler or home routing: {:?}",
        stub.reached()
    );

    let reply = call(
        "workspace.update",
        json!({ "workspaceId": "w", "title": "t" }),
    )
    .await;
    assert!(!is_owner_required(&reply), "{reply}");
    assert_eq!(
        stub.reached(),
        [
            ("home_route workspace.update".to_owned(), true),
            ("workspace.update".to_owned(), true),
        ]
    );
}

/// Off a replica nothing changes: the same calls reach their handlers.
#[tokio::test]
async fn an_owner_refuses_nothing() {
    let mut conn = Conn::new(
        ReplicaStub {
            owner: true,
            ..ReplicaStub::default()
        },
        HostRole::Owner,
    )
    .await;
    let reply = conn
        .call("workspace.archive", json!({ "workspaceId": "w" }))
        .await;
    assert!(!is_owner_required(&reply), "{reply}");
    assert!(conn
        .stub
        .reached()
        .iter()
        .any(|(what, _)| what == "workspace.archive"));
    assert_eq!(*conn.stub.credential_checks.lock().unwrap(), 0);
}

/// `drafts.set` and `drafts.clear` run on a replica, inside its request
/// scope (their placeholder client row included); `presence.update` runs
/// outside it (presence is this process's, by decision).
#[tokio::test]
async fn local_fast_paths_run_in_the_replica_scope() {
    let mut conn = Conn::replica(HostRole::Owner).await;
    let reply = conn
        .call(
            "drafts.set",
            json!({ "workspaceId": "w", "agentId": "a", "text": "draft" }),
        )
        .await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    let reply = conn
        .call(
            "drafts.clear",
            json!({ "workspaceId": "w", "agentId": "a" }),
        )
        .await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    let reply = conn
        .call("presence.update", json!({ "workspaceId": "w" }))
        .await;
    assert!(!is_owner_required(&reply), "{reply}");
    assert_eq!(
        conn.stub.reached(),
        [
            ("ensure_client".to_owned(), true),
            ("drafts.set".to_owned(), true),
            ("drafts.clear".to_owned(), true),
            ("presence.update".to_owned(), false),
        ]
    );
}

/// A per-principal connection on a replica is checked on every frame: once
/// its credential no longer resolves (revoked), the frame runs nothing and the connection closes, as
/// the owner's revocation feed closes it in the owner's process.
#[tokio::test]
async fn a_revoked_credential_closes_the_replica_connection() {
    let mut conn = Conn::replica(HostRole::Member).await;
    let principal = conn.caller.principal_id().unwrap().clone();
    conn.credential = Some(WireCredential::Principal {
        principal_id: principal.clone(),
        token_hash: "h1".into(),
    });
    conn.stub
        .live_credentials
        .lock()
        .unwrap()
        .push((principal, "h1".into()));
    let reply = conn
        .call(
            "drafts.set",
            json!({ "workspaceId": "w", "agentId": "a", "text": "draft" }),
        )
        .await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    assert_eq!(*conn.stub.credential_checks.lock().unwrap(), 1);

    conn.stub.live_credentials.lock().unwrap().clear();
    let before = conn.stub.reached().len();
    let open = conn
        .feed(r#"{"jsonrpc":"2.0","id":9,"method":"drafts.clear","params":{"workspaceId":"w","agentId":"a"}}"#)
        .await;
    assert!(!open, "the connection closes");
    assert_eq!(conn.stub.reached().len(), before, "the frame ran nothing");
    assert!(conn.rx.priority.try_recv().is_err(), "no reply");
}

/// Local sockets carry no wire credential: nothing is checked for them.
#[tokio::test]
async fn connections_without_a_wire_credential_are_not_checked() {
    let mut conn = Conn::replica(HostRole::Owner).await;
    let reply = conn
        .call(
            "drafts.clear",
            json!({ "workspaceId": "w", "agentId": "a" }),
        )
        .await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    assert_eq!(*conn.stub.credential_checks.lock().unwrap(), 0);
}

/// A legacy-token authority whose token may have been rotated elsewhere.
struct Rotatable(Arc<std::sync::atomic::AtomicBool>);

impl intent_core::caller::LegacyCredentialAuthority for Rotatable {
    fn authorize(&self) -> BoxFuture<'_, Result<intent_core::caller::CredentialLease>> {
        let rotated = self.0.load(std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            if rotated {
                Err(intent_core::Error::Forbidden("rotated".into()))
            } else {
                Ok(Box::new(()) as intent_core::caller::CredentialLease)
            }
        })
    }
}

/// An administrator connection admitted with the legacy token is closed on
/// its next frame once the token was rotated (in the owner's process, whose
/// rotation watch a replica does not share).
#[tokio::test]
async fn a_rotated_admin_token_closes_the_replica_connection() {
    let mut conn = Conn::replica(HostRole::Owner).await;
    let rotated = Arc::new(std::sync::atomic::AtomicBool::new(false));
    conn.credential = Some(WireCredential::Legacy {
        principal_id: conn.caller.principal_id().unwrap().clone(),
        authority: Arc::new(Rotatable(rotated.clone())),
    });
    let reply = conn
        .call(
            "drafts.clear",
            json!({ "workspaceId": "w", "agentId": "a" }),
        )
        .await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    rotated.store(true, std::sync::atomic::Ordering::SeqCst);
    let before = conn.stub.reached().len();
    let open = conn
        .feed(r#"{"jsonrpc":"2.0","id":9,"method":"drafts.clear","params":{"workspaceId":"w","agentId":"a"}}"#)
        .await;
    assert!(!open, "the connection closes");
    assert_eq!(conn.stub.reached().len(), before, "the frame ran nothing");
}

/// A member removed from the host (its credential still active) is closed
/// on its next frame: its host role is no longer the one it was admitted
/// with, as the owner's revocation feed closes it on removal.
#[tokio::test]
async fn a_removed_member_is_closed_on_its_next_frame() {
    let mut conn = Conn::replica(HostRole::Member).await;
    let principal = conn.caller.principal_id().unwrap().clone();
    conn.credential = Some(WireCredential::Principal {
        principal_id: principal.clone(),
        token_hash: "h1".into(),
    });
    conn.stub
        .live_credentials
        .lock()
        .unwrap()
        .push((principal, "h1".into()));
    let reply = conn
        .call(
            "drafts.clear",
            json!({ "workspaceId": "w", "agentId": "a" }),
        )
        .await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    *conn.stub.role_now.lock().unwrap() = Some(HostRole::Guest);
    let open = conn
        .feed(r#"{"jsonrpc":"2.0","id":9,"method":"drafts.clear","params":{"workspaceId":"w","agentId":"a"}}"#)
        .await;
    assert!(!open, "the connection closes");
}
