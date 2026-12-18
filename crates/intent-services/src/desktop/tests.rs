use super::*;
use crate::tests::{workspace, TempDb};
use crate::{EventBus, SubscriptionFilter};
use intent_core::{
    AgentReverseDispatch, BoxFuture, ClientId, ReverseDispatchError, ReverseTarget, WorkspaceApi,
};

mod lifecycle_diagnostics;
mod workspace_lifecycle;

struct Executor {
    connection: Mutex<DesktopConnection>,
    extra_connections: Mutex<Vec<DesktopConnection>>,
    calls: Mutex<Vec<Value>>,
    fail: Mutex<Option<String>>,
    failure: Mutex<Option<DesktopError>>,
    hold_start: std::sync::atomic::AtomicBool,
    start_pause: Arc<intentd_test_support::PausePoint>,
    hold_end: std::sync::atomic::AtomicBool,
    end_pause: Arc<intentd_test_support::PausePoint>,
    result: Mutex<Option<Value>>,
    prepare_capabilities: Mutex<Option<Value>>,
}
impl AgentReverseDispatch for Executor {
    fn desktop_candidates(&self, principal: &PrincipalId) -> Vec<DesktopConnection> {
        std::iter::once(self.connection.lock().unwrap().clone())
            .chain(self.extra_connections.lock().unwrap().clone())
            .filter(|c| &c.principal_id == principal)
            .collect()
    }
    fn is_connected(&self) -> bool {
        true
    }
    fn dispatch<'a>(
        &'a self,
        _method: &'a str,
        _params: Value,
        _target: ReverseTarget,
    ) -> BoxFuture<'a, Result<Value, ReverseDispatchError>> {
        Box::pin(async { panic!("desktop must not use generic reverse dispatch") })
    }
    fn desktop_resolve(
        &self,
        target: &ReverseTarget,
        principal: &PrincipalId,
    ) -> DesktopResult<DesktopConnection> {
        let connection = match target {
            ReverseTarget::Default | ReverseTarget::Preferred(_) => {
                self.connection.lock().unwrap().clone()
            }
            ReverseTarget::Client(client) | ReverseTarget::Pinned(client) => {
                std::iter::once(self.connection.lock().unwrap().clone())
                    .chain(self.extra_connections.lock().unwrap().clone())
                    .find(|c| &c.client_id == client)
                    .ok_or_else(|| error("desktop-offline", "Missing client"))?
            }
        };
        if &connection.principal_id != principal {
            return Err(error("forbidden", "Foreign principal"));
        }
        Ok(connection)
    }
    fn desktop_dispatch(
        &self,
        connection: DesktopConnection,
        params: Value,
    ) -> BoxFuture<'_, DesktopResult<Value>> {
        Box::pin(async move {
            if connection != *self.connection.lock().unwrap()
                && !self.extra_connections.lock().unwrap().contains(&connection)
            {
                return Err(error("desktop-offline", "Connection changed"));
            }
            self.calls.lock().unwrap().push(params.clone());
            if params["operation"] == "startControl"
                && self.hold_start.load(std::sync::atomic::Ordering::Relaxed)
            {
                self.start_pause.pause().await;
            }
            if self.fail.lock().unwrap().as_deref() == params["operation"].as_str() {
                return Err(self
                    .failure
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(|| error("desktop-execution-failed", "Native failure")));
            }
            if params["operation"] == "endControl"
                && self.hold_end.load(std::sync::atomic::Ordering::Relaxed)
            {
                self.end_pause.pause().await;
            }
            Ok(match params["operation"].as_str().unwrap() {
                "prepare" => {
                    let mut reply = json!({"computerId":if connection.client_id.as_str()=="primary" {"physical"} else {"second-physical"},"computerName":connection.client_id,"platform":"macos"});
                    let caps = self.prepare_capabilities.lock().unwrap().clone();
                    if let Some(caps) = caps {
                        reply["capabilities"] = caps;
                    }
                    reply
                }
                "startControl" => {
                    json!({"ready":true,"sessionId":params["sessionId"],"computerId":params["computerId"]})
                }
                "renew" => json!({"renewed":true,"sessionId":params["sessionId"]}),
                "endControl" => json!({"ended":true,"sessionId":params["sessionId"]}),
                "prepareCommand" => {
                    json!({"commandId":params["commandId"],"sequence":params["sequence"],"deadlineId":"ticket","expiresInMs":10000})
                }
                "execute" | "executeCommand" => {
                    json!({"commandId":params["commandId"],"sequence":params["sequence"],"result":self.result.lock().unwrap().clone().unwrap_or(json!({"ok":true}))})
                }
                other => panic!("unexpected operation {other}"),
            })
        })
    }
}
pub(crate) struct Harness {
    _tmp: TempDb,
    _dirs: Vec<tempfile::TempDir>,
    pub(crate) services: Services,
    pub(crate) workspace: WorkspaceId,
    pub(crate) agent: AgentId,
    executor: Arc<Executor>,
    owner: Caller,
}
impl Harness {
    pub(crate) async fn new() -> Self {
        Self::build(false).await
    }
    /// A harness whose workspace is a real daemon-owned git worktree, so
    /// `workspace.retire` can run its full teardown.
    pub(crate) async fn with_worktree() -> Self {
        Self::build(true).await
    }
    async fn build(worktree: bool) -> Self {
        let tmp = TempDb::new();
        let store = intent_store::Store::open(&tmp.path).await.unwrap();
        let mut dirs = Vec::new();
        let ws = if worktree {
            let repo_dir = crate::tests::test_tempdir("intentd-desktop-repo-");
            let repo = git2::Repository::init(repo_dir.path()).unwrap();
            {
                let mut cfg = repo.config().unwrap();
                cfg.set_str("user.name", "Tester").unwrap();
                cfg.set_str("user.email", "t@e.dev").unwrap();
            }
            std::fs::write(repo_dir.path().join("README.md"), "init\n").unwrap();
            let mut index = repo.index().unwrap();
            index
                .add_all(["*"].iter(), git2::IndexAddOption::DEFAULT, None)
                .unwrap();
            index.write().unwrap();
            let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
            let sig = git2::Signature::now("Tester", "t@e.dev").unwrap();
            repo.commit(Some("HEAD"), &sig, &sig, "chore: init", &tree, &[])
                .unwrap();
            let root_dir = crate::tests::test_tempdir("intentd-desktop-root-");
            let creator = Caller::Wire {
                principal_id: store.get_primary_principal().await.unwrap().id,
                host_role: intent_core::HostRole::Owner,
            };
            let created = intent_core::with_caller(
                creator,
                Services::new_isolated(store.clone())
                    .with_workspaces_root(root_dir.path().to_path_buf())
                    .create_workspace(
                        intent_core::WorkspaceCreate {
                            repository_path: Some(repo_dir.path().to_string_lossy().to_string()),
                            ..Default::default()
                        },
                        None,
                    ),
            )
            .await
            .unwrap()
            .workspace;
            dirs.push(repo_dir);
            dirs.push(root_dir);
            created.id
        } else {
            let ws = WorkspaceId::new();
            store.insert_workspace(&workspace(&ws)).await.unwrap();
            ws
        };
        store
            .set_workspace_browser_client(&ws, Some(&ClientId::from("primary")))
            .await
            .unwrap();
        let principal = store.get_primary_principal().await.unwrap().id;
        let owner = Caller::Wire {
            principal_id: principal.clone(),
            host_role: intent_core::HostRole::Owner,
        };
        let executor = Arc::new(Executor {
            connection: Mutex::new(DesktopConnection {
                client_id: ClientId::from("primary"),
                principal_id: principal,
                connection_epoch: "epoch".into(),
            }),
            calls: Mutex::new(vec![]),
            extra_connections: Mutex::new(vec![]),
            fail: Mutex::new(None),
            failure: Mutex::new(None),
            hold_start: std::sync::atomic::AtomicBool::default(),
            start_pause: intentd_test_support::PausePoint::new("desktop startControl"),
            hold_end: std::sync::atomic::AtomicBool::default(),
            end_pause: intentd_test_support::PausePoint::new("desktop endControl"),
            result: Mutex::new(None),
            prepare_capabilities: Mutex::new(None),
        });
        let settings =
            Arc::new(crate::SettingsRegistry::load(tmp.path.with_extension("toml")).unwrap());
        settings
            .apply(&[
                ("model.defaultProvider".into(), json!("auggie")),
                ("providers.paths".into(), json!({"auggie":"/bin/sh"})),
            ])
            .unwrap();
        let mut services = crate::test_support::fake_runtime::FakeRuntime::install(
            Services::new_isolated(store.clone()),
        );
        if let Some(root) = dirs.get(1) {
            services = services.with_workspaces_root(root.path().to_path_buf());
        }
        let services = services
            .with_event_bus(EventBus::new(store))
            .with_settings_registry(settings)
            .with_reverse_dispatch(executor.clone());
        let created = intent_core::with_caller(
            owner.clone(),
            services.agent_create(
                ws.clone(),
                Some("Desktop agent".into()),
                None,
                None,
                None,
                None,
                intent_core::AgentCreateExtra::default(),
            ),
        )
        .await
        .unwrap();
        let agent = AgentId::from(created["agent"]["id"].as_str().expect("created agent ID"));
        Self {
            _tmp: tmp,
            _dirs: dirs,
            services,
            workspace: ws,
            agent,
            executor,
            owner,
        }
    }
    pub(crate) async fn agent(&self, method: &str, args: Value) -> DesktopResult<Value> {
        intent_core::with_caller(
            Caller::Agent {
                agent_id: self.agent.clone(),
            },
            self.services
                .desktop_agent_op(self.workspace.clone(), method.into(), args),
        )
        .await
    }
    pub(crate) async fn client(&self, method: &str, mut args: Value) -> DesktopResult<Value> {
        args["workspaceId"] = self.workspace.0.clone().into();
        let connection = self.executor.connection.lock().unwrap().clone();
        intent_core::with_caller(
            self.owner.clone(),
            self.services
                .desktop_client_op(method.into(), args, connection),
        )
        .await
    }
    pub(crate) async fn remember(&self) {
        self.client(
            "setPermission",
            json!({"agentId":self.agent,"computerId":"physical","allowed":true}),
        )
        .await
        .unwrap();
    }
}
#[tokio::test]
async fn repeated_pending_start_withdrawal_and_stale_approval() {
    let h = Harness::new().await;
    let first = h.agent("startControl", json!({})).await.unwrap();
    assert_eq!(first["status"], "pending_permission");
    assert_eq!(first["message"], PENDING_HINT);
    assert_eq!(h.agent("startControl", json!({})).await.unwrap(), first);
    assert_eq!(
        h.agent("endControl", json!({})).await.unwrap(),
        json!({"ended":false,"withdrawn":true})
    );
    assert_eq!(
        h.client(
            "respondPermission",
            json!({"requestId":first["requestId"],"decision":"allow_future"})
        )
        .await
        .unwrap_err()
        .code,
        "desktop-stale-request"
    );
    assert_eq!(
        h.agent("endControl", json!({})).await.unwrap(),
        json!({"ended":false,"withdrawn":false})
    );
    assert!(!h
        .executor
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|c| c["operation"] == "startControl"));
}
#[tokio::test]
async fn remembered_start_repeated_start_action_tickets_and_end_results() {
    let h = Harness::new().await;
    h.remember().await;
    let started = h.agent("startControl", json!({})).await.unwrap();
    assert_eq!(started["alreadyGranted"], false);
    assert_eq!(started["hint"], RELEASE_HINT);
    let repeated = h.agent("startControl", json!({})).await.unwrap();
    assert_eq!(repeated["alreadyGranted"], true);
    assert_eq!(repeated["message"], "Control is already granted");
    assert_eq!(repeated["sessionId"], started["sessionId"]);
    assert_eq!(
        h.agent("type", json!({"text":"こんにちは"})).await.unwrap(),
        json!({"ok":true})
    );
    let calls = h.executor.calls.lock().unwrap().clone();
    let prepare = calls
        .iter()
        .find(|c| c["operation"] == "prepareCommand")
        .unwrap();
    let execute = calls.iter().find(|c| c["operation"] == "execute").unwrap();
    assert_eq!(
        prepare["action"],
        json!({"kind":"type","text":"こんにちは"})
    );
    assert!(execute.get("action").is_none());
    assert_eq!(execute["deadlineId"], "ticket");
    assert_eq!(
        calls
            .iter()
            .filter(|c| c["operation"] == "startControl")
            .count(),
        1
    );
    assert_eq!(
        h.agent("endControl", json!({})).await.unwrap(),
        json!({"ended":true,"withdrawn":false})
    );
    assert_eq!(
        h.agent("type", json!({"text":"no"}))
            .await
            .unwrap_err()
            .code,
        "desktop-not-active"
    );
    assert_eq!(h.services.desktop.state(&h.agent), DesktopState::Inactive);
    assert_eq!(
        h.agent("endControl", json!({})).await.unwrap(),
        json!({"ended":false,"withdrawn":false})
    );
}
#[tokio::test]
async fn fresh_approval_activates_then_queues_correlated_wake_once() {
    let h = Harness::new().await;
    sqlx::query("UPDATE agent_session SET harness_features=json_set(harness_features,'$.stateSnapshot',json('false'),'$.structuredQuestions',json('false')) WHERE id=?").bind(h.agent.as_str()).execute(h.services.store.write_pool()).await.unwrap();
    let mut events = h
        .services
        .event_bus
        .as_ref()
        .unwrap()
        .subscribe(SubscriptionFilter {
            workspace_id: Some(h.workspace.0.clone()),
            event_types: vec![DESKTOP_PERMISSION_RESOLVED.into()],
            ..Default::default()
        });
    let pending = h.agent("startControl", json!({})).await.unwrap();
    assert_eq!(
        h.client(
            "respondPermission",
            json!({"requestId":pending["requestId"],"decision":"allow_once"})
        )
        .await
        .unwrap(),
        json!({"accepted":true,"requestId":pending["requestId"]})
    );
    let batch = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        events.recv(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(batch[0].data["outcome"], "granted");
    assert_eq!(batch[0].data["state"]["hint"], RELEASE_HINT);
    h.services.desktop_flush_outbox().await;
    let messages:Vec<String>=sqlx::query_scalar("SELECT metadata FROM agent_message WHERE agent_id=? AND json_extract(metadata,'$.requestId')=?").bind(h.agent.as_str()).bind(pending["requestId"].as_str().unwrap()).fetch_all(h.services.store.read_pool()).await.unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(
        serde_json::from_str::<Value>(&messages[0]).unwrap()["message"],
        RELEASE_HINT
    );
    assert!(h
        .services
        .agent_state_snapshot_line(&h.agent)
        .await
        .is_none());
    let snapshot = intent_core::with_caller(
        Caller::Agent {
            agent_id: h.agent.clone(),
        },
        h.services
            .agent_snapshot_op(h.workspace.clone(), h.agent.clone()),
    )
    .await
    .unwrap();
    assert_eq!(snapshot["desktopControl"]["hint"], RELEASE_HINT);
    h.services.desktop_flush_outbox().await;
    let count:i64=sqlx::query_scalar("SELECT COUNT(*) FROM agent_message WHERE agent_id=? AND json_extract(metadata,'$.requestId')=?").bind(h.agent.as_str()).bind(pending["requestId"].as_str().unwrap()).fetch_one(h.services.store.read_pool()).await.unwrap();
    assert_eq!(count, 1);
    assert_eq!(
        h.client(
            "respondPermission",
            json!({"requestId":pending["requestId"],"decision":"allow_future"})
        )
        .await
        .unwrap_err()
        .code,
        "desktop-stale-request"
    );
    h.agent("endControl", json!({})).await.unwrap();
}
#[tokio::test]
async fn forged_agent_and_hook_calls_fail_closed() {
    let h = Harness::new().await;
    for caller in [h.owner.clone(), Caller::Daemon] {
        assert_eq!(
            intent_core::with_caller(
                caller,
                h.services
                    .desktop_agent_op(h.workspace.clone(), "startControl".into(), json!({}))
            )
            .await
            .unwrap_err()
            .code,
            "forbidden"
        );
    }
    assert_eq!(
        h.agent("startControl", json!({"agentId":"child"}))
            .await
            .unwrap_err()
            .code,
        "invalid-params"
    );
    assert_eq!(
        h.client(
            "setPermission",
            json!({"agentId":h.agent,"computerId":"other","allowed":true})
        )
        .await
        .unwrap_err()
        .code,
        "desktop-stale-request"
    );
}
#[tokio::test]
async fn teardown_failure_is_error_and_invalidates_authority() {
    let h = Harness::new().await;
    h.remember().await;
    h.agent("startControl", json!({})).await.unwrap();
    *h.executor.fail.lock().unwrap() = Some("endControl".into());
    assert_eq!(
        h.agent("endControl", json!({})).await.unwrap_err().code,
        "desktop-execution-failed"
    );
    assert_eq!(h.services.desktop.state(&h.agent), DesktopState::Inactive);
    assert!(h.agent("type", json!({"text":"forbidden"})).await.is_err());
}
#[tokio::test]
async fn offline_stop_deduplicates_and_does_not_end_successor() {
    let h = Harness::new().await;
    h.remember().await;
    let old = h.agent("startControl", json!({})).await.unwrap();
    let start = h
        .executor
        .calls
        .lock()
        .unwrap()
        .iter()
        .find(|c| c["operation"] == "startControl")
        .unwrap()
        .clone();
    h.agent("endControl", json!({})).await.unwrap();
    h.executor.connection.lock().unwrap().connection_epoch = "reconnected".into();
    let new = h.agent("startControl", json!({})).await.unwrap();
    let report = json!({"sessionId":old["sessionId"],"reason":"user_stop","stopReport":{"reportId":id(),"computerId":"physical","connectionEpoch":"epoch","stopReportToken":start["stopReportToken"]}});
    assert_eq!(
        h.client("revoke", report.clone()).await.unwrap(),
        json!({"revoked":false,"reported":true})
    );
    assert_eq!(
        h.client("revoke", report.clone()).await.unwrap(),
        json!({"revoked":false,"reported":false})
    );
    let mut duplicate = report.clone();
    duplicate["stopReport"]["reportId"] = id().into();
    assert_eq!(
        h.client("revoke", duplicate).await.unwrap(),
        json!({"revoked":false,"reported":false})
    );
    assert_eq!(
        value(&h.services.desktop.state(&h.agent))["sessionId"],
        new["sessionId"]
    );
    let mut forged = report;
    forged["stopReport"]["stopReportToken"] = "invalid".into();
    assert_eq!(
        h.client("revoke", forged).await.unwrap_err().code,
        "forbidden"
    );
    h.agent("endControl", json!({})).await.unwrap();
}
#[tokio::test]
async fn concurrent_starts_coalesce_and_permission_off_does_not_stop_active_control() {
    let h = Harness::new().await;
    let (first, second) = tokio::join!(
        h.agent("startControl", json!({})),
        h.agent("startControl", json!({}))
    );
    assert_eq!(first.unwrap(), second.unwrap());
    h.agent("endControl", json!({})).await.unwrap();
    h.remember().await;
    h.agent("startControl", json!({})).await.unwrap();
    h.client(
        "setPermission",
        json!({"agentId":h.agent,"computerId":"physical","allowed":false}),
    )
    .await
    .unwrap();
    assert!(matches!(
        h.services.desktop.state(&h.agent),
        DesktopState::Active { .. }
    ));
    h.agent("endControl", json!({})).await.unwrap();
    assert_eq!(
        h.agent("startControl", json!({})).await.unwrap()["status"],
        "pending_permission"
    );
}
#[tokio::test]
async fn snapshot_reports_live_state_and_clears_release_hint_on_connection_change() {
    let h = Harness::new().await;
    h.remember().await;
    h.agent("startControl", json!({})).await.unwrap();
    let snap = intent_core::with_caller(
        Caller::Agent {
            agent_id: h.agent.clone(),
        },
        h.services
            .agent_snapshot_op(h.workspace.clone(), h.agent.clone()),
    )
    .await
    .unwrap();
    assert_eq!(snap["desktopControl"]["hint"], RELEASE_HINT);
    h.executor.connection.lock().unwrap().connection_epoch = "replacement".into();
    let snap = intent_core::with_caller(
        Caller::Agent {
            agent_id: h.agent.clone(),
        },
        h.services
            .agent_snapshot_op(h.workspace.clone(), h.agent.clone()),
    )
    .await
    .unwrap();
    assert_eq!(snap["desktopControl"], json!({"status":"inactive"}));
    assert!(h
        .agent("click", json!({"displayId":"d","layoutId":"l","x":0,"y":0}))
        .await
        .is_err());
}
#[tokio::test]
async fn owner_change_invalidates_active_control_and_old_permission_is_not_transferred() {
    let h = Harness::new().await;
    h.remember().await;
    let active = h.agent("startControl", json!({})).await.unwrap();
    let mut events = h
        .services
        .event_bus
        .as_ref()
        .unwrap()
        .subscribe(SubscriptionFilter {
            workspace_id: Some(h.workspace.0.clone()),
            event_types: vec![DESKTOP_SESSION_CHANGED.into()],
            ..Default::default()
        });
    let mut principal = h.services.store.get_primary_principal().await.unwrap();
    principal.id = PrincipalId::new();
    principal.is_primary = false;
    h.services.store.upsert_principal(&principal).await.unwrap();
    sqlx::query("UPDATE workspace SET owner_principal_id=? WHERE id=?")
        .bind(principal.id.as_str())
        .bind(h.workspace.as_str())
        .execute(h.services.store.write_pool())
        .await
        .unwrap();
    assert_eq!(
        intent_core::with_caller(Caller::Daemon, h.services.desktop_current_state(&h.agent)).await,
        DesktopState::Inactive
    );
    // Either this snapshot or the connection watcher can win invalidation.
    // Inactive authority is immediate; the ended event follows the durable
    // journal commit. Await that observable completion before reading its reason.
    let ended = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                let batch = events.recv().await.unwrap();
                if let Some(event) = batch.into_iter().find(|event| {
                    event.data["sessionId"] == active["sessionId"]
                        && event.data["status"] == "ended"
                }) {
                    break event;
                }
            }
        },
    )
    .await
    .unwrap();
    assert_eq!(ended.data["reason"], "owner_changed");
    assert_eq!(
        h.services
            .store
            .desktop_terminal(active["sessionId"].as_str().unwrap())
            .await
            .unwrap()
            .unwrap()["reason"],
        "owner_changed"
    );
    h.executor.connection.lock().unwrap().principal_id = principal.id;
    assert_eq!(
        h.agent("startControl", json!({})).await.unwrap()["status"],
        "pending_permission"
    );
}
#[tokio::test]
async fn readiness_failure_is_a_correlated_failure_not_a_grant() {
    let h = Harness::new().await;
    let mut events = h
        .services
        .event_bus
        .as_ref()
        .unwrap()
        .subscribe(SubscriptionFilter {
            workspace_id: Some(h.workspace.0.clone()),
            event_types: vec![DESKTOP_PERMISSION_RESOLVED.into()],
            ..Default::default()
        });
    let pending = h.agent("startControl", json!({})).await.unwrap();
    *h.executor.fail.lock().unwrap() = Some("startControl".into());
    h.client(
        "respondPermission",
        json!({"requestId":pending["requestId"],"decision":"allow_once"}),
    )
    .await
    .unwrap();
    let events = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        events.recv(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(events[0].data["outcome"], "failed");
    assert_eq!(events[0].data["state"], json!({"status":"inactive"}));
    assert_eq!(events[0].data["error"]["code"], "desktop-execution-failed");
}

#[tokio::test]
async fn activation_failure_diagnostics_survive_outbox_and_conversation() {
    for execution in [Some("not_started"), None] {
        let h = Harness::new().await;
        let failure = DesktopError {
            code: "desktop-os-permission-required".into(),
            detail: "Screen Recording permission is required.".into(),
            execution: execution.map(str::to_string),
            reason: None,
        };
        *h.executor.fail.lock().unwrap() = Some("startControl".into());
        *h.executor.failure.lock().unwrap() = Some(failure.clone());
        let mut events = h
            .services
            .event_bus
            .as_ref()
            .unwrap()
            .subscribe(SubscriptionFilter {
                workspace_id: Some(h.workspace.0.clone()),
                event_types: vec![DESKTOP_PERMISSION_RESOLVED.into()],
                ..Default::default()
            });
        let pending = h.agent("startControl", json!({})).await.unwrap();
        let request = pending["requestId"].as_str().unwrap();
        let accepted = h
            .client(
                "respondPermission",
                json!({
                    "requestId":request,"decision":"allow_once"
                }),
            )
            .await
            .unwrap();
        assert_eq!(accepted, json!({"accepted":true,"requestId":request}));
        let batch = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            events.recv(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(batch[0].data["outcome"], "failed");
        assert_eq!(batch[0].data["requestId"], request);
        assert_eq!(batch[0].data["error"], value(&failure));
        let gate = h.services.desktop.gate(&h.agent);
        let _guard = gate.lock().await;
        h.services.desktop_flush_outbox().await;
        h.services.desktop_flush_outbox().await;
        let raw: String = sqlx::query_scalar(
            "SELECT json_extract(value,'$.payload') FROM settings WHERE key GLOB 'desktop.v1/outbox/*' AND json_extract(value,'$.payload.requestId')=?",
        ).bind(request).fetch_one(h.services.store.read_pool()).await.unwrap();
        let payload: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(payload["requestId"], request);
        assert_eq!(payload["outcome"], "failed");
        assert_eq!(payload["state"], json!({"status":"inactive"}));
        assert_eq!(payload["error"], value(&failure));
        let conversation = intent_core::with_caller(
            h.owner.clone(),
            h.services.agent_get_conversation(
                h.agent.clone(),
                Some(30),
                Some(h.workspace.clone()),
                None,
                None,
                None,
                Some(intent_core::ConversationProjection::Slim),
                false,
            ),
        )
        .await
        .unwrap();
        let messages: Vec<_> = conversation["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["metadata"]["requestId"] == request)
            .collect();
        assert_eq!(
            messages.len(),
            1,
            "outbox delivery must remain deduplicated"
        );
        assert_eq!(messages[0]["metadata"]["error"], value(&failure));
        // The renderer/model reads text, not the block's retained messageMetadata.
        let content = messages[0]["contentBlocks"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            content.contains(&failure.code),
            "missing failure code: {content}"
        );
        assert!(
            content.contains(&failure.detail),
            "missing failure detail: {content}"
        );
        assert!(
            content.contains(request),
            "missing request correlation: {content}"
        );
        if let Some(execution) = execution {
            assert!(
                content.contains(execution),
                "missing execution status: {content}"
            );
        } else {
            assert!(
                !content.contains("execution:"),
                "must not invent execution status"
            );
        }
        let calls = h.executor.calls.lock().unwrap();
        let start = calls
            .iter()
            .find(|p| p["operation"] == "startControl")
            .unwrap();
        assert!(!content.contains(start["stopReportToken"].as_str().unwrap()));
        assert!(!content.contains("stopReportToken"));
        assert!(!content.contains("connectionEpoch"));
        assert!(!calls.iter().any(|p| p["operation"] == "execute"));
        assert_eq!(h.services.desktop.state(&h.agent), DesktopState::Inactive);
    }
}

#[tokio::test]
async fn permission_nonfailure_wakes_keep_distinct_outcomes() {
    for outcome in ["denied", "expired", "invalidated"] {
        let h = Harness::new().await;
        let mut events = h
            .services
            .event_bus
            .as_ref()
            .unwrap()
            .subscribe(SubscriptionFilter {
                workspace_id: Some(h.workspace.0.clone()),
                event_types: vec![DESKTOP_PERMISSION_RESOLVED.into()],
                ..Default::default()
            });
        let pending = h.agent("startControl", json!({})).await.unwrap();
        if outcome == "denied" {
            h.client(
                "respondPermission",
                json!({"requestId":pending["requestId"],"decision":"deny"}),
            )
            .await
            .unwrap();
        } else {
            if outcome == "expired" {
                let mut live = h.services.desktop.get(&h.agent).unwrap();
                if let Phase::Pending { expires, .. } = &mut live.phase {
                    *expires = Instant::now().checked_sub(Duration::from_secs(1)).unwrap();
                }
                h.services.desktop.put(live);
            } else {
                h.executor.connection.lock().unwrap().connection_epoch = "replacement".into();
            }
            assert_eq!(
                intent_core::with_caller(
                    Caller::Daemon,
                    h.services.desktop_current_state(&h.agent),
                )
                .await,
                DesktopState::Inactive
            );
        }
        let batch = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            events.recv(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(batch[0].data["outcome"], outcome);
        assert!(batch[0].data.get("error").is_none());
        let gate = h.services.desktop.gate(&h.agent);
        let _guard = gate.lock().await;
        h.services.desktop_flush_outbox().await;
        let raw: String = sqlx::query_scalar(
            "SELECT json_extract(value,'$.payload') FROM settings WHERE key GLOB 'desktop.v1/outbox/*' AND json_extract(value,'$.payload.requestId')=?",
        ).bind(pending["requestId"].as_str().unwrap()).fetch_one(h.services.store.read_pool()).await.unwrap();
        let payload: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(payload["outcome"], outcome);
        assert!(payload.get("error").is_none());
        let suffix = match outcome {
            "expired" => " Reason: expired.",
            "invalidated" => " Reason: primary_changed.",
            _ => "",
        };
        assert_eq!(
            payload["message"],
            format!("Desktop permission {outcome}; control is not active.{suffix}")
        );
        assert!(!h
            .executor
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|p| p["operation"] == "startControl"));
    }
}
#[tokio::test]
async fn restart_retains_stop_credential_and_permission_but_never_execution() {
    let h = Harness::new().await;
    h.remember().await;
    let active = h.agent("startControl", json!({})).await.unwrap();
    let start = h
        .executor
        .calls
        .lock()
        .unwrap()
        .iter()
        .find(|c| c["operation"] == "startControl")
        .unwrap()
        .clone();
    let restarted =
        Services::new_isolated(h.services.store.clone()).with_reverse_dispatch(h.executor.clone());
    intent_core::with_caller(Caller::Daemon, restarted.desktop_recover())
        .await
        .unwrap();
    assert_eq!(restarted.desktop.state(&h.agent), DesktopState::Inactive);
    let report = json!({"workspaceId":h.workspace,"sessionId":active["sessionId"],"reason":"user_stop","stopReport":{"reportId":id(),"computerId":"physical","connectionEpoch":"epoch","stopReportToken":start["stopReportToken"]}});
    let connection = h.executor.connection.lock().unwrap().clone();
    let result = intent_core::with_caller(
        h.owner.clone(),
        restarted.desktop_client_op("revoke".into(), report, connection),
    )
    .await
    .unwrap();
    assert_eq!(result, json!({"revoked":false,"reported":true}));
    let record = h
        .services
        .store
        .desktop_terminal(active["sessionId"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert!(record.get("stopReportToken").is_none());
    assert_eq!(record["reason"], "user_stop");
}

#[tokio::test]
async fn expired_request_cannot_accept_delayed_readiness() {
    let h = Harness::new().await;
    h.executor
        .hold_start
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let pending = h.agent("startControl", json!({})).await.unwrap();
    h.client(
        "respondPermission",
        json!({"requestId":pending["requestId"],"decision":"allow_once"}),
    )
    .await
    .unwrap();
    h.executor.start_pause.wait_reached().await;
    let mut live = h.services.desktop.get(&h.agent).unwrap();
    if let Phase::Pending { expires, .. } = &mut live.phase {
        *expires = Instant::now().checked_sub(Duration::from_secs(1)).unwrap();
    }
    h.services.desktop.put(live);
    h.executor.start_pause.release();
    let gate = h.services.desktop.gate(&h.agent);
    let _guard = gate.lock().await;
    assert_eq!(h.services.desktop.state(&h.agent), DesktopState::Inactive);
    assert!(h
        .executor
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|p| p["operation"] == "endControl"));
}

#[tokio::test]
async fn user_stop_during_activation_wins_and_has_one_correlated_outcome() {
    let h = Harness::new().await;
    h.executor
        .hold_start
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let pending = h.agent("startControl", json!({})).await.unwrap();
    h.client(
        "respondPermission",
        json!({"requestId":pending["requestId"],"decision":"allow_once"}),
    )
    .await
    .unwrap();
    h.executor.start_pause.wait_reached().await;
    let start = h
        .executor
        .calls
        .lock()
        .unwrap()
        .iter()
        .find(|p| p["operation"] == "startControl")
        .unwrap()
        .clone();
    h.client("revoke",json!({"sessionId":start["sessionId"],"reason":"user_stop","stopReport":{"reportId":id(),"computerId":"physical","connectionEpoch":"epoch","stopReportToken":start["stopReportToken"]}})).await.unwrap();
    h.executor.start_pause.release();
    let gate = h.services.desktop.gate(&h.agent);
    let _guard = gate.lock().await;
    assert_eq!(h.services.desktop.state(&h.agent), DesktopState::Inactive);
    let outcomes: Vec<String> = sqlx::query_scalar(
        "SELECT json_extract(value,'$.payload') FROM settings WHERE key GLOB 'desktop.v1/outbox/*' AND json_extract(value,'$.payload.requestId')=?",
    )
    .bind(pending["requestId"].as_str().unwrap())
    .fetch_all(h.services.store.read_pool())
    .await
    .unwrap();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(
        serde_json::from_str::<Value>(&outcomes[0]).unwrap()["message"],
        STOP_HINT
    );
}

#[tokio::test]
async fn unknown_native_result_invalidates_and_is_never_retried() {
    let h = Harness::new().await;
    h.remember().await;
    h.agent("startControl", json!({})).await.unwrap();
    *h.executor.result.lock().unwrap() = Some(json!({"ok":false}));
    let e = h.agent("type", json!({"text":"once"})).await.unwrap_err();
    assert_eq!(e.execution.as_deref(), Some("unknown"));
    assert_eq!(h.services.desktop.state(&h.agent), DesktopState::Inactive);
    assert!(h.agent("type", json!({"text":"again"})).await.is_err());
    assert_eq!(
        h.executor
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p["operation"] == "execute")
            .count(),
        1
    );
}

#[tokio::test]
async fn desktop_feature_is_frozen_per_session_and_release_is_always_available() {
    let h = Harness::new().await;
    let mut session = h
        .services
        .store
        .get_agent_session_with_transcript(&h.agent)
        .await
        .unwrap();
    assert!(h.services.session_agent_features(&session).desktop_control);
    let settings = h.services.settings_registry.as_ref().unwrap();
    settings
        .apply(&[("agentFeatures.desktopControl".into(), json!(false))])
        .unwrap();
    assert!(h.services.session_agent_features(&session).desktop_control);
    let child = intent_core::with_caller(
        h.owner.clone(),
        h.services.agent_create(
            h.workspace.clone(),
            Some("new child".into()),
            None,
            None,
            Some(h.agent.clone()),
            None,
            intent_core::AgentCreateExtra::default(),
        ),
    )
    .await
    .unwrap();
    let child = AgentId::from(
        child["agent"]["id"]
            .as_str()
            .expect("created child agent ID"),
    );
    let child_session = h
        .services
        .store
        .get_agent_session_summary(&child)
        .await
        .unwrap();
    assert!(
        !h.services
            .session_agent_features(&child_session)
            .desktop_control
    );
    let calls = h.executor.calls.lock().unwrap().len();
    assert!(intent_core::with_caller(
        Caller::Agent { agent_id: child },
        h.services
            .desktop_agent_op(h.workspace.clone(), "startControl".into(), json!({}))
    )
    .await
    .unwrap_err()
    .detail
    .contains("agentFeatures.desktopControl"));
    assert_eq!(h.executor.calls.lock().unwrap().len(), calls);
    h.remember().await;
    h.agent("startControl", json!({})).await.unwrap();
    session.harness_features.as_mut().unwrap()["desktopControl"] = false.into();
    sqlx::query("UPDATE agent_session SET harness_features=? WHERE id=?")
        .bind(session.harness_features.as_ref().unwrap().to_string())
        .bind(h.agent.as_str())
        .execute(h.services.store.write_pool())
        .await
        .unwrap();
    assert_eq!(
        h.agent("startControl", json!({})).await.unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        h.agent("type", json!({"text":"blocked"}))
            .await
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        h.agent("endControl", json!({})).await.unwrap()["ended"],
        true
    );
    session
        .harness_features
        .as_mut()
        .unwrap()
        .as_object_mut()
        .unwrap()
        .remove("desktopControl");
    assert!(h.services.session_agent_features(&session).desktop_control);
}

#[test]
fn screenshot_result_requires_canonical_assets_and_display_geometry() {
    let ws = WorkspaceId::from("workspace");
    let mut result = json!({"capturedAt":"2026-10-02T09:00:00Z","layoutId":"layout","displays":[{"displayId":"screen","width":1920,"height":1080,"originX":-1920,"originY":0,"scaleFactor":2.0,"assetId":"asset","url":"workspace-asset://workspace/asset","mimeType":"image/png"}]});
    validate_result(&result, &json!({"kind":"screenshot"}), &ws).unwrap();
    validate_result(
        &result,
        &json!({"kind":"screenshot","displayId":"screen"}),
        &ws,
    )
    .unwrap();
    assert!(validate_result(
        &result,
        &json!({"kind":"screenshot","displayId":"other"}),
        &ws
    )
    .is_err());
    assert!(validate_result(
        &result,
        &json!({"kind":"screenshot","layoutId":"old-layout"}),
        &ws
    )
    .is_err());
    let mut all_displays = result.clone();
    all_displays["displays"]
        .as_array_mut()
        .unwrap()
        .push(result["displays"][0].clone());
    assert!(validate_result(&all_displays, &json!({"kind":"screenshot"}), &ws).is_err());
    result["displays"][0]["url"] = "file:///etc/passwd".into();
    assert!(validate_result(&result, &json!({"kind":"screenshot"}), &ws).is_err());
}

#[tokio::test]
async fn display_enumeration_requires_active_control_and_returns_metadata_only() {
    let h = Harness::new().await;
    assert_eq!(
        h.agent("listDisplay", json!({})).await.unwrap_err().code,
        "desktop-not-active"
    );
    assert!(h.executor.calls.lock().unwrap().is_empty());
    h.remember().await;
    h.agent("startControl", json!({})).await.unwrap();
    let result = json!({"layoutId":"layout","displays":[{"displayId":"screen","width":1920,"height":1080,"originX":-1920,"originY":0,"scaleFactor":2.0}]});
    *h.executor.result.lock().unwrap() = Some(result.clone());
    assert_eq!(h.agent("listDisplay", json!({})).await.unwrap(), result);
    assert!(h
        .executor
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(
            |call| call["operation"] == "prepareCommand" && call["action"]["kind"] == "listDisplay"
        ));
    validate_result(
        &json!({"layoutId":"empty-layout","displays":[]}),
        &json!({"kind":"listDisplay"}),
        &h.workspace,
    )
    .unwrap();
    let mut malformed = result;
    malformed["displays"][0]["assetId"] = "must-not-capture".into();
    assert!(validate_result(&malformed, &json!({"kind":"listDisplay"}), &h.workspace).is_err());
    h.agent("endControl", json!({})).await.unwrap();
    assert_eq!(
        h.agent("listDisplay", json!({})).await.unwrap_err().code,
        "desktop-not-active"
    );
}

#[tokio::test]
async fn private_desktop_state_cannot_be_read_or_forged_through_settings() {
    let h = Harness::new().await;
    h.remember().await;
    let keys: Vec<String> =
        sqlx::query_scalar("SELECT key FROM settings WHERE key GLOB 'desktop.v1/*'")
            .fetch_all(h.services.store.read_pool())
            .await
            .unwrap();
    assert!(!keys.is_empty());
    for key in keys {
        let before = h.services.store.get_setting(&key).await.unwrap();
        assert!(crate::settings::find_definition(&key).is_none());
        assert!(
            intent_core::with_caller(h.owner.clone(), h.services.settings_get(key.clone()))
                .await
                .is_err()
        );
        assert!(intent_core::with_caller(
            h.owner.clone(),
            h.services
                .settings_update(json!([{"path":key,"value":false}]))
        )
        .await
        .is_err());
        assert!(
            intent_core::with_caller(h.owner.clone(), h.services.settings_reset(key.clone()))
                .await
                .is_err()
        );
        assert_eq!(h.services.store.get_setting(&key).await.unwrap(), before);
        assert!(
            !intent_core::with_caller(h.owner.clone(), h.services.settings_list())
                .await
                .unwrap()
                .to_string()
                .contains(&key)
        );
    }
    let tables: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name GLOB 'desktop_*'",
    )
    .fetch_one(h.services.store.read_pool())
    .await
    .unwrap();
    assert_eq!(
        tables, 0,
        "desktop persistence must not require a migration"
    );
}

#[tokio::test]
async fn request_outcome_rolls_back_when_durable_outbox_insert_fails() {
    let h = Harness::new().await;
    let pending = h.agent("startControl", json!({})).await.unwrap();
    let request = pending["requestId"].as_str().unwrap();
    sqlx::query("CREATE TRIGGER reject_desktop_outbox BEFORE INSERT ON settings WHEN NEW.key GLOB 'desktop.v1/outbox/*' BEGIN SELECT RAISE(ABORT,'injected failure'); END").execute(h.services.store.write_pool()).await.unwrap();
    let payload = json!({"type":"desktop_control","requestId":request,"outcome":"denied","state":{"status":"inactive"},"message":"denied"});
    assert!(h
        .services
        .store
        .desktop_resolve_request(request, &h.workspace, &h.agent, "denied", &payload)
        .await
        .is_err());
    let record: Value = serde_json::from_str(
        &h.services
            .store
            .get_setting(&format!("desktop.v1/request/{request}"))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(record["outcome"].is_null());
    assert!(h.services.store.desktop_outbox().await.unwrap().is_empty());
    sqlx::query("DROP TRIGGER reject_desktop_outbox")
        .execute(h.services.store.write_pool())
        .await
        .unwrap();
    assert!(h
        .services
        .store
        .desktop_resolve_request(request, &h.workspace, &h.agent, "denied", &payload)
        .await
        .unwrap());
    assert!(!h
        .services
        .store
        .desktop_resolve_request(request, &h.workspace, &h.agent, "denied", &payload)
        .await
        .unwrap());
    assert_eq!(h.services.store.desktop_outbox().await.unwrap().len(), 1);
}

#[tokio::test]
async fn failed_wake_storage_retains_outbox_without_duplicate_memory_deliveries() {
    let h = Harness::new().await;
    let pending = h.agent("startControl", json!({})).await.unwrap();
    let request = pending["requestId"].as_str().unwrap();
    let payload = json!({"type":"desktop_control","requestId":request,"outcome":"denied","state":{"status":"inactive"},"message":"denied"});
    // Inject the storage failure BEFORE the outcome reaches the outbox: the
    // startControl task and the watchdog flush the outbox in the background,
    // and one landing between the resolve and the triggers would deliver the
    // wake normally (a timing race, 15/20 under stress on a slower schema).
    for sql in [
        "CREATE TRIGGER reject_desktop_message BEFORE INSERT ON agent_message BEGIN SELECT RAISE(ABORT,'injected failure'); END",
        "CREATE TRIGGER reject_desktop_queue BEFORE INSERT ON agent_queue BEGIN SELECT RAISE(ABORT,'injected failure'); END",
    ] {
        sqlx::query(sql).execute(h.services.store.write_pool()).await.unwrap();
    }
    h.services
        .store
        .desktop_resolve_request(request, &h.workspace, &h.agent, "denied", &payload)
        .await
        .unwrap();
    h.services.desktop_flush_outbox().await;
    assert_eq!(h.services.store.desktop_outbox().await.unwrap().len(), 1);
    h.services.desktop_flush_outbox().await;
    assert_eq!(h.services.agent_queues.lock().unwrap()[&h.agent].len(), 1);
    sqlx::query("DROP TRIGGER reject_desktop_queue")
        .execute(h.services.store.write_pool())
        .await
        .unwrap();
    h.services.desktop_flush_outbox().await;
    assert!(h.services.store.desktop_outbox().await.unwrap().is_empty());
    assert_eq!(h.services.agent_queues.lock().unwrap()[&h.agent].len(), 1);
    let persisted: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_queue WHERE agent_id=?")
        .bind(h.agent.as_str())
        .fetch_one(h.services.store.read_pool())
        .await
        .unwrap();
    assert_eq!(persisted, 1);
}

#[tokio::test]
async fn first_eligible_allow_claims_unassigned_primary_once() {
    let h = Harness::new().await;
    h.remember().await;
    h.services
        .store
        .set_workspace_browser_client(&h.workspace, None)
        .await
        .unwrap();
    let first = h.executor.connection.lock().unwrap().clone();
    let second = DesktopConnection {
        client_id: ClientId::from("second"),
        connection_epoch: "second-epoch".into(),
        ..first.clone()
    };
    h.executor
        .extra_connections
        .lock()
        .unwrap()
        .push(second.clone());
    let pending = h.agent("startControl", json!({})).await.unwrap();
    assert!(h
        .services
        .store
        .workspace_browser_client(&h.workspace)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        h.services
            .desktop
            .candidates(pending["requestId"].as_str().unwrap())
            .len(),
        2
    );
    assert_eq!(h.agent("startControl", json!({})).await.unwrap(), pending);
    let args =
        json!({"workspaceId":h.workspace,"requestId":pending["requestId"],"decision":"allow_once"});
    let (a, b) = tokio::join!(
        intent_core::with_caller(
            h.owner.clone(),
            h.services
                .desktop_client_op("respondPermission".into(), args.clone(), first)
        ),
        intent_core::with_caller(
            h.owner.clone(),
            h.services
                .desktop_client_op("respondPermission".into(), args, second)
        ),
    );
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    let winner = h
        .services
        .store
        .workspace_browser_client(&h.workspace)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        async {
            while !matches!(
                h.services.desktop.state(&h.agent),
                DesktopState::Active { .. }
            ) {
                tokio::task::yield_now().await;
            }
        },
    )
    .await
    .unwrap();
    let live = h.services.desktop.get(&h.agent).unwrap();
    assert_eq!(live.binding.connection.client_id, winner);
    assert_eq!(
        h.executor
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p["operation"] == "startControl")
            .count(),
        1
    );
    h.agent("endControl", json!({})).await.unwrap();
    assert_eq!(
        h.services
            .store
            .workspace_browser_client(&h.workspace)
            .await
            .unwrap(),
        Some(winner)
    );
}

#[tokio::test]
async fn invalidation_during_permission_response_never_restores_request() {
    for decision in ["deny", "allow_once", "allow_future"] {
        let h = Harness::new().await;
        h.services
            .store
            .set_workspace_browser_client(&h.workspace, None)
            .await
            .unwrap();
        let first = h.executor.connection.lock().unwrap().clone();
        let second = DesktopConnection {
            client_id: ClientId::from("second"),
            connection_epoch: "second-epoch".into(),
            ..first.clone()
        };
        h.executor
            .extra_connections
            .lock()
            .unwrap()
            .push(second.clone());
        let pending = h.agent("startControl", json!({})).await.unwrap();
        let live = h.services.desktop.get(&h.agent).unwrap();
        let pause = intentd_test_support::PausePoint::new("desktop permission decision");
        *h.services.desktop.decision_barrier.lock().unwrap() = Some(pause.clone());
        let services = h.services.clone();
        let owner = h.owner.clone();
        let args =
            json!({"workspaceId":h.workspace,"requestId":pending["requestId"],"decision":decision});
        let mut response = tokio::spawn(async move {
            intent_core::with_caller(
                owner,
                services.desktop_client_op("respondPermission".into(), args, second),
            )
            .await
        });
        assert!(
            pause.reached(&mut response).await.is_none(),
            "the decision is held before its binding"
        );
        h.executor.extra_connections.lock().unwrap().clear();
        h.executor.connection.lock().unwrap().connection_epoch = "disconnected".into();
        intent_core::with_caller(
            Caller::Daemon,
            h.services.desktop_end_live(live, "disconnected", true),
        )
        .await
        .unwrap();
        assert!(h
            .services
            .desktop
            .candidates(pending["requestId"].as_str().unwrap())
            .is_empty());
        pause.release();
        let error = response
            .await
            .expect("stale decision must not panic")
            .unwrap_err();
        assert_eq!(error.code, "desktop-stale-request");
        assert_eq!(h.services.desktop.state(&h.agent), DesktopState::Inactive);
        assert!(h
            .services
            .store
            .workspace_browser_client(&h.workspace)
            .await
            .unwrap()
            .is_none());
        assert!(!h
            .executor
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call["operation"] == "startControl"));
    }
}

#[tokio::test]
async fn disconnected_candidate_does_not_prevent_last_live_denial() {
    for rehello in [false, true] {
        let h = Harness::new().await;
        h.services
            .store
            .set_workspace_browser_client(&h.workspace, None)
            .await
            .unwrap();
        let first = h.executor.connection.lock().unwrap().clone();
        let second = DesktopConnection {
            client_id: ClientId::from("second"),
            connection_epoch: "second-epoch".into(),
            ..first.clone()
        };
        h.executor
            .extra_connections
            .lock()
            .unwrap()
            .push(second.clone());
        let pending = h.agent("startControl", json!({})).await.unwrap();
        let request = pending["requestId"].as_str().unwrap();
        let mut replacement = first.clone();
        replacement.connection_epoch = "replacement-epoch".into();
        if !rehello {
            replacement.client_id = ClientId::from("unrelated-client");
        }
        *h.executor.connection.lock().unwrap() = replacement.clone();
        if rehello {
            let stale = intent_core::with_caller(
                h.owner.clone(),
                h.services.desktop_client_op(
                    "respondPermission".into(),
                    json!({"workspaceId":h.workspace,"requestId":request,"decision":"allow_once"}),
                    replacement,
                ),
            )
            .await
            .unwrap_err();
            assert_eq!(stale.code, "desktop-stale-request");
        }
        intent_core::with_caller(
            h.owner.clone(),
            h.services.desktop_client_op(
                "respondPermission".into(),
                json!({"workspaceId":h.workspace,"requestId":request,"decision":"deny"}),
                second,
            ),
        )
        .await
        .unwrap();
        assert!(
            !h.services
                .desktop
                .get(&h.agent)
                .is_some_and(|live| matches!(
                    live.phase,
                    Phase::Pending {
                        accepted: false,
                        ..
                    }
                )),
            "the last connected candidate's Deny must be terminal"
        );
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            async {
                loop {
                    let raw = h
                        .services
                        .store
                        .get_setting(&format!("desktop.v1/request/{request}"))
                        .await
                        .unwrap()
                        .unwrap();
                    let record: Value = serde_json::from_str(&raw).unwrap();
                    if !record["outcome"].is_null() {
                        assert_eq!(record["outcome"], "denied");
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .unwrap();
        assert!(h
            .services
            .store
            .workspace_browser_client(&h.workspace)
            .await
            .unwrap()
            .is_none());
        assert!(!h
            .executor
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call["operation"] == "startControl"));
    }
}

#[tokio::test]
async fn candidate_denial_or_withdrawal_never_claims_primary() {
    let h = Harness::new().await;
    h.services
        .store
        .set_workspace_browser_client(&h.workspace, None)
        .await
        .unwrap();
    let first = h.executor.connection.lock().unwrap().clone();
    let second = DesktopConnection {
        client_id: ClientId::from("second"),
        connection_epoch: "second-epoch".into(),
        ..first.clone()
    };
    h.executor.extra_connections.lock().unwrap().push(second);
    let pending = h.agent("startControl", json!({})).await.unwrap();
    h.client(
        "respondPermission",
        json!({"requestId":pending["requestId"],"decision":"deny"}),
    )
    .await
    .unwrap();
    assert!(h
        .services
        .store
        .workspace_browser_client(&h.workspace)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        h.services
            .desktop
            .candidates(pending["requestId"].as_str().unwrap())
            .len(),
        1
    );
    assert!(h
        .client(
            "respondPermission",
            json!({"requestId":pending["requestId"],"decision":"allow_once"})
        )
        .await
        .is_err());
    h.agent("endControl", json!({})).await.unwrap();
    assert!(h
        .client(
            "respondPermission",
            json!({"requestId":pending["requestId"],"decision":"allow_once"})
        )
        .await
        .is_err());
    assert!(h
        .services
        .store
        .workspace_browser_client(&h.workspace)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn primary_set_then_clear_invalidates_old_candidate_generation() {
    let h = Harness::new().await;
    h.services
        .store
        .set_workspace_browser_client(&h.workspace, None)
        .await
        .unwrap();
    h.services
        .store
        .upsert_client(
            &ClientId::from("primary"),
            Some("Primary"),
            Some(&json!({"browserExec":true,"desktopControl":1})),
            &intent_core::ClientHostInfo::default(),
        )
        .await
        .unwrap();
    let pending = h.agent("startControl", json!({})).await.unwrap();
    let state = h
        .client("getState", json!({"agentId":h.agent}))
        .await
        .unwrap();
    assert_eq!(state["pending"]["claimsPrimary"], true);
    assert!(value(&h.services.desktop.state(&h.agent))
        .get("computerName")
        .is_none());
    for pin in [Some(ClientId::from("primary")), None] {
        intent_core::with_caller(
            h.owner.clone(),
            h.services
                .set_workspace_browser_client(h.workspace.clone(), pin),
        )
        .await
        .unwrap();
    }
    assert_eq!(
        h.client(
            "respondPermission",
            json!({"requestId":pending["requestId"],"decision":"allow_once"})
        )
        .await
        .unwrap_err()
        .code,
        "desktop-stale-request"
    );
    assert!(h
        .services
        .store
        .workspace_browser_client(&h.workspace)
        .await
        .unwrap()
        .is_none());
    assert!(!h
        .executor
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|p| p["operation"] == "startControl"));
}

#[tokio::test]
async fn primary_claim_and_remembered_permission_roll_back_together() {
    let h = Harness::new().await;
    h.services
        .store
        .set_workspace_browser_client(&h.workspace, None)
        .await
        .unwrap();
    let pending = h.agent("startControl", json!({})).await.unwrap();
    sqlx::query("CREATE TRIGGER reject_desktop_permission BEFORE INSERT ON settings WHEN NEW.key GLOB 'desktop.v1/permission/*' BEGIN SELECT RAISE(ABORT,'injected grant failure'); END").execute(h.services.store.write_pool()).await.unwrap();
    let args = json!({"requestId":pending["requestId"],"decision":"allow_future"});
    assert!(h.client("respondPermission", args.clone()).await.is_err());
    assert!(h
        .services
        .store
        .workspace_browser_client(&h.workspace)
        .await
        .unwrap()
        .is_none());
    let request = h
        .services
        .store
        .get_setting(&format!(
            "desktop.v1/request/{}",
            pending["requestId"].as_str().unwrap()
        ))
        .await
        .unwrap()
        .unwrap();
    assert!(serde_json::from_str::<Value>(&request)
        .unwrap()
        .get("claimed")
        .is_none());
    assert!(!h
        .executor
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|p| p["operation"] == "startControl"));
    sqlx::query("DROP TRIGGER reject_desktop_permission")
        .execute(h.services.store.write_pool())
        .await
        .unwrap();
    h.client("respondPermission", args).await.unwrap();
    assert_eq!(
        h.services
            .store
            .workspace_browser_client(&h.workspace)
            .await
            .unwrap(),
        Some(ClientId::from("primary"))
    );
    let connection = h.executor.connection.lock().unwrap().clone();
    assert!(h
        .services
        .store
        .desktop_permission(&connection.principal_id, &h.workspace, &h.agent, "physical")
        .await
        .unwrap());
}

#[tokio::test]
async fn deletion_removes_private_consent_and_stop_records_in_the_same_scope() {
    let h = Harness::new().await;
    h.remember().await;
    let active = h.agent("startControl", json!({})).await.unwrap();
    h.agent("endControl", json!({})).await.unwrap();
    assert!(h
        .services
        .store
        .delete_agent_session(&h.workspace, &h.agent)
        .await
        .unwrap());
    assert!(h
        .services
        .store
        .desktop_terminal(active["sessionId"].as_str().unwrap())
        .await
        .unwrap()
        .is_none());
    let count:i64=sqlx::query_scalar("SELECT COUNT(*) FROM settings WHERE key GLOB 'desktop.v1/*' AND json_extract(value,'$.agentId')=?").bind(h.agent.as_str()).fetch_one(h.services.store.read_pool()).await.unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn workspace_desktop_cleanup_failure_preserves_sessions_and_retry_removes_scope() {
    let h = Harness::new().await;
    h.remember().await;
    let active = h.agent("startControl", json!({})).await.unwrap();
    h.agent("endControl", json!({})).await.unwrap();
    sqlx::query("CREATE TRIGGER fail_desktop_cleanup BEFORE DELETE ON settings WHEN OLD.key GLOB 'desktop.v1/*' BEGIN SELECT RAISE(ABORT,'injected cleanup failure'); END")
        .execute(h.services.store.write_pool()).await.unwrap();
    assert!(h
        .services
        .store
        .delete_workspace(&h.workspace)
        .await
        .is_err());
    assert!(h
        .services
        .store
        .get_agent_session_summary(&h.agent)
        .await
        .is_ok());
    assert!(h
        .services
        .store
        .desktop_terminal(active["sessionId"].as_str().unwrap())
        .await
        .unwrap()
        .is_some());
    sqlx::query("DROP TRIGGER fail_desktop_cleanup")
        .execute(h.services.store.write_pool())
        .await
        .unwrap();
    h.services
        .store
        .delete_workspace(&h.workspace)
        .await
        .unwrap();
    assert!(h
        .services
        .store
        .desktop_terminal(active["sessionId"].as_str().unwrap())
        .await
        .unwrap()
        .is_none());
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM settings WHERE key GLOB 'desktop.v1/*'")
            .fetch_one(h.services.store.read_pool())
            .await
            .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn stop_during_action_validation_never_restores_active_control() {
    let h = Harness::new().await;
    h.remember().await;
    let active = h.agent("startControl", json!({})).await.unwrap();
    let start = h
        .executor
        .calls
        .lock()
        .unwrap()
        .iter()
        .find(|call| call["operation"] == "startControl")
        .unwrap()
        .clone();
    let pause = intentd_test_support::PausePoint::new("desktop action");
    *h.services.desktop.action_barrier.lock().unwrap() = Some(pause.clone());
    let services = h.services.clone();
    let workspace = h.workspace.clone();
    let agent = h.agent.clone();
    let mut action = tokio::spawn(async move {
        intent_core::with_caller(
            Caller::Agent { agent_id: agent },
            services.desktop_agent_op(workspace, "type".into(), json!({"text":"stopped action"})),
        )
        .await
    });
    assert!(
        pause.reached(&mut action).await.is_none(),
        "the action is held before its command"
    );
    let stopped = h.client("revoke", json!({"sessionId":active["sessionId"],"reason":"user_stop","stopReport":{"reportId":id(),"computerId":"physical","connectionEpoch":"epoch","stopReportToken":start["stopReportToken"]}})).await.unwrap();
    assert_eq!(stopped, json!({"revoked":true,"reported":true}));
    assert_eq!(h.services.desktop.state(&h.agent), DesktopState::Inactive);
    pause.release();
    let error = action
        .await
        .unwrap()
        .expect_err("Stop must reject the paused action");
    assert_eq!(error.code, "desktop-not-active");
    assert_eq!(error.execution.as_deref(), Some("not_started"));
    assert_eq!(
        h.services.desktop_current_state(&h.agent).await,
        DesktopState::Inactive
    );
    assert!(
        !h.executor.calls.lock().unwrap().iter().any(|call| matches!(
            call["operation"].as_str(),
            Some("prepareCommand" | "execute")
        ))
    );
    let restarted = h.agent("startControl", json!({})).await.unwrap();
    assert_eq!(restarted["alreadyGranted"], false);
    assert_ne!(restarted["sessionId"], active["sessionId"]);
    h.agent("endControl", json!({})).await.unwrap();
}

fn windowed_screenshot() -> Value {
    json!({
        "capturedAt":"2026-10-26T12:00:00Z","layoutId":"layout",
        "displays":[{"displayId":"screen","width":2880,"height":1800,"originX":0,"originY":0,"scaleFactor":2.0,"assetId":"asset","url":"workspace-asset://workspace/asset","mimeType":"image/png"}],
        "frontmost":{"appName":"Safari","bundleId":"com.apple.Safari","pid":411,"windowId":"win-safari"},
        "windows":[
            {"windowId":"win-safari","appName":"Safari","bundleId":"com.apple.Safari","pid":411,"title":"Start Page","x":200,"y":100,"width":1600,"height":1000,"focused":true},
            {"windowId":"win-slack","appName":"Slack","pid":522,"x":-120,"y":50,"width":1400,"height":900,"focused":false}
        ]
    })
}

type Mutation = Box<dyn Fn(&mut Value)>;

#[test]
fn screenshot_window_metadata_is_validated_and_passed_through() {
    let ws = WorkspaceId::from("workspace");
    let action = json!({"kind":"screenshot"});
    let result = windowed_screenshot();
    validate_result(&result, &action, &ws).unwrap();
    let mut empty = result.clone();
    empty["windows"] = json!([]);
    empty["frontmost"]
        .as_object_mut()
        .unwrap()
        .remove("windowId");
    validate_result(&empty, &action, &ws).unwrap();
    let mut no_frontmost = empty.clone();
    no_frontmost.as_object_mut().unwrap().remove("frontmost");
    validate_result(&no_frontmost, &action, &ws).unwrap();
    // Older executors that predate window metadata still return a valid image.
    let mut legacy = result.clone();
    legacy.as_object_mut().unwrap().remove("frontmost");
    legacy.as_object_mut().unwrap().remove("windows");
    validate_result(&legacy, &action, &ws).unwrap();
    // A focused window on another display may be named only by frontmost.
    let mut offscreen_focus = result.clone();
    offscreen_focus["frontmost"]["windowId"] = "win-other-display".into();
    offscreen_focus["windows"][0]["focused"] = false.into();
    validate_result(&offscreen_focus, &action, &ws).unwrap();

    let broken: Vec<(&str, Mutation)> = vec![
        ("windows not array", Box::new(|v| v["windows"] = json!({}))),
        ("windows null", Box::new(|v| v["windows"] = Value::Null)),
        ("frontmost null", Box::new(|v| v["frontmost"] = Value::Null)),
        ("unknown top-level", Box::new(|v| v["extra"] = 1.into())),
        (
            "frontmost without windows",
            Box::new(|v| {
                v.as_object_mut().unwrap().remove("windows");
            }),
        ),
        (
            "empty windowId",
            Box::new(|v| v["windows"][0]["windowId"] = "".into()),
        ),
        (
            "numeric windowId",
            Box::new(|v| v["windows"][0]["windowId"] = 7.into()),
        ),
        (
            "duplicate windowId",
            Box::new(|v| v["windows"][1]["windowId"] = "win-safari".into()),
        ),
        (
            "empty appName",
            Box::new(|v| v["windows"][1]["appName"] = "".into()),
        ),
        ("zero pid", Box::new(|v| v["windows"][1]["pid"] = 0.into())),
        (
            "string pid",
            Box::new(|v| v["windows"][1]["pid"] = "522".into()),
        ),
        (
            "fractional x",
            Box::new(|v| v["windows"][1]["x"] = 1.5.into()),
        ),
        (
            "zero width",
            Box::new(|v| v["windows"][1]["width"] = 0.into()),
        ),
        (
            "negative height",
            Box::new(|v| v["windows"][1]["height"] = (-1).into()),
        ),
        (
            "empty title",
            Box::new(|v| v["windows"][1]["title"] = "".into()),
        ),
        (
            "null title",
            Box::new(|v| v["windows"][1]["title"] = Value::Null),
        ),
        (
            "null bundleId",
            Box::new(|v| v["windows"][1]["bundleId"] = Value::Null),
        ),
        (
            "focused not bool",
            Box::new(|v| v["windows"][1]["focused"] = "false".into()),
        ),
        (
            "unknown window field",
            Box::new(|v| v["windows"][1]["zOrder"] = 1.into()),
        ),
        (
            "missing focused",
            Box::new(|v| {
                v["windows"][1].as_object_mut().unwrap().remove("focused");
            }),
        ),
        (
            "two focused",
            Box::new(|v| v["windows"][1]["focused"] = true.into()),
        ),
        (
            "focused differs from frontmost",
            Box::new(|v| v["frontmost"]["windowId"] = "win-slack".into()),
        ),
        (
            "focused without frontmost window",
            Box::new(|v| {
                v["frontmost"].as_object_mut().unwrap().remove("windowId");
            }),
        ),
        (
            "focused with other pid",
            Box::new(|v| v["frontmost"]["pid"] = 999.into()),
        ),
        (
            "frontmost empty appName",
            Box::new(|v| v["frontmost"]["appName"] = "".into()),
        ),
        (
            "frontmost zero pid",
            Box::new(|v| v["frontmost"]["pid"] = 0.into()),
        ),
        (
            "frontmost empty windowId",
            Box::new(|v| v["frontmost"]["windowId"] = "".into()),
        ),
        (
            "frontmost unknown field",
            Box::new(|v| v["frontmost"]["title"] = "x".into()),
        ),
        (
            "listed frontmost window not focused",
            Box::new(|v| {
                v["frontmost"]["windowId"] = "win-slack".into();
                v["windows"][0]["focused"] = false.into();
            }),
        ),
        (
            "window off display",
            Box::new(|v| v["windows"][1]["x"] = 2880.into()),
        ),
    ];
    for (name, mutate) in broken {
        let mut value = result.clone();
        mutate(&mut value);
        assert!(validate_result(&value, &action, &ws).is_err(), "{name}");
    }
    // Window metadata belongs to screenshots only.
    let mut listed = json!({"layoutId":"layout","displays":[{"displayId":"screen","width":1,"height":1,"originX":0,"originY":0,"scaleFactor":1.0}]});
    validate_result(&listed, &json!({"kind":"listDisplay"}), &ws).unwrap();
    listed["windows"] = json!([]);
    assert!(validate_result(&listed, &json!({"kind":"listDisplay"}), &ws).is_err());
}

#[tokio::test]
async fn window_target_is_forwarded_and_focus_window_returns_ok() {
    let h = Harness::new().await;
    h.remember().await;
    h.agent("startControl", json!({})).await.unwrap();
    assert_eq!(
        h.agent("type", json!({"text":"hi","windowId":"win-safari"}))
            .await
            .unwrap(),
        json!({"ok":true})
    );
    assert_eq!(
        h.agent("focusWindow", json!({"windowId":"win-slack"}))
            .await
            .unwrap(),
        json!({"ok":true})
    );
    let calls = h.executor.calls.lock().unwrap().clone();
    let actions: Vec<_> = calls
        .iter()
        .filter(|c| c["operation"] == "prepareCommand")
        .map(|c| c["action"].clone())
        .collect();
    assert_eq!(
        actions,
        vec![
            json!({"kind":"type","text":"hi","windowId":"win-safari"}),
            json!({"kind":"focusWindow","windowId":"win-slack"}),
        ]
    );
    let mut ws_shot = windowed_screenshot();
    ws_shot["displays"][0]["url"] = format!("workspace-asset://{}/asset", h.workspace).into();
    *h.executor.result.lock().unwrap() = Some(ws_shot.clone());
    assert_eq!(h.agent("screenshot", json!({})).await.unwrap(), ws_shot);
    let before = h.executor.calls.lock().unwrap().len();
    assert!(h
        .agent("focusWindow", json!({"windowId":""}))
        .await
        .is_err());
    assert_eq!(h.executor.calls.lock().unwrap().len(), before);
}

#[tokio::test]
async fn target_mismatch_reaches_the_agent_and_keeps_control_active() {
    for execution in ["not_started", "partial"] {
        let h = Harness::new().await;
        h.remember().await;
        h.agent("startControl", json!({})).await.unwrap();
        let mut failure = DesktopError::new(
            intent_core::desktop::TARGET_MISMATCH,
            "The target window is not ready for input. Call ws.desktop.focusWindow({ windowId }) if needed, take a new screenshot to confirm the target, then retry.",
        );
        failure.execution = Some(execution.into());
        failure.reason = Some("not_frontmost".into());
        *h.executor.fail.lock().unwrap() = Some("execute".into());
        *h.executor.failure.lock().unwrap() = Some(failure.clone());
        let e = h
            .agent("type", json!({"text":"Safari","windowId":"win-safari"}))
            .await
            .unwrap_err();
        assert_eq!(e, failure, "{execution}");
        assert_eq!(e.numeric_code(), -32602);
        // The executor knows exactly what ran, so the agent may focusWindow,
        // take a screenshot and retry within the same session.
        assert!(
            matches!(
                h.services.desktop.state(&h.agent),
                DesktopState::Active { .. }
            ),
            "{execution}"
        );
        *h.executor.fail.lock().unwrap() = None;
        assert_eq!(
            h.agent("focusWindow", json!({"windowId":"win-safari"}))
                .await
                .unwrap(),
            json!({"ok":true})
        );
    }
    // Uncertain outcomes still invalidate the session, target or not.
    let h = Harness::new().await;
    h.remember().await;
    h.agent("startControl", json!({})).await.unwrap();
    let mut failure = DesktopError::new(intent_core::desktop::TARGET_MISMATCH, "x");
    failure.execution = Some("unknown".into());
    *h.executor.fail.lock().unwrap() = Some("execute".into());
    *h.executor.failure.lock().unwrap() = Some(failure);
    assert!(h
        .agent("type", json!({"text":"x","windowId":"w"}))
        .await
        .is_err());
    assert_eq!(h.services.desktop.state(&h.agent), DesktopState::Inactive);
}

#[tokio::test]
async fn fast_executor_uses_single_rtt_execute_command_inline_jpeg_batch_and_ax_actions() {
    let h = Harness::new().await;
    *h.executor.prepare_capabilities.lock().unwrap() = Some(json!({
        "executeCommand": true,
        "batch": true,
        "inlineScreenshot": true,
        "uiTree": true,
        "semanticActions": true,
        "warmCapture": true
    }));
    h.remember().await;
    h.agent("startControl", json!({})).await.unwrap();

    // Screenshot applies fast inline JPEG defaults and uses 1-RTT executeCommand.
    let inline_shot = json!({
        "capturedAt": "2026-12-16T00:00:00Z",
        "layoutId": "l1",
        "displays": [{
            "displayId": "screen",
            "width": 3456,
            "height": 2234,
            "originX": 0,
            "originY": 0,
            "scaleFactor": 2.0,
            "imageWidth": 1280,
            "imageHeight": 827,
            "mimeType": "image/jpeg",
            "data": "ZmFrZWpwZWc="
        }],
        "windows": [],
        "telemetry": { "totalMs": 18, "captureMs": 6, "encodeMs": 10 }
    });
    *h.executor.result.lock().unwrap() = Some(inline_shot.clone());
    let shot = h.agent("screenshot", json!({})).await.unwrap();
    assert_eq!(shot["displays"][0]["mimeType"], "image/jpeg");
    assert_eq!(shot["displays"][0]["data"], "ZmFrZWpwZWc=");
    assert!(shot["telemetry"]["validateMs"].is_number());
    assert!(shot["telemetry"]["rpcMs"].is_number());

    // Batch dispatches with 30s TTL and validates trailing inline screenshot.
    *h.executor.result.lock().unwrap() = Some(json!({
        "ok": true,
        "completedSteps": 2,
        "screenshot": inline_shot
    }));
    let batch = h
        .agent(
            "batch",
            json!({
                "layoutId": "l1",
                "captureAfter": true,
                "steps": [
                    {"kind": "click", "x": 100, "y": 200, "imageWidth": 1280, "imageHeight": 827},
                    {"kind": "type", "text": "hello"}
                ]
            }),
        )
        .await
        .unwrap();
    assert_eq!(batch["ok"], true);
    assert_eq!(batch["completedSteps"], 2);

    // uiTree and semantic AX actions validate cleanly.
    *h.executor.result.lock().unwrap() = Some(json!({
        "windowId": "win-1",
        "appName": "Safari",
        "title": "Docs",
        "capturedAt": "2026-12-16T00:00:00Z",
        "nodes": [{
            "elementId": "el-1",
            "role": "AXButton",
            "title": "Save",
            "enabled": true,
            "depth": 1,
            "actions": ["AXPress"]
        }],
        "truncated": false
    }));
    let tree = h.agent("uiTree", json!({"maxDepth": 5})).await.unwrap();
    assert_eq!(tree["nodes"][0]["elementId"], "el-1");

    *h.executor.result.lock().unwrap() = Some(json!({"ok": true, "method": "ax"}));
    assert_eq!(
        h.agent("clickElement", json!({"elementId": "el-1"}))
            .await
            .unwrap(),
        json!({"ok": true, "method": "ax"})
    );

    *h.executor.result.lock().unwrap() = Some(json!({"ok": true}));
    assert_eq!(
        h.agent("setValue", json!({"elementId": "el-1", "value": "hi"}))
            .await
            .unwrap(),
        json!({"ok": true})
    );
    assert_eq!(
        h.agent("pressMenu", json!({"path": ["File", "Save"]}))
            .await
            .unwrap(),
        json!({"ok": true})
    );

    let calls = h.executor.calls.lock().unwrap().clone();
    assert!(
        !calls.iter().any(|c| c["operation"] == "prepareCommand"),
        "fast executor must use 1-RTT executeCommand without prepareCommand"
    );
    let exec_cmds: Vec<_> = calls
        .iter()
        .filter(|c| c["operation"] == "executeCommand")
        .collect();
    assert_eq!(exec_cmds.len(), 6);
    assert_eq!(exec_cmds[0]["ttlMs"], 10000);
    assert_eq!(exec_cmds[0]["action"]["format"], "jpeg");
    assert_eq!(exec_cmds[0]["action"]["maxEdge"], 1280);
    assert_eq!(exec_cmds[0]["action"]["inline"], true);
    assert_eq!(exec_cmds[0]["action"]["saveAsset"], false);
    assert_eq!(exec_cmds[1]["ttlMs"], 30000);
    assert_eq!(exec_cmds[1]["action"]["captureOptions"]["format"], "jpeg");
}

#[tokio::test]
async fn push_frame_serves_zero_rtt_screenshot_and_fences_stale_pre_input_frames() {
    let h = Harness::new().await;
    *h.executor.prepare_capabilities.lock().unwrap() = Some(json!({
        "executeCommand": true,
        "inlineScreenshot": true,
        "frameDiff": true,
        "frameStream": true
    }));
    h.remember().await;
    let active = h.agent("startControl", json!({})).await.unwrap();
    let session_id = active["sessionId"].as_str().unwrap().to_string();
    {
        let calls = h.executor.calls.lock().unwrap();
        let start_call = calls
            .iter()
            .find(|c| c["operation"] == "startControl")
            .unwrap();
        assert_eq!(start_call["frameStream"], true);
    }

    let push_res = h
        .client(
            "pushFrame",
            json!({
                "sessionId": session_id,
                "frame": {
                    "afterSequence": 0,
                    "capturedAt": "2026-12-17T00:00:00Z",
                    "layoutId": "l1",
                    "displays": [{
                        "displayId": "screen",
                        "width": 3456,
                        "height": 2234,
                        "originX": 0,
                        "originY": 0,
                        "scaleFactor": 2.0,
                        "imageWidth": 1280,
                        "imageHeight": 827,
                        "mimeType": "image/jpeg",
                        "data": "ZmFrZWpwZWc=",
                        "frameId": "frm-1",
                        "changedRect": { "x": 10, "y": 10, "width": 64, "height": 64 },
                        "changedRatio": 0.05
                    }],
                    "windows": []
                }
            }),
        )
        .await
        .unwrap();
    assert_eq!(push_res, json!({ "accepted": true }));

    // 0-RTT cache hit with explicit displayId works before single-display is confirmed,
    // and strips unobserved-delta changedRect/changedRatio on non-diff full hits.
    let shot1 = h
        .agent("screenshot", json!({ "displayId": "screen" }))
        .await
        .unwrap();
    assert_eq!(shot1["displays"][0]["frameId"], "frm-1");
    assert_eq!(shot1["displays"][0]["data"], "ZmFrZWpwZWc=");
    assert!(shot1["displays"][0].get("changedRect").is_none());
    assert!(shot1["displays"][0].get("changedRatio").is_none());
    assert_eq!(shot1["telemetry"]["rpcMs"], 0.0);
    assert!(
        !h.executor
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|c| c["operation"] == "executeCommand"),
        "cached stream frame must be served in 0 RTT"
    );

    // Confirm single-display layout via listDisplay (seq 1) so omitted displayId can hit cache.
    *h.executor.result.lock().unwrap() = Some(json!({
        "layoutId": "l1",
        "displays": [{
            "displayId": "screen",
            "width": 3456,
            "height": 2234,
            "originX": 0,
            "originY": 0,
            "scaleFactor": 2.0
        }]
    }));
    h.agent("listDisplay", json!({})).await.unwrap();

    // 0-RTT unchanged hit when diffFrom="latest" matches the observed frameId.
    let unchanged = h
        .agent("screenshot", json!({ "diffFrom": "latest" }))
        .await
        .unwrap();
    assert_eq!(unchanged["displays"][0]["unchanged"], true);
    assert_eq!(unchanged["displays"][0]["diffOf"], "frm-1");
    assert!(unchanged["displays"][0].get("data").is_none());
    assert!(unchanged["displays"][0].get("mimeType").is_none());
    assert_eq!(unchanged["telemetry"]["rpcMs"], 0.0);

    // Live miss (seq 2) with diffFrom:"latest" + maxAgeMs:0 rewrites diffFrom to "frm-1" and strips maxAgeMs.
    *h.executor.result.lock().unwrap() = Some(json!({
        "capturedAt": "2026-12-17T00:00:00Z",
        "layoutId": "l1",
        "displays": [{
            "displayId": "screen",
            "width": 3456,
            "height": 2234,
            "originX": 0,
            "originY": 0,
            "scaleFactor": 2.0,
            "imageWidth": 1280,
            "imageHeight": 827,
            "mimeType": "image/jpeg",
            "data": "ZGlmZmpwZWc=",
            "frameId": "frm-1b"
        }],
        "windows": []
    }));
    let _ = h
        .agent("screenshot", json!({ "diffFrom": "latest", "maxAgeMs": 0 }))
        .await
        .unwrap();
    {
        let calls = h.executor.calls.lock().unwrap();
        let last_exec = calls
            .iter()
            .rev()
            .find(|c| c["operation"] == "executeCommand")
            .unwrap();
        assert_eq!(last_exec["action"]["diffFrom"], "frm-1");
        assert!(last_exec["action"].get("maxAgeMs").is_none());
    }

    // Mutating command advances last_mutating_sequence to 3, fencing afterSequence=0.
    *h.executor.result.lock().unwrap() = Some(json!({ "ok": true }));
    h.agent("type", json!({ "text": "hello" })).await.unwrap();

    let live_shot = json!({
        "capturedAt": "2026-12-17T00:00:01Z",
        "layoutId": "l1",
        "displays": [{
            "displayId": "screen",
            "width": 3456,
            "height": 2234,
            "originX": 0,
            "originY": 0,
            "scaleFactor": 2.0,
            "imageWidth": 1280,
            "imageHeight": 827,
            "mimeType": "image/jpeg",
            "data": "bGl2ZWpwZWc=",
            "frameId": "frm-live"
        }],
        "windows": []
    });
    *h.executor.result.lock().unwrap() = Some(live_shot.clone());
    let shot2 = h.agent("screenshot", json!({})).await.unwrap();
    assert_eq!(shot2["displays"][0]["frameId"], "frm-live");
    assert_eq!(shot2["displays"][0]["data"], "bGl2ZWpwZWc=");

    // Pushing a fresh post-input frame (afterSequence=3) enables 0-RTT hits again.
    let push2 = h
        .client(
            "pushFrame",
            json!({
                "sessionId": session_id,
                "frame": {
                    "afterSequence": 3,
                    "capturedAt": "2026-12-17T00:00:02Z",
                    "layoutId": "l1",
                    "displays": [{
                        "displayId": "screen",
                        "width": 3456,
                        "height": 2234,
                        "originX": 0,
                        "originY": 0,
                        "scaleFactor": 2.0,
                        "imageWidth": 1280,
                        "imageHeight": 827,
                        "mimeType": "image/jpeg",
                        "data": "ZnJlc2g=",
                        "frameId": "frm-2"
                    }],
                    "windows": []
                }
            }),
        )
        .await
        .unwrap();
    assert_eq!(push2, json!({ "accepted": true }));
    let shot3 = h.agent("screenshot", json!({})).await.unwrap();
    assert_eq!(shot3["displays"][0]["frameId"], "frm-2");
    assert_eq!(shot3["telemetry"]["rpcMs"], 0.0);

    // maxAgeMs: 0 forces a live capture even with a fresh cached frame.
    let before_execs = h
        .executor
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c["operation"] == "executeCommand")
        .count();
    let forced = h
        .agent("screenshot", json!({ "maxAgeMs": 0 }))
        .await
        .unwrap();
    assert_eq!(forced["displays"][0]["frameId"], "frm-live");
    let after_execs = h
        .executor
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c["operation"] == "executeCommand")
        .count();
    assert_eq!(after_execs, before_execs + 1);

    // Ending control rejects subsequent pushes cleanly.
    // endControl clears volatile frame cache immediately via desktop_end_live.
    h.agent("endControl", json!({})).await.unwrap();
    assert!(h.services.desktop.cached_stream_frame(&h.agent).is_none());
    assert!(h.services.desktop.observed_frame(&h.agent).is_none());
    let after_end = h
        .client(
            "pushFrame",
            json!({
                "sessionId": session_id,
                "frame": {
                    "afterSequence": 4,
                    "capturedAt": "2026-12-17T00:00:03Z",
                    "layoutId": "l1",
                    "displays": [{
                        "displayId": "screen",
                        "width": 3456,
                        "height": 2234,
                        "originX": 0,
                        "originY": 0,
                        "scaleFactor": 2.0,
                        "mimeType": "image/jpeg",
                        "data": "ZnJlc2g=",
                        "frameId": "frm-3"
                    }],
                    "windows": []
                }
            }),
        )
        .await
        .unwrap();
    assert_eq!(after_end, json!({ "accepted": false }));
}

#[tokio::test]
async fn diff_from_is_gated_when_client_lacks_frame_diff_capability() {
    let h = Harness::new().await;
    *h.executor.prepare_capabilities.lock().unwrap() = Some(json!({
        "executeCommand": true,
        "inlineScreenshot": true
    }));
    h.remember().await;
    h.agent("startControl", json!({})).await.unwrap();
    {
        let calls = h.executor.calls.lock().unwrap();
        let start_call = calls
            .iter()
            .find(|c| c["operation"] == "startControl")
            .unwrap();
        assert!(start_call.get("frameStream").is_none());
    }

    let err = h
        .agent("screenshot", json!({ "diffFrom": "frm-1" }))
        .await
        .unwrap_err();
    assert_eq!(err.code, "desktop-unsupported-operation");
    assert_eq!(err.execution.as_deref(), Some("not_started"));

    // Batch captureOptions and batch screenshot steps also enforce the frameDiff capability gate.
    let h2 = Harness::new().await;
    *h2.executor.prepare_capabilities.lock().unwrap() = Some(json!({
        "executeCommand": true,
        "batch": true,
        "inlineScreenshot": true
    }));
    h2.remember().await;
    h2.agent("startControl", json!({})).await.unwrap();
    let batch_opts_err = h2
        .agent(
            "batch",
            json!({
                "steps": [{ "kind": "wait", "ms": 50 }],
                "captureAfter": true,
                "captureOptions": { "diffFrom": "latest" }
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(batch_opts_err.code, "desktop-unsupported-operation");
    assert_eq!(batch_opts_err.execution.as_deref(), Some("not_started"));

    let batch_step_err = h2
        .agent(
            "batch",
            json!({
                "steps": [{ "kind": "screenshot", "diffMode": "crop" }]
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(batch_step_err.code, "desktop-unsupported-operation");
    assert_eq!(batch_step_err.execution.as_deref(), Some("not_started"));
}

#[tokio::test]
async fn switching_primary_client_routes_desktop_control_and_requires_new_device_consent() {
    let h = Harness::new().await;
    let owner_principal = match &h.owner {
        Caller::Wire { principal_id, .. } => principal_id.clone(),
        _ => panic!("expected wire owner"),
    };
    let mbp = ClientId::from("macbook-pro");
    h.services
        .store
        .upsert_client(
            &mbp,
            Some("Intent Desktop"),
            Some(&json!({ "browserExec": true, "desktopControl": 1 })),
            &intent_core::ClientHostInfo {
                hostname: Some("Mac.localdomain".into()),
                pretty_hostname: Some("Clement's MacBook Pro".into()),
                device_kind: Some("laptop".into()),
            },
        )
        .await
        .unwrap();
    let mbp_conn = DesktopConnection {
        client_id: mbp.clone(),
        principal_id: owner_principal.clone(),
        connection_epoch: "epoch-mbp".into(),
    };
    h.executor
        .extra_connections
        .lock()
        .unwrap()
        .push(mbp_conn.clone());

    // Remember permission on the initial primary ("primary" / "physical") and confirm immediate start.
    h.remember().await;
    let active = h.agent("startControl", json!({})).await.unwrap();
    assert_eq!(active["status"], json!("active"));
    assert_eq!(active["computerName"], json!("primary"));

    // Simulate an agent switching the workspace primary client via `ws.workspace.setPrimaryClient`.
    let agent_caller = Caller::Agent {
        agent_id: h.agent.clone(),
    };
    let switched = intent_core::with_caller(
        agent_caller,
        h.services
            .set_workspace_browser_client(h.workspace.clone(), Some(mbp.clone())),
    )
    .await
    .unwrap();
    assert_eq!(switched["source"], json!("workspace"));
    assert_eq!(switched["clientId"], json!("macbook-pro"));

    let mut events = h
        .services
        .event_bus
        .as_ref()
        .unwrap()
        .subscribe(crate::SubscriptionFilter {
            workspace_id: Some(h.workspace.to_string()),
            event_types: vec!["desktop:permission-resolved".into()],
            ..Default::default()
        });

    // Next startControl targets the new device and MUST require user consent on it
    // (remembered permission from "primary" must not carry over to "second-physical").
    let pending = h.agent("startControl", json!({})).await.unwrap();
    assert_eq!(pending["status"], json!("pending_permission"));
    let request_id = pending["requestId"].as_str().unwrap().to_string();

    // Approve on the newly targeted device (`macbook-pro`).
    let approved = intent_core::with_caller(
        h.owner.clone(),
        h.services.desktop_client_call(
            "respondPermission".to_string(),
            json!({
                "workspaceId": h.workspace.0,
                "requestId": request_id,
                "decision": "allow_once",
            }),
            mbp_conn,
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        approved,
        json!({ "accepted": true, "requestId": request_id })
    );
    let batch = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        events.recv(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(batch[0].data["outcome"], "granted");

    // Control is now active on the switched device (`macbook-pro`).
    let active_mbp = h.agent("startControl", json!({})).await.unwrap();
    assert_eq!(active_mbp["status"], json!("active"));
    assert_eq!(active_mbp["computerName"], json!("macbook-pro"));
}

#[tokio::test]
async fn primary_client_read_and_write_refuse_guest_and_manager_collaborators() {
    let h = Harness::new().await;
    let mbp = ClientId::from("macbook-pro");
    h.services
        .store
        .upsert_client(
            &mbp,
            Some("MBP"),
            Some(&json!({ "browserExec": true })),
            &intent_core::ClientHostInfo::default(),
        )
        .await
        .unwrap();

    for (login, role) in [
        ("guest-collab", intent_core::WorkspaceRole::Collaborator),
        ("guest-manager", intent_core::WorkspaceRole::Manager),
    ] {
        let guest_id = PrincipalId::new();
        h.services
            .store
            .upsert_principal(&intent_core::Principal {
                id: guest_id.clone(),
                identity: None,
                github_user_id: None,
                login: Some(login.into()),
                display_name: Some(login.into()),
                avatar_url: None,
                is_primary: false,
                created_at: "2026-12-18T00:00:00Z".into(),
                updated_at: "2026-12-18T00:00:00Z".into(),
            })
            .await
            .unwrap();
        h.services
            .store
            .add_workspace_member(&h.workspace, &guest_id, role)
            .await
            .unwrap();
        let guest_caller = Caller::Wire {
            principal_id: guest_id,
            host_role: intent_core::HostRole::Guest,
        };
        let get_err = intent_core::with_caller(
            guest_caller.clone(),
            h.services.get_workspace_browser_client(h.workspace.clone()),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(get_err, intent_core::Error::Forbidden(_)),
            "{login} get: {get_err:?}"
        );
        let set_err = intent_core::with_caller(
            guest_caller,
            h.services
                .set_workspace_browser_client(h.workspace.clone(), Some(mbp.clone())),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(set_err, intent_core::Error::Forbidden(_)),
            "{login} set: {set_err:?}"
        );
    }
}
