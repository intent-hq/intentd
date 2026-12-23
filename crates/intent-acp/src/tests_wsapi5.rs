//! WSAPI-5 per-namespace bindings tests: `ws.workspace.*`, `ws.git.*`,
//! `ws.script.*`, `ws.terminal.*`, `ws.file.*`. Same shape as
//! `tests::wsapi3_bindings_tests` — each namespace is driven through the
//! real JS engine via the `workspace_api` MCP tool against a `FakeApi` that
//! stubs the trait methods the bindings touch. A happy-path and one error
//! path per namespace prove the JS→Rust dispatch and argument peel.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::{
    AgentId, AgentLite, AgentMetadata, AgentStatus, BoxFuture, Error, GitAgentCommitResult, NoteId,
    Result, SaveAssetResult, ScriptCreateParams, Workspace, WorkspaceApi, WorkspaceId,
    WorkspaceSetupState, WorkspaceSetupStatus, WorkspaceStatus, WorkspaceUpdate,
    CHIEF_WORKSPACE_ID,
};
use serde_json::{json, Value};

use crate::WorkspaceMcpServer;

/// Recorded `git_agent_commit` call: (message, `agent_id`, `user_requested`,
/// `git_root_id`).
type AgentCommitCall = (String, Option<String>, bool, Option<String>);

/// Recorded `file_publish` call arguments: `(path, original_name, mime_type)`.
type FilePublishCall = (String, Option<String>, Option<String>);

// `status_message_state` is `Option<Option<_>>`: no-override vs landed value.
#[expect(clippy::option_option)]
#[derive(Default)]
struct FakeApi {
    agent_commit_calls: Mutex<Vec<AgentCommitCall>>,
    script_list_calls: Mutex<u32>,
    script_monitor_calls: Mutex<Vec<Value>>,
    script_create_calls: Mutex<Vec<ScriptCreateParams>>,
    /// When set, `script_create` fails with this `InvalidParams` message.
    script_create_error: Mutex<Option<String>>,
    script_start_calls: Mutex<Vec<String>>,
    script_start_monitor_calls: Mutex<Vec<Value>>,
    script_output_calls: Mutex<Vec<(String, Option<i64>)>>,
    script_run_calls: Mutex<Vec<(String, Option<i64>)>>,
    terminal_list_calls: Mutex<u32>,
    terminal_read_calls: Mutex<Vec<(String, Option<i64>)>>,
    file_read_calls: Mutex<Vec<String>>,
    file_write_calls: Mutex<Vec<(String, String)>>,
    file_list_calls: Mutex<Vec<String>>,
    file_delete_calls: Mutex<Vec<String>>,
    file_mkdir_calls: Mutex<Vec<String>>,
    file_rename_calls: Mutex<Vec<(String, String)>>,
    update_calls: Mutex<Vec<WorkspaceUpdate>>,
    rename_calls: Mutex<Vec<(String, String, bool)>>,
    /// `(workspaceId, callerAgentId)` per `archive_workspace` call — the
    /// caller must ride along so the service-layer sweep can skip it.
    archive_calls: Mutex<Vec<(String, Option<String>)>>,
    unarchive_calls: Mutex<Vec<String>>,
    /// Agents returned by `agent_list` — seeds for the archive guardrail.
    agents: Mutex<Vec<AgentLite>>,
    workspace_variant: Mutex<WorkspaceVariant>,
    // `None` = no override (use the `make_workspace` default `Some("hi")`);
    // `Some(Some(x))` or `Some(None)` = the value the last `update_workspace`
    // call landed on after empty/whitespace-clear normalization.
    status_message_state: Mutex<Option<Option<String>>>,
    /// Recorded `save_asset` calls: (data, `mime_type`, `original_name`).
    save_asset_calls: Mutex<Vec<(String, String, Option<String>)>>,
    /// Recorded `file_publish` calls: (path, `original_name`, `mime_type`).
    file_publish_calls: Mutex<Vec<FilePublishCall>>,
    /// Recorded `git_root_register` calls: (path, `agent_id`).
    git_root_register_calls: Mutex<Vec<(String, String)>>,
    /// Recorded `git_root_unregister` calls: path.
    git_root_unregister_calls: Mutex<Vec<String>>,
    git_root_list_calls: Mutex<u32>,
    /// `workspace_setup_status` override; `None` leaves the trait default
    /// (`unknown`) in place.
    setup_status: Mutex<Option<WorkspaceSetupStatus>>,
    /// Recorded `get_workspace_browser_client` calls: workspaceId.
    primary_client_get_calls: Mutex<Vec<String>>,
    /// Recorded `set_workspace_browser_client` calls: `(workspaceId, clientId)`.
    primary_client_set_calls: Mutex<Vec<(String, Option<String>)>>,
    /// Optional error returned by `set_workspace_browser_client`.
    primary_client_error: Mutex<Option<String>>,
}

#[derive(Clone, Copy, Default)]
enum WorkspaceVariant {
    #[default]
    Titled,
    AutoTitled,
    /// A plain-folder workspace (§5.1): no branch, no worktree.
    PlainFolder,
    NotFound,
}

fn make_workspace(id: &str, variant: WorkspaceVariant) -> Workspace {
    let (title, worktree) = match variant {
        WorkspaceVariant::Titled => ("Hello".to_string(), Some("/tmp/hello".to_string())),
        WorkspaceVariant::AutoTitled => (id.to_string(), None),
        WorkspaceVariant::PlainFolder => {
            return Workspace {
                id: WorkspaceId::from_string(id),
                title: "Notes".to_string(),
                created_at: "2026-01-01T00:00:00Z".to_string(),
                updated_at: "2026-01-01T00:00:00Z".to_string(),
                repository_path: Some("/tmp/notes".to_string()),
                repository_name: Some("notes".to_string()),
                plain_folder: true,
                ..Default::default()
            };
        }
        WorkspaceVariant::NotFound => unreachable!(),
    };
    Workspace {
        id: WorkspaceId::from_string(id),
        title,
        branch: "main".to_string(),
        status_message: Some("hi".to_string()),
        created_at: "2026-01-01T00:00:00Z".to_string(),
        updated_at: "2026-01-01T00:00:00Z".to_string(),
        tags: vec!["red".to_string()],
        repository_name: Some("intentd".to_string()),
        worktree_path: worktree,
        ..Default::default()
    }
}

impl WorkspaceApi for FakeApi {
    // Pin the `workspaceApi.*` output knobs to the legacy behavior (plain
    // pretty JSON, no size limit) so this fixture keeps asserting raw JSON
    // bodies; the TOON/limit paths are covered by
    // `workspace_api_output_limit_tests`.
    fn settings_get(&self, path: String) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async move {
            let value = match path.as_str() {
                "workspaceApi.toonOutput" => json!(false),
                "workspaceApi.maxOutputChars" => json!(0),
                _ => Value::Null,
            };
            Ok(json!({ "path": path, "value": value }))
        })
    }

    fn workspace_setup_status(&self, _id: &WorkspaceId) -> WorkspaceSetupStatus {
        self.setup_status
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(WorkspaceSetupStatus::unknown)
    }

    fn is_plain_folder_workspace(&self, _id: WorkspaceId) -> BoxFuture<'_, bool> {
        let plain = matches!(
            *self.workspace_variant.lock().unwrap(),
            WorkspaceVariant::PlainFolder
        );
        Box::pin(async move { plain })
    }

    fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
        let variant = *self.workspace_variant.lock().unwrap();
        let override_sm = self.status_message_state.lock().unwrap().clone();
        Box::pin(async move {
            match variant {
                WorkspaceVariant::NotFound => {
                    Err(Error::NotFound(format!("workspace {}", id.as_str())))
                }
                v => {
                    let mut w = make_workspace(id.as_str(), v);
                    if let Some(sm) = override_sm {
                        w.status_message = sm;
                    }
                    Ok(w)
                }
            }
        })
    }

    fn update_workspace(
        &self,
        id: WorkspaceId,
        update: WorkspaceUpdate,
    ) -> BoxFuture<'_, Result<Workspace>> {
        self.update_calls.lock().unwrap().push(update.clone());
        if let Some(ref s) = update.status_message {
            // Mirror `intent-services::update_workspace`: an empty or
            // whitespace-only `status_message` clears to `None`. Persist the
            // normalized value so a follow-up `get_workspace` (i.e.
            // `ws.workspace.details()`) reflects the clear.
            let normalized = if s.trim().is_empty() {
                None
            } else {
                Some(s.clone())
            };
            *self.status_message_state.lock().unwrap() = Some(normalized);
        }
        let override_sm = self.status_message_state.lock().unwrap().clone();
        Box::pin(async move {
            let mut w = make_workspace(id.as_str(), WorkspaceVariant::Titled);
            if let Some(t) = update.title {
                w.title = t;
            }
            if let Some(sm) = override_sm {
                w.status_message = sm;
            }
            if let Some(done) = update.work_done {
                w.work_done = done;
            }
            Ok(w)
        })
    }

    fn get_workspace_browser_client(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Value>> {
        self.primary_client_get_calls
            .lock()
            .unwrap()
            .push(id.as_str().to_string());
        Box::pin(async move {
            Ok(json!({
                "clientId": "cli-studio",
                "name": "Intent Desktop",
                "hostname": "studio.local",
                "prettyHostname": "Mac Studio",
                "deviceKind": "desktop",
                "source": "workspace",
                "resolved": {
                    "clientId": "cli-studio",
                    "name": "Intent Desktop",
                    "hostname": "studio.local",
                    "prettyHostname": "Mac Studio",
                    "deviceKind": "desktop"
                }
            }))
        })
    }

    fn set_workspace_browser_client(
        &self,
        id: WorkspaceId,
        client_id: Option<intent_core::ClientId>,
    ) -> BoxFuture<'_, Result<Value>> {
        self.primary_client_set_calls.lock().unwrap().push((
            id.as_str().to_string(),
            client_id.as_ref().map(|c| c.as_str().to_string()),
        ));
        let err = self.primary_client_error.lock().unwrap().clone();
        Box::pin(async move {
            if let Some(msg) = err {
                return Err(Error::InvalidParams(msg));
            }
            match client_id {
                Some(cid) => Ok(json!({
                    "clientId": cid.as_str(),
                    "source": "workspace",
                    "resolved": { "clientId": cid.as_str() }
                })),
                None => Ok(json!({
                    "source": "default",
                    "resolved": null
                })),
            }
        })
    }

    fn save_asset(
        &self,
        _workspace_id: WorkspaceId,
        data: String,
        mime_type: String,
        original_name: Option<String>,
    ) -> BoxFuture<'_, Result<SaveAssetResult>> {
        self.save_asset_calls
            .lock()
            .unwrap()
            .push((data, mime_type, original_name));
        Box::pin(async {
            Ok(SaveAssetResult {
                asset_id: "asset-123".to_string(),
                path: "/tmp/assets/asset-123.png".to_string(),
                url: "workspace-asset://asset-123".to_string(),
            })
        })
    }

    fn agent_rename(
        &self,
        agent_id: AgentId,
        name: String,
        skip_if_explicitly_set: bool,
    ) -> BoxFuture<'_, Result<Value>> {
        self.rename_calls.lock().unwrap().push((
            agent_id.as_str().to_string(),
            name.clone(),
            skip_if_explicitly_set,
        ));
        Box::pin(async move { Ok(json!({ "success": true, "name": name })) })
    }

    fn agent_list(&self, _workspace_id: WorkspaceId) -> BoxFuture<'_, Result<Vec<AgentLite>>> {
        let agents = self.agents.lock().unwrap().clone();
        Box::pin(async move { Ok(agents) })
    }

    fn archive_workspace(
        &self,
        id: WorkspaceId,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<Workspace>> {
        self.archive_calls.lock().unwrap().push((
            id.as_str().to_string(),
            caller_agent_id.map(|a| a.as_str().to_string()),
        ));
        let variant = *self.workspace_variant.lock().unwrap();
        Box::pin(async move {
            if matches!(variant, WorkspaceVariant::NotFound) {
                return Err(Error::NotFound(format!("workspace {}", id.as_str())));
            }
            let mut w = make_workspace(id.as_str(), variant);
            w.status = WorkspaceStatus::Archived;
            w.archived = true;
            w.archived_at = Some("2026-02-02T00:00:00Z".to_string());
            Ok(w)
        })
    }

    fn unarchive_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
        self.unarchive_calls
            .lock()
            .unwrap()
            .push(id.as_str().to_string());
        let variant = *self.workspace_variant.lock().unwrap();
        Box::pin(async move {
            if matches!(variant, WorkspaceVariant::NotFound) {
                return Err(Error::NotFound(format!("workspace {}", id.as_str())));
            }
            let mut w = make_workspace(id.as_str(), variant);
            w.status = WorkspaceStatus::Active;
            w.archived = false;
            w.archived_at = None;
            Ok(w)
        })
    }

    fn git_agent_commit(
        &self,
        _id: WorkspaceId,
        message: String,
        agent_id: Option<AgentId>,
        _linked_note_id: Option<NoteId>,
        _files: Option<Vec<String>>,
        user_requested: bool,
        git_root_id: Option<intent_core::WorkspaceGitRootId>,
    ) -> BoxFuture<'_, Result<GitAgentCommitResult>> {
        self.agent_commit_calls.lock().unwrap().push((
            message,
            agent_id.as_ref().map(|a| a.as_str().to_string()),
            user_requested,
            git_root_id.map(|g| g.0),
        ));
        Box::pin(async {
            Ok(GitAgentCommitResult {
                hash: "def456".to_string(),
                files: vec!["a.txt".to_string(), "b.txt".to_string()],
                file_count: 2,
                saved_to: intent_core::CommitSavedTo::Workspace,
            })
        })
    }

    fn git_root_register(
        &self,
        _id: WorkspaceId,
        path: String,
        agent_id: AgentId,
    ) -> BoxFuture<'_, Result<Value>> {
        self.git_root_register_calls
            .lock()
            .unwrap()
            .push((path.clone(), agent_id.as_str().to_string()));
        Box::pin(async move {
            Ok(json!({
                "id": "gitroot-1",
                "workspaceId": "ws-1",
                "path": path,
                "source": "agent",
                "branch": "main",
            }))
        })
    }

    fn git_root_unregister(&self, _id: WorkspaceId, path: String) -> BoxFuture<'_, Result<Value>> {
        self.git_root_unregister_calls.lock().unwrap().push(path);
        Box::pin(async { Ok(json!({ "ok": true, "gitRootId": "gitroot-1", "path": "/tmp/sub" })) })
    }

    fn git_root_list(&self, _id: WorkspaceId) -> BoxFuture<'_, Result<Value>> {
        *self.git_root_list_calls.lock().unwrap() += 1;
        // Mirror the production envelope — the binding unwraps `gitRoots`
        // into the bare array the reference docs promise.
        Box::pin(async {
            Ok(
                json!({ "gitRoots": [{ "id": "gitroot-1", "path": "/tmp/sub", "source": "agent" }] }),
            )
        })
    }

    fn script_list(&self, _id: WorkspaceId) -> BoxFuture<'_, Result<Value>> {
        *self.script_list_calls.lock().unwrap() += 1;
        // Mirror the production `WorkspaceApi::script_list` shape from
        // `intent-services::ScriptManager::list`, which wraps the bare
        // array in `{ "scripts": [...] }`. The binding is responsible for
        // reshaping it to the reference bare-array contract before it
        // reaches JS callers — returning the wrapped shape here keeps the
        // test exercising that reshape.
        Box::pin(async {
            Ok(
                json!({ "scripts": [{ "id": "s-1", "name": "dev" }, {"id":"archived", "archivedAt":"2026-09-30T00:00:00Z"}] }),
            )
        })
    }

    fn script_create(
        &self,
        _id: WorkspaceId,
        params: ScriptCreateParams,
    ) -> BoxFuture<'_, Result<Value>> {
        self.script_create_calls
            .lock()
            .unwrap()
            .push(params.clone());
        let refused = self.script_create_error.lock().unwrap().clone();
        Box::pin(async move {
            match refused {
                Some(message) => Err(Error::InvalidParams(message)),
                None => Ok(json!({ "id": "s-1" })),
            }
        })
    }

    fn script_monitor(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        script_id: String,
        options: Value,
    ) -> BoxFuture<'_, Result<Value>> {
        self.script_monitor_calls.lock().unwrap().push(json!({"workspaceId":workspace_id,"agentId":agent_id,"scriptId":script_id,"options":options}));
        Box::pin(async { Ok(json!({"ok":true,"monitor":{"monitorId":"m1"}})) })
    }
    fn script_monitor_list(
        &self,
        workspace_id: WorkspaceId,
        agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<Value>> {
        self.script_monitor_calls
            .lock()
            .unwrap()
            .push(json!({"workspaceId":workspace_id,"agentId":agent_id}));
        Box::pin(async { Ok(json!({"monitors":[{"monitorId":"m1"}]})) })
    }
    fn script_monitor_cancel(
        &self,
        workspace_id: WorkspaceId,
        monitor_id: String,
        owner: Option<AgentId>,
        stop_run: bool,
    ) -> BoxFuture<'_, Result<Value>> {
        self.script_monitor_calls.lock().unwrap().push(json!({"workspaceId":workspace_id,"owner":owner,"monitorId":monitor_id,"stopRun":stop_run}));
        Box::pin(async { Ok(json!({"ok":true,"monitor":{"monitorId":"m1","state":"cancelled"}})) })
    }

    fn script_start(&self, _id: WorkspaceId, script_id: String) -> BoxFuture<'_, Result<Value>> {
        self.script_start_calls.lock().unwrap().push(script_id);
        Box::pin(async { Ok(json!({ "ok": true, "scriptId": "s-1", "runId": "run-1" })) })
    }

    fn script_start_monitor(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        script_id: String,
        run_id: String,
    ) -> BoxFuture<'_, Result<Value>> {
        self.script_start_monitor_calls.lock().unwrap().push(
            json!({"workspaceId":workspace_id,"agentId":agent_id,"scriptId":script_id,"runId":run_id}),
        );
        Box::pin(async { Ok(json!({"ok":true,"monitor":{"monitorId":"m-auto","state":"active"}})) })
    }

    fn script_output(
        &self,
        _id: WorkspaceId,
        script_id: String,
        max_lines: Option<i64>,
        _paginate: Option<bool>,
        _page_token: Option<String>,
    ) -> BoxFuture<'_, Result<Value>> {
        self.script_output_calls
            .lock()
            .unwrap()
            .push((script_id, max_lines));
        Box::pin(async { Ok(json!("output body")) })
    }

    fn script_run(
        &self,
        _id: WorkspaceId,
        script_id: String,
        _max_lines: Option<i64>,
        timeout_seconds: Option<i64>,
    ) -> BoxFuture<'_, Result<Value>> {
        self.script_run_calls
            .lock()
            .unwrap()
            .push((script_id, timeout_seconds));
        Box::pin(async { Ok(json!({ "exitCode": 0, "output": "" })) })
    }

    fn terminal_list(&self, _id: WorkspaceId) -> BoxFuture<'_, Result<Value>> {
        *self.terminal_list_calls.lock().unwrap() += 1;
        Box::pin(async {
            Ok(json!({
                "terminals": [{ "id": "t-1", "name": "Terminal" }],
                "daemonBootId": "boot-fixed",
            }))
        })
    }

    fn terminal_read_output(
        &self,
        _id: WorkspaceId,
        terminal_id: String,
        max_lines: Option<i64>,
        _paginate: Option<bool>,
        _page_token: Option<String>,
    ) -> BoxFuture<'_, Result<Value>> {
        self.terminal_read_calls
            .lock()
            .unwrap()
            .push((terminal_id, max_lines));
        Box::pin(async { Ok(json!("terminal output")) })
    }

    fn file_read(
        &self,
        _id: WorkspaceId,
        path: String,
        _caller_agent_id: Option<AgentId>,
        _git_root_id: Option<intent_core::WorkspaceGitRootId>,
    ) -> BoxFuture<'_, Result<Value>> {
        self.file_read_calls.lock().unwrap().push(path.clone());
        Box::pin(async move {
            if path == "outside/../oob" {
                return Err(Error::InvalidParams(
                    "Access denied: path outside workspace".to_string(),
                ));
            }
            Ok(json!(format!("contents of {path}")))
        })
    }

    fn file_write(
        &self,
        _id: WorkspaceId,
        path: String,
        content: String,
        _caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<Value>> {
        self.file_write_calls
            .lock()
            .unwrap()
            .push((path.clone(), content.clone()));
        Box::pin(async move { Ok(json!({ "ok": true, "path": path, "size": content.len() })) })
    }

    fn file_list(
        &self,
        _id: WorkspaceId,
        path: String,
        _caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<Value>> {
        self.file_list_calls.lock().unwrap().push(path);
        Box::pin(async { Ok(json!([{ "name": "a.txt", "type": "file" }])) })
    }

    fn file_delete(
        &self,
        _id: WorkspaceId,
        path: String,
        _caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<Value>> {
        self.file_delete_calls.lock().unwrap().push(path.clone());
        Box::pin(async move { Ok(json!({ "ok": true, "path": path, "deleted": true })) })
    }

    fn file_mkdir(
        &self,
        _id: WorkspaceId,
        path: String,
        _caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<Value>> {
        self.file_mkdir_calls.lock().unwrap().push(path.clone());
        Box::pin(async move { Ok(json!({ "ok": true, "path": path, "created": true })) })
    }

    fn file_rename(
        &self,
        _id: WorkspaceId,
        old_path: String,
        new_path: String,
        _caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<Value>> {
        self.file_rename_calls
            .lock()
            .unwrap()
            .push((old_path.clone(), new_path.clone()));
        Box::pin(async move {
            Ok(json!({
                "ok": true, "oldPath": old_path, "newPath": new_path,
                "renamed": true, "isDirectory": false,
            }))
        })
    }

    fn file_publish(
        &self,
        ws: WorkspaceId,
        _caller_agent_id: Option<AgentId>,
        path: String,
        original_name: Option<String>,
        mime_type: Option<String>,
    ) -> BoxFuture<'_, Result<Value>> {
        self.file_publish_calls.lock().unwrap().push((
            path.clone(),
            original_name.clone(),
            mime_type.clone(),
        ));
        Box::pin(async move {
            let name = original_name.unwrap_or_else(|| {
                std::path::Path::new(&path)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("artifact")
                    .to_string()
            });
            let url = format!("workspace-asset://{}/pub-1.pdf", ws.0);
            Ok(json!({
                "assetId": "pub-1.pdf",
                "url": url,
                "originalName": name,
                "mimeType": mime_type.unwrap_or_else(|| "application/pdf".to_string()),
                "size": 42,
                "markdownLink": format!("[{name}]({url})"),
            }))
        })
    }
}

fn server() -> (WorkspaceMcpServer, Arc<FakeApi>) {
    let api = Arc::new(FakeApi::default());
    let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("ws-1"));
    (srv, api)
}

fn server_with_caller(caller: &str) -> (WorkspaceMcpServer, Arc<FakeApi>) {
    let api = Arc::new(FakeApi::default());
    let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("ws-1"))
        .with_caller_agent_id(Some(AgentId::from_string(caller)));
    (srv, api)
}

async fn call(srv: &WorkspaceMcpServer, code: &str) -> Value {
    srv.handle_message(&json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {
            "name": "workspace_api",
            "arguments": { "code": code, "summary": "wsapi5 unit test" }
        }
    }))
    .await
    .expect("tools/call must produce a response")
}

fn body(resp: &Value) -> Value {
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    serde_json::from_str(text).expect("workspace_api body must be JSON")
}

fn text(resp: &Value) -> String {
    resp["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .to_string()
}

// ============================================================================
// workspace.*
// ============================================================================

#[tokio::test]
async fn workspace_details_returns_reference_shape() {
    let (srv, _api) = server();
    let resp = call(&srv, "return await ws.workspace.details();").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let v = body(&resp);
    assert_eq!(v["id"], json!("ws-1"));
    assert_eq!(v["title"], json!("Hello"));
    assert_eq!(v["hasTitle"], json!(true));
    assert_eq!(v["branch"], json!("main"));
    assert_eq!(v["repositoryName"], json!("intentd"));
    assert_eq!(v["tags"], json!(["red"]));
    // No setup record (the trait default): `unknown`, optional fields omitted.
    assert_eq!(v["setupStatus"], json!({ "state": "unknown" }));
}

/// A plain-folder workspace has no branch (§5.1): `details()` omits the key,
/// while a git workspace keeps it (see `workspace_details_returns_reference_shape`).
#[tokio::test]
async fn workspace_details_omits_branch_for_plain_folders() {
    let (srv, api) = server();
    *api.workspace_variant.lock().unwrap() = WorkspaceVariant::PlainFolder;
    let resp = call(&srv, "return await ws.workspace.details();").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let v = body(&resp);
    assert!(v.get("branch").is_none(), "branch omitted: {v}");
    assert_eq!(v["title"], json!("Notes"));
    assert_eq!(v["repositoryName"], json!("notes"));
}

#[tokio::test]
async fn workspace_details_not_found_returns_defaults() {
    let (srv, api) = server();
    *api.workspace_variant.lock().unwrap() = WorkspaceVariant::NotFound;
    let resp = call(&srv, "return await ws.workspace.details();").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let v = body(&resp);
    assert_eq!(v["hasTitle"], json!(false));
    assert_eq!(v["title"], json!("(untitled)"));
    assert_eq!(v["setupStatus"], json!({ "state": "unknown" }));
}

/// `details().setupStatus` surfaces the daemon-owned setup state verbatim:
/// a `running` record carries `terminalId` / `startedAt` and omits the
/// terminal-only fields; a `failed` record carries the exit code and
/// `finishedAt`. No field is ever emitted as `null`.
#[tokio::test]
async fn workspace_details_surfaces_setup_status() {
    let (srv, api) = server();
    let mut running = WorkspaceSetupStatus::new(WorkspaceSetupState::Running);
    running.terminal_id = Some("term-7".to_string());
    running.started_at = Some("2026-01-01T00:00:00Z".to_string());
    *api.setup_status.lock().unwrap() = Some(running);
    let resp = call(&srv, "return await ws.workspace.details();").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let v = body(&resp);
    assert_eq!(
        v["setupStatus"],
        json!({
            "state": "running",
            "terminalId": "term-7",
            "startedAt": "2026-01-01T00:00:00Z",
        })
    );

    let mut failed = WorkspaceSetupStatus::new(WorkspaceSetupState::Failed);
    failed.exit_code = Some(3);
    failed.terminal_id = Some("term-7".to_string());
    failed.started_at = Some("2026-01-01T00:00:00Z".to_string());
    failed.finished_at = Some("2026-01-01T00:00:05Z".to_string());
    *api.setup_status.lock().unwrap() = Some(failed);
    let resp = call(&srv, "return await ws.workspace.details();").await;
    let v = body(&resp);
    assert_eq!(v["setupStatus"]["state"], json!("failed"));
    assert_eq!(v["setupStatus"]["exitCode"], json!(3));
    assert_eq!(
        v["setupStatus"]["finishedAt"],
        json!("2026-01-01T00:00:05Z")
    );

    // The field also rides the not-found fallback shape.
    *api.setup_status.lock().unwrap() =
        Some(WorkspaceSetupStatus::new(WorkspaceSetupState::Pending));
    *api.workspace_variant.lock().unwrap() = WorkspaceVariant::NotFound;
    let resp = call(&srv, "return await ws.workspace.details();").await;
    let v = body(&resp);
    assert_eq!(v["setupStatus"], json!({ "state": "pending" }));
}

#[tokio::test]
async fn workspace_set_title_skips_when_already_titled() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.workspace.setTitle('Whatever');").await;
    let v = body(&resp);
    assert_eq!(v["skipped"], json!(true));
    assert_eq!(v["title"], json!("Hello"));
    assert!(v["hint"]
        .as_str()
        .is_some_and(|h| h.contains("{ userRequested: true }")));
    assert!(api.update_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_set_title_updates_when_auto_titled() {
    let (srv, api) = server();
    *api.workspace_variant.lock().unwrap() = WorkspaceVariant::AutoTitled;
    let resp = call(&srv, "return await ws.workspace.setTitle(' New Name ');").await;
    let v = body(&resp);
    assert_eq!(v["ok"], json!(true));
    assert_eq!(v["title"], json!("New Name"));
    let calls = api.update_calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].title.as_deref(), Some("New Name"));
}

#[tokio::test]
async fn workspace_set_title_user_requested_renames_titled_workspace() {
    let (srv, api) = server();
    let resp = call(
        &srv,
        "return await ws.workspace.setTitle(' Renamed ', { userRequested: true });",
    )
    .await;
    let v = body(&resp);
    assert_eq!(v["ok"], json!(true));
    assert_eq!(v.get("skipped"), None);
    assert_eq!(v["title"], json!("Renamed"));
    let calls = api.update_calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].title.as_deref(), Some("Renamed"));
}

/// First-turn auto-naming passes no option (or `userRequested: false`), so a
/// named workspace keeps its title either way.
#[tokio::test]
async fn workspace_set_title_without_user_request_keeps_existing_title() {
    let (srv, api) = server();
    for code in [
        "return await ws.workspace.setTitle('Auto name', {});",
        "return await ws.workspace.setTitle('Auto name', { userRequested: false });",
    ] {
        let v = body(&call(&srv, code).await);
        assert_eq!(v["skipped"], json!(true), "{code}");
        assert_eq!(v["title"], json!("Hello"), "{code}");
    }
    assert!(api.update_calls.lock().unwrap().is_empty());
}

/// The options object cannot smuggle a different title past the positional one.
#[tokio::test]
async fn workspace_set_title_positional_title_wins_over_options() {
    let (srv, api) = server();
    let resp = call(
        &srv,
        "return await ws.workspace.setTitle('Real', { userRequested: true, title: 'Other' });",
    )
    .await;
    assert_eq!(body(&resp)["title"], json!("Real"));
    assert_eq!(
        api.update_calls.lock().unwrap()[0].title.as_deref(),
        Some("Real")
    );
}

#[tokio::test]
async fn workspace_set_title_rejects_non_boolean_user_requested() {
    let (srv, api) = server();
    let resp = call(
        &srv,
        "return await ws.workspace.setTitle('X', { userRequested: 'yes' });",
    )
    .await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("`userRequested` must be a boolean"));
    assert!(api.update_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_set_title_rejects_unknown_option() {
    let (srv, api) = server();
    let resp = call(
        &srv,
        "return await ws.workspace.setTitle('X', { userRequest: true });",
    )
    .await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("unknown setTitle option `userRequest`"));
    assert!(api.update_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_set_title_empty_errors() {
    let (srv, _api) = server();
    let resp = call(&srv, "return await ws.workspace.setTitle('   ');").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("title is required"));
}

#[tokio::test]
async fn workspace_set_status_message_clears_on_empty() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.workspace.setStatusMessage('');").await;
    let v = body(&resp);
    assert_eq!(v["ok"], json!(true));
    assert_eq!(v["statusMessage"], Value::Null);
    assert_eq!(api.update_calls.lock().unwrap().len(), 1);
    // `ws.workspace.details()` after the clear must surface `null`, not
    // `""` — the empty-string-vs-null representation only shows up on the
    // read-back path, so pin it here so regressions in either services'
    // update normalization or the binding's `details` shaping get caught.
    let after = call(&srv, "return await ws.workspace.details();").await;
    let d = body(&after);
    assert_eq!(d["statusMessage"], Value::Null);
}

#[tokio::test]
async fn workspace_set_status_message_writes_work_done() {
    // Each agent status update writes the declared `workDone` flag: `true`
    // only with `done: true`, `false` otherwise, so a later update that does
    // not say done clears it (§5.1 `Workspace.workDone`).
    let (srv, api) = server();
    let resp = call(
        &srv,
        "return await ws.workspace.setStatusMessage('Audit is done.', { done: true });",
    )
    .await;
    let v = body(&resp);
    assert_eq!(v["workDone"], json!(true));
    let resp = call(
        &srv,
        "return await ws.workspace.setStatusMessage('Fixing a bug.');",
    )
    .await;
    let v = body(&resp);
    assert_eq!(v["workDone"], json!(false));
    let calls = api.update_calls.lock().unwrap();
    assert_eq!(calls[0].work_done, Some(true));
    assert_eq!(calls[1].work_done, Some(false));
}

#[tokio::test]
async fn workspace_set_status_message_done_needs_a_message() {
    let (srv, api) = server();
    let resp = call(
        &srv,
        "return await ws.workspace.setStatusMessage('', { done: true });",
    )
    .await;
    assert_eq!(body(&resp)["workDone"], json!(false));
    assert_eq!(api.update_calls.lock().unwrap()[0].work_done, Some(false));
}

#[tokio::test]
async fn workspace_set_status_message_rejects_non_boolean_done() {
    let (srv, api) = server();
    let resp = call(
        &srv,
        "return await ws.workspace.setStatusMessage('Done.', { done: 'yes' });",
    )
    .await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("`done` must be a boolean"));
    assert!(api.update_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_details_normalizes_legacy_empty_status_message() {
    // Rows persisted before the services-layer clear normalization (or by
    // any other writer that still emits `""` / whitespace) can carry an
    // empty string on read. The `details` binding must normalize on read
    // so the documented clear contract (`empty/null ⇒ null`) still holds
    // for legacy data. Seed the fake with an empty override and assert
    // the read-back is `null`; repeat for a whitespace-only value.
    let (srv, api) = server();
    *api.status_message_state.lock().unwrap() = Some(Some(String::new()));
    let resp = call(&srv, "return await ws.workspace.details();").await;
    let d = body(&resp);
    assert_eq!(d["statusMessage"], Value::Null);

    *api.status_message_state.lock().unwrap() = Some(Some("   \t".to_string()));
    let resp = call(&srv, "return await ws.workspace.details();").await;
    let d = body(&resp);
    assert_eq!(d["statusMessage"], Value::Null);
}

#[tokio::test]
async fn workspace_set_status_message_over_length_errors() {
    let (srv, _api) = server();
    let code = "return await ws.workspace.setStatusMessage('a'.repeat(1000));";
    let resp = call(&srv, code).await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("500 characters or fewer"));
}

#[tokio::test]
async fn workspace_set_status_message_counts_chars_not_bytes() {
    // The 500 cap is a *character* limit per the FE contract
    // (`WORKSPACE_STATUS_MESSAGE_MAX_LENGTH` in `src/shared/types.ts`).
    // A string with 500 multi-byte characters (here 4-byte per char) must
    // pass — earlier byte-length code would reject at ~125 chars.
    let (srv, _api) = server();
    let code = "return await ws.workspace.setStatusMessage('🙂'.repeat(500));";
    let resp = call(&srv, code).await;
    assert_eq!(resp["result"]["isError"], json!(false), "{}", text(&resp));
}

#[tokio::test]
async fn workspace_set_status_image_saves_asset_and_updates_workspace() {
    let (srv, api) = server();
    let code = "return await ws.workspace.setStatusImage({ data: 'aGVsbG8=', mimeType: 'image/png', originalName: 'shot.png' });";
    let resp = call(&srv, code).await;
    let v = body(&resp);
    assert_eq!(v["ok"], json!(true));
    assert_eq!(v["statusImageAssetId"], json!("asset-123"));
    assert_eq!(v["url"], json!("workspace-asset://asset-123"));
    let saves = api.save_asset_calls.lock().unwrap();
    assert_eq!(saves.len(), 1);
    assert_eq!(saves[0].0, "aGVsbG8=");
    assert_eq!(saves[0].1, "image/png");
    assert_eq!(saves[0].2.as_deref(), Some("shot.png"));
    let updates = api.update_calls.lock().unwrap();
    assert_eq!(updates.len(), 1);
    assert_eq!(
        updates[0].status_image_asset_id,
        Some(Some("asset-123".to_string()))
    );
}

#[tokio::test]
async fn workspace_set_status_image_null_clears() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.workspace.setStatusImage(null);").await;
    let v = body(&resp);
    assert_eq!(v["ok"], json!(true));
    assert_eq!(v["statusImageAssetId"], Value::Null);
    assert!(api.save_asset_calls.lock().unwrap().is_empty());
    let updates = api.update_calls.lock().unwrap();
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].status_image_asset_id, Some(None));
}

#[tokio::test]
async fn workspace_set_status_image_no_arg_errors_instead_of_clearing() {
    // A clear is destructive: the prelude's JSON.stringify drops `undefined`
    // keys, so a bare `setStatusImage()` must error — only explicit `null`
    // clears.
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.workspace.setStatusImage();").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("image is required"));
    assert!(api.save_asset_calls.lock().unwrap().is_empty());
    assert!(api.update_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_set_status_image_requires_data() {
    let (srv, api) = server();
    let code = "return await ws.workspace.setStatusImage({ mimeType: 'image/png' });";
    let resp = call(&srv, code).await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("image.data (base64) is required"));
    assert!(api.save_asset_calls.lock().unwrap().is_empty());
    assert!(api.update_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_set_status_image_rejects_non_image_mime() {
    let (srv, api) = server();
    let code =
        "return await ws.workspace.setStatusImage({ data: 'aGVsbG8=', mimeType: 'text/plain' });";
    let resp = call(&srv, code).await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("must be an image/* type"));
    assert!(api.save_asset_calls.lock().unwrap().is_empty());
    assert!(api.update_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_set_agent_name_requires_caller_context() {
    let (srv, _api) = server();
    let resp = call(&srv, "return await ws.workspace.setAgentName('Fresh');").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("Could not determine agent ID"));
}

#[tokio::test]
async fn workspace_set_agent_name_forwards_caller_id() {
    let (srv, api) = server_with_caller("agent-42");
    let resp = call(&srv, "return await ws.workspace.setAgentName('Fresh');").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let calls = api.rename_calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "agent-42");
    assert_eq!(calls[0].1, "Fresh");
    assert!(calls[0].2);
}

#[tokio::test]
async fn workspace_context_reports_unavailable_in_port() {
    let (srv, _api) = server();
    let resp = call(&srv, "return await ws.workspace.context();").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("not yet available in this daemon port"));
}

#[tokio::test]
async fn workspace_reference_docs_reports_unavailable_in_port() {
    let (srv, _api) = server();
    let resp = call(&srv, "return await ws.workspace.referenceDocs('x');").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("not yet available in this daemon port"));
}

#[tokio::test]
async fn workspace_timeline_reports_unavailable_in_port() {
    let (srv, _api) = server();
    let resp = call(&srv, "return await ws.workspace.timeline();").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("not yet available in this daemon port"));
}

#[tokio::test]
async fn workspace_emit_notification_reports_unavailable_in_port() {
    let (srv, _api) = server();
    let resp = call(&srv, "return await ws.workspace.emitNotification('t','m');").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("not yet available in this daemon port"));
}

/// Minimal [`AgentLite`] for seeding the fake's `agent_list` — only `id`,
/// `name`, `status`, and `is_responding` matter to the archive guardrail.
fn agent_lite(id: &str, name: &str, status: AgentStatus, is_responding: bool) -> AgentLite {
    AgentLite {
        digest_truncated: false,
        last_agent_response_truncated: false,
        last_user_message_truncated: false,
        harness_version: intent_core::CURRENT_HARNESS_VERSION.to_string(),
        harness_features: None,
        node_id: None,
        lease_id: None,
        node_name: None,
        placement: None,
        effective_isolation: None,
        placement_error: None,
        cloud_start: None,
        submodules: None,
        setup: None,
        id: AgentId::from_string(id),
        workspace_id: WorkspaceId::from_string("ws-1"),
        parent_agent_id: None,
        backend_session_id: None,
        acp_session_id: None,
        name: name.to_string(),
        name_explicitly_set: false,
        model: None,
        reasoning_effort: None,
        effort_levels: None,
        provider: None,
        status,
        is_active: false,
        is_streaming: false,
        is_processing: false,
        is_responding,
        is_waiting_on_tool: false,
        is_waiting_for_other_agents: false,
        waiting_for_agent_ids: vec![],
        waiting_on_hooks: vec![],
        waiting_on_pr_monitors: vec![],
        waiting_on_script_monitors: vec![],
        turn_in_flight: false,
        steerable: false,
        last_stream_activity_at: None,
        context_usage: None,
        compactable: false,
        stats: None,
        created_at: "2026-01-01T00:00:00Z".to_string(),
        updated_at: "2026-01-01T00:00:00Z".to_string(),
        last_activity: None,
        message_count: 0,
        last_agent_response: None,
        last_user_message: None,
        last_message_role: None,
        last_message_id: None,
        last_tool_use: None,
        digest: None,
        context_references: None,
        file_blocks: None,
        stop_reason: None,
        stop_reason_timestamp: None,
        stop_reason_error_code: None,
        stop_reason_provider_id: None,
        session_corrupted: false,
        pending_delete_at: None,
        using_earlier_profile_settings: false,
        provider_replacement_required: None,
        retired_at: None,
        notifications_muted: false,
        pinned: false,
        effective_permission_policy: None,
        permission_policy: None,
        auto_approve_proposed_workspaces: false,
        goal: None,
        goal_set_by: None,
        metadata: AgentMetadata {
            attention_request_reason_truncated: false,
            completion_report_truncated: false,
            is_background: false,
            specialist: None,
            created_by_agent_id: None,
            task_note_id: None,
            completion_report: None,
            completion_report_timestamp: None,
            attention_request_kind: None,
            attention_request_reason: None,
            attention_request_timestamp: None,
            delegation_depth: None,
            dismissed_questions_message_id: None,
            pending_questions_message_id: None,
            pending_proposals: Vec::new(),
            proposal_resolutions: serde_json::Map::new(),
            proposal_created_workspaces: serde_json::Map::new(),
            secret_request_resolutions: serde_json::Map::new(),
            last_seen_message_id: None,
            is_initial_agent: None,
            sponsor_agent_id: None,
            chief_prompt_version: None,
        },
    }
}

fn chief_server() -> (WorkspaceMcpServer, Arc<FakeApi>) {
    let api = Arc::new(FakeApi::default());
    let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string(CHIEF_WORKSPACE_ID));
    (srv, api)
}

#[tokio::test]
async fn workspace_archive_happy_path() {
    // The calling agent itself is mid-turn (isResponding) but must be
    // excluded from the guardrail.
    let (srv, api) = server_with_caller("agent-self");
    *api.agents.lock().unwrap() = vec![
        agent_lite("agent-self", "Me", AgentStatus::Active, true),
        agent_lite("agent-done", "Done", AgentStatus::Completed, false),
        agent_lite("agent-idle", "Idle", AgentStatus::RuntimeIdle, false),
    ];
    let resp = call(&srv, "return await ws.workspace.archive();").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let v = body(&resp);
    assert_eq!(v["ok"], json!(true));
    assert_eq!(v["status"], json!("Archived"));
    assert_eq!(v["archivedAt"], json!("2026-02-02T00:00:00Z"));
    assert_eq!(
        *api.archive_calls.lock().unwrap(),
        vec![("ws-1".to_string(), Some("agent-self".to_string()))],
        "the calling agent rides along so the sweep does not interrupt it"
    );
}

#[tokio::test]
async fn workspace_unarchive_happy_path() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.workspace.unarchive();").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let v = body(&resp);
    assert_eq!(v["ok"], json!(true));
    assert_eq!(v["status"], json!("Active"));
    assert!(v.get("archivedAt").is_none());
    assert_eq!(
        *api.unarchive_calls.lock().unwrap(),
        vec!["ws-1".to_string()]
    );
}

#[tokio::test]
async fn workspace_archive_refuses_when_other_agents_running() {
    let (srv, api) = server_with_caller("agent-self");
    *api.agents.lock().unwrap() = vec![
        agent_lite("agent-self", "Me", AgentStatus::Active, true),
        agent_lite("agent-busy", "Busy Worker", AgentStatus::Active, true),
        agent_lite("agent-queued", "Queued One", AgentStatus::Pending, false),
    ];
    let resp = call(&srv, "return await ws.workspace.archive();").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    let msg = text(&resp);
    assert!(msg.contains("Cannot archive"), "message: {msg}");
    assert!(msg.contains("Busy Worker (agent-busy)"), "message: {msg}");
    assert!(msg.contains("Queued One (agent-queued)"), "message: {msg}");
    assert!(
        !msg.contains("agent-self"),
        "caller must be excluded: {msg}"
    );
    assert!(api.archive_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_archive_refuses_in_chief_workspace() {
    let (srv, api) = chief_server();
    let resp = call(&srv, "return await ws.workspace.archive();").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("Assistant"));
    assert!(api.archive_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_unarchive_refuses_in_chief_workspace() {
    let (srv, api) = chief_server();
    let resp = call(&srv, "return await ws.workspace.unarchive();").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("Assistant"));
    assert!(api.unarchive_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_set_status_image_refuses_in_chief_workspace() {
    let (srv, api) = chief_server();
    let code =
        "return await ws.workspace.setStatusImage({ data: 'aGVsbG8=', mimeType: 'image/png' });";
    let resp = call(&srv, code).await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("Assistant"));
    assert!(api.save_asset_calls.lock().unwrap().is_empty());
    assert!(api.update_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_archive_not_found_errors() {
    let (srv, api) = server();
    *api.workspace_variant.lock().unwrap() = WorkspaceVariant::NotFound;
    let resp = call(&srv, "return await ws.workspace.archive();").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("not found"));
}

// ============================================================================
// git.*
// ============================================================================

#[tokio::test]
async fn git_commit_requires_caller_context() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.git.commit('feat: x');").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("No agent context available"));
    assert!(api.agent_commit_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn git_commit_returns_file_count_shape() {
    let (srv, api) = server_with_caller("agent-9");
    let resp = call(
        &srv,
        "return await ws.git.commit('feat: x', { userRequested: true });",
    )
    .await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let v = body(&resp);
    assert_eq!(v["hash"], json!("def456"));
    assert_eq!(v["fileCount"], json!(2));
    assert_eq!(v["savedTo"], json!("workspace"));
    let calls = api.agent_commit_calls.lock().unwrap();
    assert_eq!(calls[0].1.as_deref(), Some("agent-9"));
    assert!(calls[0].2);
    assert!(calls[0].3.is_none());
}

#[tokio::test]
async fn git_commit_defaults_user_requested_to_false() {
    let (srv, api) = server_with_caller("agent-9");
    let resp = call(&srv, "return await ws.git.commit('feat: x');").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let calls = api.agent_commit_calls.lock().unwrap();
    assert_eq!(calls[0].0, "feat: x");
    assert!(!calls[0].2);
}

#[tokio::test]
async fn git_commit_forwards_git_root_id() {
    let (srv, api) = server_with_caller("agent-9");
    let resp = call(
        &srv,
        "return await ws.git.commit('feat: x', { gitRootId: 'gitroot-7', files: ['a.txt'] });",
    )
    .await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let calls = api.agent_commit_calls.lock().unwrap();
    assert_eq!(calls[0].3.as_deref(), Some("gitroot-7"));
}

#[tokio::test]
async fn git_commit_treats_blank_git_root_id_as_absent() {
    // Empty/whitespace `gitRootId` maps to the primary-worktree behavior,
    // matching the §5.6 reads' boundary parse.
    let (srv, api) = server_with_caller("agent-9");
    for (i, blank) in ["''", "'   '"].iter().enumerate() {
        let code = format!("return await ws.git.commit('feat: x', {{ gitRootId: {blank} }});");
        let resp = call(&srv, &code).await;
        assert_eq!(resp["result"]["isError"], json!(false), "gitRootId {blank}");
        let calls = api.agent_commit_calls.lock().unwrap();
        assert!(calls[i].3.is_none(), "gitRootId {blank} must forward None");
    }
}

#[tokio::test]
async fn git_removed_methods_error_as_unknown() {
    // The read/stage/merge-check `ws.git.*` surface (and the old staged-only
    // commit's `agentCommit` spelling) was removed in favor of the plain
    // `git` CLI; raw `host({...})` frames for the old methods must fail with
    // the standard unknown-binding error.
    let (srv, api) = server_with_caller("agent-9");
    for method in ["status", "stage", "agentCommit", "checkMergeConflicts"] {
        let code =
            format!("return await host({{ method: 'git.{method}', args: {{ message: 'm' }} }});");
        let resp = call(&srv, &code).await;
        assert_eq!(resp["result"]["isError"], json!(true), "git.{method}");
        assert!(
            text(&resp).contains(&format!("unknown method `git.{method}`")),
            "git.{method} must surface the unknown-binding error"
        );
    }
    assert!(api.agent_commit_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn git_register_root_requires_caller_context() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.git.registerRoot('/tmp/sub');").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("No agent context available"));
    assert!(api.git_root_register_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn git_register_root_passes_path_and_caller() {
    let (srv, api) = server_with_caller("agent-9");
    let resp = call(&srv, "return await ws.git.registerRoot('/tmp/sub');").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let v = body(&resp);
    assert_eq!(v["id"], json!("gitroot-1"));
    assert_eq!(v["path"], json!("/tmp/sub"));
    assert_eq!(v["source"], json!("agent"));
    let calls = api.git_root_register_calls.lock().unwrap();
    assert_eq!(calls[0], ("/tmp/sub".to_string(), "agent-9".to_string()));
}

#[tokio::test]
async fn git_register_root_requires_path() {
    let (srv, api) = server_with_caller("agent-9");
    let resp = call(&srv, "return await ws.git.registerRoot();").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("path is required"));
    assert!(api.git_root_register_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn git_unregister_root_passes_path() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.git.unregisterRoot('/tmp/sub');").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let v = body(&resp);
    assert_eq!(v["ok"], json!(true));
    assert_eq!(v["gitRootId"], json!("gitroot-1"));
    assert_eq!(
        *api.git_root_unregister_calls.lock().unwrap(),
        vec!["/tmp/sub".to_string()]
    );
}

#[tokio::test]
async fn git_list_roots_unwraps_envelope() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.git.listRoots();").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let v = body(&resp);
    let roots = v.as_array().expect("bare array, envelope unwrapped");
    assert_eq!(roots.len(), 1);
    assert_eq!(roots[0]["id"], json!("gitroot-1"));
    assert_eq!(*api.git_root_list_calls.lock().unwrap(), 1);
}

// ============================================================================
// script.*
// ============================================================================

#[tokio::test]
async fn script_list_returns_array() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.script.list();").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let arr = body(&resp);
    assert_eq!(arr.as_array().unwrap().len(), 1);
    assert_eq!(*api.script_list_calls.lock().unwrap(), 1);
}

#[tokio::test]
async fn script_create_forwards_positional_signature() {
    let (srv, api) = server();
    let code = r"
        return await ws.script.create('dev', 'pnpm dev', 'service', {
            cwd: 'app',
            env: { PORT: '3000' },
            category: 'dev',
            autoStart: true,
            scriptId: 's-1',
        });
    ";
    let resp = call(&srv, code).await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let calls = api.script_create_calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    let p = &calls[0];
    assert_eq!(p.name, "dev");
    assert_eq!(p.command, "pnpm dev");
    assert_eq!(p.cwd.as_deref(), Some("app"));
    let env: BTreeMap<String, String> = [("PORT".to_string(), "3000".to_string())]
        .into_iter()
        .collect();
    assert_eq!(p.env.as_ref(), Some(&env));
    assert_eq!(p.category.as_deref(), Some("dev"));
    assert_eq!(p.auto_start, Some(true));
    assert_eq!(p.script_id.as_deref(), Some("s-1"));
}

#[tokio::test]
async fn script_create_rejects_non_string_env_value() {
    // `ScriptCreateParams.env` is `BTreeMap<String, String>` — a numeric
    // value must surface an input error rather than being silently
    // dropped (previously `filter_map(Value::as_str)` turned
    // `{ PORT: 3000 }` into `{}`).
    let (srv, api) = server();
    let code = "return await ws.script.create('n', 'c', 'service', { env: { PORT: 3000 } });";
    let resp = call(&srv, code).await;
    assert_eq!(resp["result"]["isError"], json!(true));
    let t = text(&resp);
    assert!(
        t.contains("env.PORT") && t.contains("string"),
        "unexpected: {t}"
    );
    assert!(api.script_create_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn script_create_rejects_non_object_env() {
    // A non-object `env` (previously coerced to `None` via
    // `and_then(Value::as_object)`) must be an input error.
    let (srv, api) = server();
    let code = "return await ws.script.create('n', 'c', 'service', { env: 'PORT=3000' });";
    let resp = call(&srv, code).await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("env must be an object"));
    assert!(api.script_create_calls.lock().unwrap().is_empty());
}

/// A daemon refusal (here the write-time size cap) reaches the agent as a
/// tool error carrying the daemon's message, naming the field and limit.
#[tokio::test]
async fn script_create_surfaces_the_daemon_size_cap_error() {
    let (srv, api) = server();
    let message = "script.create: `name` is 4097 bytes; the limit is 4096 bytes (UTF-8)";
    *api.script_create_error.lock().unwrap() = Some(message.to_string());
    let resp = call(&srv, "return await ws.script.create('n', 'c', 'command');").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    let t = text(&resp);
    assert!(t.contains(message), "unexpected error: {t}");
}

#[tokio::test]
async fn script_create_rejects_invalid_mode() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.script.create('n', 'c', 'daemon');").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    // The error string contains the reference's `"service"`/`"command"`
    // quoted literals; check the stable prose fragment either side of them.
    let t = text(&resp);
    assert!(t.contains("mode must be"), "unexpected error: {t}");
    assert!(
        t.contains("service") && t.contains("command"),
        "unexpected: {t}"
    );
    assert!(api.script_create_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn script_start_forwards_script_id() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.script.start('s-1');").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    assert_eq!(api.script_start_calls.lock().unwrap()[0], "s-1");
}

#[tokio::test]
async fn script_start_by_agent_arms_monitor_and_reports_it() {
    let (srv, api) = server_with_caller("agent-7");
    let resp = call(&srv, "return await ws.script.start('s-1');").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    assert_eq!(
        *api.script_start_monitor_calls.lock().unwrap(),
        vec![json!({"workspaceId":"ws-1","agentId":"agent-7","scriptId":"s-1","runId":"run-1"})]
    );
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("m-auto"),
        "start reply carries autoMonitor: {text}"
    );
}

#[tokio::test]
async fn script_start_without_agent_caller_arms_no_monitor() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.script.start('s-1');").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    assert!(api.script_start_monitor_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn script_output_forwards_max_lines() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.script.output('s-1', 42);").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    assert_eq!(api.script_output_calls.lock().unwrap()[0].1, Some(42));
}

#[tokio::test]
async fn script_run_accepts_timeout_alias() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.script.run('s-1', { timeout: 7 });").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    assert_eq!(api.script_run_calls.lock().unwrap()[0].1, Some(7));
}

#[tokio::test]
async fn script_run_rejects_timeout_above_eval_budget_before_spawning() {
    // A wait longer than the eval budget would be aborted by the transport
    // while the process kept running (monorepo#4703): refuse it up front,
    // naming the ceiling and the start + monitor + output pattern.
    let (srv, api) = server();
    let resp = call(
        &srv,
        "return await ws.script.run('s-1', { timeoutSeconds: 600 });",
    )
    .await;
    assert_eq!(resp["result"]["isError"], json!(true));
    let t = text(&resp);
    assert!(t.contains("timeoutSeconds 600 exceeds"), "unexpected: {t}");
    assert!(t.contains("ceiling 25s, budget 30s"), "unexpected: {t}");
    assert!(t.contains("ws.script.start"), "unexpected: {t}");
    assert!(t.contains("ws.script.monitor"), "unexpected: {t}");
    assert!(t.contains("required ttlMs"), "unexpected: {t}");
    assert!(t.contains("ws.script.output"), "unexpected: {t}");
    assert!(
        api.script_run_calls.lock().unwrap().is_empty(),
        "no process may be started for a rejected timeout"
    );
}

#[tokio::test]
async fn script_run_rejects_timeout_alias_above_eval_budget() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.script.run('s-1', { timeout: 26 });").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("timeoutSeconds 26 exceeds"));
    assert!(api.script_run_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn script_run_omitted_timeout_defaults_to_ceiling() {
    // `None` makes the service layer wait unbounded, so the default is
    // pinned to the ceiling to keep `timedOut` reachable within the budget.
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.script.run('s-1');").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    assert_eq!(api.script_run_calls.lock().unwrap()[0].1, Some(25));
}

#[tokio::test]
async fn script_run_non_positive_timeout_defaults_to_ceiling() {
    // `ScriptManager::run` treats a non-positive timeout as absent (unbounded
    // wait), so `0` / negatives must not bypass the ceiling.
    let (srv, api) = server();
    let resp = call(
        &srv,
        "return await ws.script.run('s-1', { timeoutSeconds: 0 });",
    )
    .await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let resp = call(&srv, "return await ws.script.run('s-1', { timeout: -5 });").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let calls = api.script_run_calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].1, Some(25));
    assert_eq!(calls[1].1, Some(25));
}

#[tokio::test]
async fn script_run_timeout_at_ceiling_passes_through() {
    let (srv, api) = server();
    let resp = call(
        &srv,
        "return await ws.script.run('s-1', { timeoutSeconds: 25 });",
    )
    .await;
    assert_eq!(resp["result"]["isError"], json!(false));
    assert_eq!(api.script_run_calls.lock().unwrap()[0].1, Some(25));
}

#[tokio::test]
async fn script_run_ceiling_follows_overridden_eval_budget() {
    // The ceiling tracks the effective budget (`INTENTD_WORKSPACE_API_TIMEOUT_MS`
    // / builder override), not the 30s constant.
    let api = Arc::new(FakeApi::default());
    let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("ws-1"))
        .with_workspace_api_timeout(Duration::from_secs(120));
    let resp = call(
        &srv,
        "return await ws.script.run('s-1', { timeoutSeconds: 115 });",
    )
    .await;
    assert_eq!(resp["result"]["isError"], json!(false), "{}", text(&resp));
    let resp = call(
        &srv,
        "return await ws.script.run('s-1', { timeoutSeconds: 116 });",
    )
    .await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("ceiling 115s, budget 120s"));
    let resp = call(&srv, "return await ws.script.run('s-1');").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let calls = api.script_run_calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].1, Some(115));
    assert_eq!(calls[1].1, Some(115));
}

// ============================================================================
// terminal.*
// ============================================================================

#[tokio::test]
async fn terminal_list_returns_array() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.terminal.list();").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    // The binding unwraps the wire `{ terminals, daemonBootId }` envelope so
    // agents keep seeing the bare terminals array (monorepo#1334).
    let arr = body(&resp);
    assert_eq!(arr.as_array().unwrap().len(), 1);
    assert_eq!(arr[0]["id"], json!("t-1"));
    assert_eq!(*api.terminal_list_calls.lock().unwrap(), 1);
}

#[tokio::test]
async fn terminal_read_output_requires_terminal_id() {
    let (srv, _api) = server();
    let resp = call(&srv, "return await ws.terminal.readOutput();").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("terminalId is required"));
}

#[tokio::test]
async fn terminal_read_output_forwards_max_lines() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.terminal.readOutput('t-1', 200);").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let calls = api.terminal_read_calls.lock().unwrap();
    assert_eq!(calls[0].0, "t-1");
    assert_eq!(calls[0].1, Some(200));
}

/// A computed bad option used to reach the binding as "absent" (here: no
/// line limit). The shared `host()` bridge now refuses it with its path.
#[tokio::test]
async fn terminal_read_output_refuses_unrepresentable_max_lines() {
    for bad in ["NaN", "Infinity", "new Number(5)", "() => 5"] {
        let (srv, api) = server();
        let resp = call(
            &srv,
            &format!("return await ws.terminal.readOutput('t-1', {bad});"),
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(true), "{bad}");
        let message = text(&resp);
        assert!(
            message.contains("terminal.readOutput: args.maxLines is")
                && message.contains("JSON cannot represent"),
            "{bad}: {message}"
        );
        assert!(
            api.terminal_read_calls.lock().unwrap().is_empty(),
            "{bad}: the daemon must not be reached"
        );
    }
}

#[tokio::test]
async fn terminal_read_output_still_treats_undefined_max_lines_as_absent() {
    let (srv, api) = server();
    let resp = call(
        &srv,
        "return await ws.terminal.readOutput('t-1', undefined);",
    )
    .await;
    assert_eq!(resp["result"]["isError"], json!(false));
    let calls = api.terminal_read_calls.lock().unwrap();
    assert_eq!(calls[0].0, "t-1");
    assert_eq!(calls[0].1, None);
}

// ============================================================================
// file.*
// ============================================================================

#[tokio::test]
async fn file_read_forwards_path() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.file.read('a.txt');").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    assert_eq!(api.file_read_calls.lock().unwrap()[0], "a.txt");
}

#[tokio::test]
async fn file_read_surfaces_daemon_access_denied() {
    let (srv, _api) = server();
    let resp = call(&srv, "return await ws.file.read('outside/../oob');").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("Access denied"));
}

#[tokio::test]
async fn file_read_requires_path() {
    let (srv, _api) = server();
    let resp = call(&srv, "return await ws.file.read();").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("path is required"));
}

#[tokio::test]
async fn file_write_requires_content() {
    let (srv, _api) = server();
    let resp = call(&srv, "return await ws.file.write('a.txt');").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("path and content are required"));
}

#[tokio::test]
async fn file_write_forwards_body() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.file.write('a.txt', 'hi');").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    assert_eq!(api.file_write_calls.lock().unwrap()[0].1, "hi");
}

#[tokio::test]
async fn file_list_defaults_to_dot() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.file.list();").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    assert_eq!(api.file_list_calls.lock().unwrap()[0], ".");
}

#[tokio::test]
async fn file_delete_forwards_path() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.file.delete('a.txt');").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    assert_eq!(api.file_delete_calls.lock().unwrap()[0], "a.txt");
}

#[tokio::test]
async fn file_mkdir_forwards_path() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.file.mkdir('sub');").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    assert_eq!(api.file_mkdir_calls.lock().unwrap()[0], "sub");
}

#[tokio::test]
async fn file_rename_requires_both_paths() {
    let (srv, _api) = server();
    let resp = call(&srv, "return await ws.file.rename('a.txt');").await;
    assert_eq!(resp["result"]["isError"], json!(true));
    assert!(text(&resp).contains("Both oldPath and newPath are required"));
}

#[tokio::test]
async fn file_rename_forwards_pair() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.file.rename('a.txt', 'b.txt');").await;
    assert_eq!(resp["result"]["isError"], json!(false));
    assert_eq!(
        api.file_rename_calls.lock().unwrap()[0],
        ("a.txt".to_string(), "b.txt".to_string())
    );
}

#[tokio::test]
async fn file_publish_forwards_object_and_positional_args() {
    let (srv, api) = server();
    let missing = call(&srv, "return await ws.file.publish({});").await;
    assert_eq!(missing["result"]["isError"], json!(true));
    assert!(text(&missing).contains("path is required"));

    let obj = call(
        &srv,
        "return await ws.file.publish({ path: 'out/q4.pdf', originalName: 'Q4.pdf', mimeType: 'application/pdf' });",
    )
    .await;
    assert_eq!(obj["result"]["isError"], json!(false));
    assert_eq!(body(&obj)["assetId"], json!("pub-1.pdf"));
    assert_eq!(body(&obj)["url"], json!("workspace-asset://ws-1/pub-1.pdf"));

    let pos = call(
        &srv,
        "return await ws.file.publish('out/other.pdf', { originalName: 'Other.pdf' });",
    )
    .await;
    assert_eq!(pos["result"]["isError"], json!(false));
    assert_eq!(
        *api.file_publish_calls.lock().unwrap(),
        vec![
            (
                "out/q4.pdf".to_string(),
                Some("Q4.pdf".to_string()),
                Some("application/pdf".to_string())
            ),
            (
                "out/other.pdf".to_string(),
                Some("Other.pdf".to_string()),
                None
            ),
        ]
    );
}

#[tokio::test]
async fn script_list_archive_filters_are_explicit_and_strict() {
    let (srv, _) = server();
    for (options, expected) in [("{}", 1), ("{archive:'active'}", 1)] {
        let resp = call(&srv, &format!("return await ws.script.list({options});")).await;
        assert_eq!(resp["result"]["isError"], false);
        assert_eq!(body(&resp).as_array().unwrap().len(), expected);
    }
    for options in [
        "{archive:null}",
        "{archive:'unknown'}",
        "{archive:'all'}",
        "{archive:'archived'}",
    ] {
        let resp = call(&srv, &format!("return await ws.script.list({options});")).await;
        assert_eq!(resp["result"]["isError"], true);
    }
}

#[tokio::test]
async fn script_create_purpose_is_forwarded_and_null_refused() {
    let (srv, api) = server();
    let resp = call(
        &srv,
        "return await ws.script.create('check','true','command',{purpose:'oneOff'});",
    )
    .await;
    assert_eq!(resp["result"]["isError"], false);
    assert_eq!(
        api.script_create_calls.lock().unwrap()[0].purpose,
        Some(intent_core::ScriptPurpose::OneOff)
    );
    let resp = call(
        &srv,
        "return await ws.script.create('check','true','command',{purpose:null});",
    )
    .await;
    assert_eq!(resp["result"]["isError"], true);
    assert_eq!(api.script_create_calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn script_create_keeps_omission_distinct_from_explicit_purpose() {
    let (srv, api) = server();
    for (code, purpose, script_id) in [
        (
            "return await ws.script.create('check','true','command');",
            None,
            None,
        ),
        (
            "return await ws.script.create('check','true','command',{purpose:'saved'});",
            Some(intent_core::ScriptPurpose::Saved),
            None,
        ),
        (
            "return await ws.script.create('dev','cat','service');",
            None,
            None,
        ),
        (
            "return await ws.script.create('check','true','command',{scriptId:'existing'});",
            None,
            Some("existing"),
        ),
    ] {
        let resp = call(&srv, code).await;
        assert_eq!(resp["result"]["isError"], false, "{resp}");
        let calls = api.script_create_calls.lock().unwrap();
        let params = calls.last().unwrap();
        assert_eq!(params.purpose, purpose);
        assert_eq!(params.script_id.as_deref(), script_id);
    }
}

#[tokio::test]
async fn script_monitor_helpers_bind_authenticated_owner_and_workspace() {
    let (srv, api) = server_with_caller("agent-self");
    let response=call(&srv,"return await ws.script.monitor('s1',{ttlMs:60000,runId:'r1',outputPattern:'^ready$',lineCount:2,agentId:'spoof',workspaceId:'foreign'});").await;
    assert_eq!(response["result"]["isError"], false, "{response}");
    let list = call(&srv, "return await ws.script.monitors();").await;
    assert_eq!(body(&list), json!([{"monitorId":"m1"}]));
    assert_eq!(
        call(&srv, "return await ws.script.unmonitor('m1');").await["result"]["isError"],
        false
    );
    let calls = api.script_monitor_calls.lock().unwrap();
    assert_eq!(calls[0]["agentId"], "agent-self");
    assert_eq!(calls[0]["workspaceId"], "ws-1");
    assert_eq!(calls[0]["options"]["outputPattern"], "^ready$");
    assert_eq!(calls[0]["options"]["lineCount"], 2);
    assert_eq!(
        calls[1],
        json!({"workspaceId":"ws-1","agentId":"agent-self"})
    );
    assert_eq!(
        calls[2],
        json!({"workspaceId":"ws-1","owner":"agent-self","monitorId":"m1","stopRun":false})
    );
}

#[tokio::test]
async fn script_monitor_helpers_refuse_anonymous_and_do_not_escape_chief_scope() {
    let (srv, api) = server();
    for code in [
        "return await ws.script.monitor('s1',{ttlMs:1});",
        "return await ws.script.monitors();",
        "return await ws.script.unmonitor('m1');",
    ] {
        assert_eq!(call(&srv, code).await["result"]["isError"], true);
    }
    assert!(api.script_monitor_calls.lock().unwrap().is_empty());
    let api = Arc::new(FakeApi::default());
    let chief = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from(CHIEF_WORKSPACE_ID))
        .with_caller_agent_id(Some(AgentId::from("agent-chief")));
    assert_eq!(
        call(
            &chief,
            "return await ws.script.monitor('s1',{ttlMs:1,workspaceId:'foreign'});"
        )
        .await["result"]["isError"],
        false
    );
    assert_eq!(
        api.script_monitor_calls.lock().unwrap()[0]["workspaceId"],
        CHIEF_WORKSPACE_ID
    );
}

/// Git and forge API names a plain-folder surface must never carry (§5.1).
/// `ws.primitive` is stripped first so the `ws.pr` probe only hits the
/// pull-request namespace.
fn plain_folder_leaks(text: &str) -> Vec<&'static str> {
    let text = text.replace("ws.primitive", "");
    [
        "ws.git",
        "ws.pr",
        "ws.mr",
        "proposeSibling",
        "pr.snapshot",
        "pr.monitor",
    ]
    .into_iter()
    .filter(|needle| text.contains(needle))
    .collect()
}

/// In a plain-folder workspace every `ws.git.*`, `ws.pr.*`, `ws.mr.*` and
/// `ws.workspace.proposeSibling` call fails with the documented refusal and
/// never reaches the service.
#[tokio::test]
async fn plain_folder_refuses_git_and_forge_bindings() {
    let (srv, api) = server_with_caller("agent-1");
    *api.workspace_variant.lock().unwrap() = WorkspaceVariant::PlainFolder;
    for (code, binding) in [
        ("return await ws.git.commit('msg');", "ws.git.commit"),
        ("return await ws.git.listRoots();", "ws.git.listRoots"),
        (
            "return await ws.git.registerRoot('sub');",
            "ws.git.registerRoot",
        ),
        (
            "return await ws.git.unregisterRoot('sub');",
            "ws.git.unregisterRoot",
        ),
        ("return await ws.pr.snapshot(7);", "ws.pr.snapshot"),
        ("return await ws.pr.monitor(7);", "ws.pr.monitor"),
        ("return await ws.pr.unmonitor(7);", "ws.pr.unmonitor"),
        ("return await ws.pr.monitors();", "ws.pr.monitors"),
        // The `ws.mr.*` aliases send the `pr.*` frames, so the refusal names
        // the canonical binding.
        ("return await ws.mr.snapshot(7);", "ws.pr.snapshot"),
        ("return await ws.mr.monitors();", "ws.pr.monitors"),
        (
            "return await ws.workspace.proposeSibling({ title: 't', initialPrompt: 'p' });",
            "ws.workspace.proposeSibling",
        ),
    ] {
        let resp = call(&srv, code).await;
        assert_eq!(resp["result"]["isError"], json!(true), "{binding}: {resp}");
        let expected = format!("{binding} is not available in plain-folder workspaces");
        assert!(
            text(&resp).contains(&expected),
            "{binding}: {}",
            text(&resp)
        );
    }
    assert!(api.agent_commit_calls.lock().unwrap().is_empty());
    assert_eq!(*api.git_root_list_calls.lock().unwrap(), 0);
    assert!(api.git_root_register_calls.lock().unwrap().is_empty());
    assert!(api.git_root_unregister_calls.lock().unwrap().is_empty());
    // Other namespaces still work in a plain folder.
    let resp = call(&srv, "return await ws.workspace.details();").await;
    assert_eq!(resp["result"]["isError"], json!(false));
}

/// A git workspace keeps the bindings (the refusal keys on the persisted
/// `plainFolder` flag only).
#[tokio::test]
async fn git_workspace_keeps_git_bindings() {
    let (srv, api) = server();
    let resp = call(&srv, "return await ws.git.listRoots();").await;
    assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
    assert_eq!(*api.git_root_list_calls.lock().unwrap(), 1);
}

/// `ws.help` in a plain folder: the index and every namespace page leave out
/// the git and forge surfaces, and the git/pr/mr namespaces are refused.
#[tokio::test]
async fn plain_folder_help_omits_git_and_forge_surfaces() {
    let (srv, api) = server();
    *api.workspace_variant.lock().unwrap() = WorkspaceVariant::PlainFolder;
    let index = body(&call(&srv, "return await ws.help();").await)
        .as_str()
        .unwrap()
        .to_string();
    assert!(index.starts_with("Namespaces"), "{index}");
    assert!(plain_folder_leaks(&index).is_empty(), "{index}");
    assert!(index.contains("ws.workspace.*"), "{index}");
    for ns in ["workspace", "hook", "agent", "event", "note"] {
        let resp = call(&srv, &format!("return await ws.help('{ns}');")).await;
        assert_eq!(resp["result"]["isError"], json!(false), "{ns}: {resp}");
        let page = body(&resp).as_str().unwrap().to_string();
        assert!(
            plain_folder_leaks(&page).is_empty(),
            "{ns}: {:?}",
            plain_folder_leaks(&page)
        );
    }
    for ns in ["git", "pr", "ws.mr", "pr.*"] {
        let resp = call(&srv, &format!("return await ws.help('{ns}');")).await;
        assert_eq!(resp["result"]["isError"], json!(true), "{ns}: {resp}");
        assert!(
            text(&resp).contains("is not available in plain-folder workspaces"),
            "{ns}: {}",
            text(&resp)
        );
    }
    // A git workspace keeps them.
    *api.workspace_variant.lock().unwrap() = WorkspaceVariant::Titled;
    let pr = body(&call(&srv, "return await ws.help('pr');").await)
        .as_str()
        .unwrap()
        .to_string();
    assert!(pr.contains("ws.pr.snapshot("), "{pr}");
}

/// `ws.help("agent")` follows the session's docs version: harness 3.10
/// documents `force` and the occupancy refusal on `ws.agent.delegate`, and
/// changes no other line; older harnesses keep the shared line.
#[tokio::test]
async fn help_agent_delegate_line_follows_the_docs_version() {
    let page = |resp: Value| body(&resp).as_str().unwrap().to_string();
    let delegate = |page: &str| {
        page.lines()
            .find(|l| l.starts_with("  ws.agent.delegate("))
            .expect("delegate line")
            .to_string()
    };
    let (srv, _api) = server();
    let shared = page(call(&srv, "return await ws.help('agent');").await);
    let srv = srv.with_workspace_api_docs(&crate::WORKSPACE_API_DOCS_V3_10);
    let staged = page(call(&srv, "return await ws.help('agent');").await);
    let (before, after) = (delegate(&shared), delegate(&staged));
    assert!(!before.contains("force?"), "{before}");
    assert!(after.contains("skipAutoCommit?, force?, tasks?"), "{after}");
    // The usage line of an argument error reads this page: it names the
    // placement options too (intent1 test: it listed neither).
    assert!(
        after.contains("behaviorPrompt?, placement?, isolated?, waitMode?"),
        "{after}"
    );
    assert!(!before.contains("isolated?"), "{before}");
    for named in [
        "still has an assigned agent, even an idle or finished one",
        "unless the task is complete or cancelled",
        "`ws.agent.sendToTask`",
        "`ws.agent.wakeOrCreate`",
        "a separate task note",
        "`force: true`",
    ] {
        assert!(after.contains(named), "{named}: {after}");
    }
    assert_eq!(staged.replace(&after, &before), shared);
    let note = page(call(&srv, "return await ws.help('note');").await);
    let (srv, _api) = server();
    assert_eq!(
        note,
        page(call(&srv, "return await ws.help('note');").await)
    );
}

/// The advertised `workspace_api` description — full, compact (truncating
/// providers' `tools/list`) and condensed (their system-prompt copy) —
/// leaves out the git and forge surfaces on a plain-folder bridge, under
/// every feature combination that rewrites the cross-references, and is
/// byte-identical on a git bridge.
#[tokio::test]
async fn plain_folder_description_omits_git_and_forge_surfaces() {
    use intent_core::settings_file::AgentFeaturesSettings;
    let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::default());
    let ws = WorkspaceId::from_string("ws-1");
    let feature_sets = [
        AgentFeaturesSettings::default(),
        AgentFeaturesSettings {
            host_exec: false,
            ..AgentFeaturesSettings::default()
        },
        AgentFeaturesSettings {
            pr_monitor: false,
            ..AgentFeaturesSettings::default()
        },
        AgentFeaturesSettings {
            background_hooks: false,
            ..AgentFeaturesSettings::default()
        },
    ];
    for features in feature_sets {
        for is_sub_agent in [false, true] {
            let bridge = |plain: bool, compact: bool| {
                WorkspaceMcpServer::new(api.clone(), ws.clone())
                    .with_agent_features(features.clone())
                    .with_sub_agent(is_sub_agent)
                    .with_compact_tool_descriptions(compact)
                    .with_plain_folder(plain)
            };
            let full = bridge(true, false).full_workspace_api_description();
            let condensed = bridge(true, true).condensed_workspace_api_description();
            let listed = bridge(true, true)
                .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
                .await
                .unwrap();
            let compact = listed["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|t| t["name"] == "workspace_api")
                .unwrap()["description"]
                .as_str()
                .unwrap()
                .to_string();
            for (variant, desc) in [
                ("full", &full),
                ("condensed", &condensed),
                ("compact", &compact),
            ] {
                assert!(
                    plain_folder_leaks(desc).is_empty(),
                    "{variant} (sub-agent {is_sub_agent}): {:?}",
                    plain_folder_leaks(desc)
                );
                assert!(desc.contains("ws.note."), "{variant}");
            }
            // The git bridge is unchanged by the flag's default.
            assert_eq!(
                bridge(false, false).full_workspace_api_description(),
                WorkspaceMcpServer::new(api.clone(), ws.clone())
                    .with_agent_features(features.clone())
                    .with_sub_agent(is_sub_agent)
                    .full_workspace_api_description()
            );
            assert!(bridge(false, false)
                .full_workspace_api_description()
                .contains("ws.git.commit("));
        }
    }
}

// ============================================================================
// Frame router (remote agents)
// ============================================================================

/// Answers `note.*` itself, refuses `script.*`, and leaves the rest to the
/// bridge's `WorkspaceApi`; records every frame it saw.
#[derive(Default)]
struct RecordingRouter {
    seen: Mutex<Vec<(String, Value)>>,
}

impl crate::HostFrameRouter for RecordingRouter {
    fn route(
        &self,
        method: &str,
        args: &Value,
    ) -> Option<BoxFuture<'static, std::result::Result<Value, String>>> {
        self.seen
            .lock()
            .unwrap()
            .push((method.to_owned(), args.clone()));
        if method.starts_with("note.") {
            let echoed = json!({ "routed": method, "args": args });
            return Some(Box::pin(async move { Ok(echoed) }));
        }
        if method.starts_with("script.") {
            return Some(Box::pin(async { Err("refused by the router".to_owned()) }));
        }
        None
    }
}

#[tokio::test]
async fn frame_router_answers_the_frames_it_claims_and_the_api_answers_the_rest() {
    let api = Arc::new(FakeApi::default());
    let router = Arc::new(RecordingRouter::default());
    let srv = WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("ws-1"))
        .with_caller_agent_id(Some(AgentId::from_string("agent-1")))
        .with_frame_router(router.clone());

    let answered = call(&srv, r#"return await ws.note.read("n-1");"#).await;
    assert_eq!(answered["result"]["isError"], json!(false), "{answered}");
    let answered = body(&answered);
    assert_eq!(answered["routed"], json!("note.read"));
    assert_eq!(answered["args"]["id"], json!("n-1"));

    let refused = call(&srv, "return await ws.script.list();").await;
    assert_eq!(refused["result"]["isError"], json!(true), "{refused}");
    assert!(
        text(&refused).contains("refused by the router"),
        "{refused}"
    );
    assert_eq!(*api.script_list_calls.lock().unwrap(), 0);

    let local = call(&srv, r#"return await ws.file.read("a.txt");"#).await;
    assert_eq!(local["result"]["isError"], json!(false), "{local}");
    assert_eq!(
        *api.file_read_calls.lock().unwrap(),
        vec!["a.txt".to_owned()]
    );

    let seen: Vec<String> = router
        .seen
        .lock()
        .unwrap()
        .iter()
        .map(|(method, _)| method.clone())
        .collect();
    assert_eq!(seen, ["note.read", "script.list", "file.read"]);
}

/// Remote agents start from a git commit, so a plain-folder bridge (§5.1)
/// leaves the remote-placement discovery out of every description variant,
/// while a git bridge keeps it.
#[test]
fn plain_folder_description_omits_remote_placement_help() {
    let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::default());
    let bridge = |plain: bool| {
        WorkspaceMcpServer::new(api.clone(), WorkspaceId::from_string("ws-1"))
            .with_remote_placement_help(Some(
                "Remote placement (experimental): pushes its commits to head.".into(),
            ))
            .with_plain_folder(plain)
    };
    for desc in [
        bridge(true).full_workspace_api_description(),
        bridge(true).condensed_workspace_api_description(),
    ] {
        assert!(!desc.contains("Remote placement"), "{desc}");
    }
    for desc in [
        bridge(false).full_workspace_api_description(),
        bridge(false).condensed_workspace_api_description(),
    ] {
        assert!(desc.contains("Remote placement (experimental)"), "{desc}");
    }
}

#[tokio::test]
async fn workspace_get_and_set_primary_client_bindings() {
    let (srv, api) = server();

    // Read current primary client.
    let got = call(&srv, "return await ws.workspace.getPrimaryClient();").await;
    assert_eq!(got["result"]["isError"], json!(false), "{got}");
    assert_eq!(body(&got)["clientId"], json!("cli-studio"));
    assert_eq!(body(&got)["hostname"], json!("studio.local"));
    assert_eq!(body(&got)["prettyHostname"], json!("Mac Studio"));
    assert_eq!(
        *api.primary_client_get_calls.lock().unwrap(),
        vec!["ws-1".to_string()]
    );

    // Pin to a specific clientId.
    let pinned = call(
        &srv,
        r#"return await ws.workspace.setPrimaryClient("cli-mbp");"#,
    )
    .await;
    assert_eq!(pinned["result"]["isError"], json!(false), "{pinned}");
    assert_eq!(body(&pinned)["source"], json!("workspace"));
    assert_eq!(body(&pinned)["clientId"], json!("cli-mbp"));

    // Clear with explicit null.
    let cleared = call(&srv, "return await ws.workspace.setPrimaryClient(null);").await;
    assert_eq!(cleared["result"]["isError"], json!(false), "{cleared}");
    assert_eq!(body(&cleared)["source"], json!("default"));

    assert_eq!(
        *api.primary_client_set_calls.lock().unwrap(),
        vec![
            ("ws-1".to_string(), Some("cli-mbp".to_string())),
            ("ws-1".to_string(), None),
        ]
    );

    // Missing, empty, whitespace, and non-string arguments must fail before calling the API.
    for js in [
        "return await ws.workspace.setPrimaryClient();",
        "return await ws.workspace.setPrimaryClient(undefined);",
        r#"return await ws.workspace.setPrimaryClient("");"#,
        r#"return await ws.workspace.setPrimaryClient("   ");"#,
        "return await ws.workspace.setPrimaryClient(42);",
    ] {
        let resp = call(&srv, js).await;
        assert_eq!(resp["result"]["isError"], json!(true), "{js}: {resp}");
    }
    assert_eq!(
        api.primary_client_set_calls.lock().unwrap().len(),
        2,
        "invalid calls must not reach set_workspace_browser_client"
    );

    // Unknown clientId error propagates cleanly.
    *api.primary_client_error.lock().unwrap() =
        Some("unknown clientId cli-nope: the client has never connected".to_string());
    let unknown = call(
        &srv,
        r#"return await ws.workspace.setPrimaryClient("cli-nope");"#,
    )
    .await;
    assert_eq!(unknown["result"]["isError"], json!(true), "{unknown}");
    assert!(
        text(&unknown).contains("unknown clientId cli-nope"),
        "{}",
        text(&unknown)
    );

    // Virtual Chief workspace rejects setPrimaryClient before touching the API.
    let chief_api = Arc::new(FakeApi::default());
    let chief_srv = WorkspaceMcpServer::new(
        chief_api.clone(),
        WorkspaceId::from_string(CHIEF_WORKSPACE_ID),
    );
    let chief_resp = call(
        &chief_srv,
        r#"return await ws.workspace.setPrimaryClient("cli-mbp");"#,
    )
    .await;
    assert_eq!(chief_resp["result"]["isError"], json!(true), "{chief_resp}");
    assert!(
        text(&chief_resp).contains("not available in the Assistant workspace"),
        "{}",
        text(&chief_resp)
    );
    assert!(chief_api
        .primary_client_set_calls
        .lock()
        .unwrap()
        .is_empty());
}
