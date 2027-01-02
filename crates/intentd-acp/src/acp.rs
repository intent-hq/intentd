//! Bidirectional ACP v1 JSON-RPC 2.0 server over NDJSON stdio (or any async
//! `AsyncRead` + `AsyncWrite` stream).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_client_protocol::schema::v1::{
    AgentCapabilities, AuthenticateResponse, AvailableCommandsUpdate, CancelNotification,
    ConfigOptionUpdate, CurrentModeUpdate, Implementation, InitializeRequest, InitializeResponse,
    ListSessionsRequest, ListSessionsResponse, LoadSessionRequest, LoadSessionResponse,
    NewSessionRequest, NewSessionResponse, PromptCapabilities, PromptRequest,
    RequestPermissionRequest, RequestPermissionResponse, SessionCapabilities,
    SessionListCapabilities, SessionNotification, SessionUpdate, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse, SetSessionModeRequest, SetSessionModeResponse,
};
use agent_client_protocol::schema::ProtocolVersion;
use anyhow::{bail, Context, Result};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot};

use crate::daemon::DaemonClient;
use crate::session::{
    available_commands, create_session, ensure_session, list_sessions, load_session,
    set_config_option, set_mode, set_model, AgentDefaults, SessionStore,
};
use crate::streaming::run_prompt_turn;

const JSONRPC_PARSE_ERROR: i64 = -32700;
const JSONRPC_INVALID_PARAMS: i64 = -32602;
const JSONRPC_METHOD_NOT_FOUND: i64 = -32601;
const JSONRPC_INTERNAL_ERROR: i64 = -32603;

/// Bound on waiting for the ACP client to answer `session/request_permission`,
/// matching `intentd`'s 5-minute permission timeout.
const PERMISSION_REQUEST_TIMEOUT: Duration = Duration::from_secs(5 * 60);

type PendingClientRequests = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, String>>>>>;

/// Cloneable handle to send notifications and requests to the connected ACP client.
#[derive(Clone)]
pub struct AcpPeer {
    outbound: mpsc::UnboundedSender<String>,
    next_id: Arc<AtomicU64>,
    pending_requests: PendingClientRequests,
}

impl AcpPeer {
    fn new(outbound: mpsc::UnboundedSender<String>) -> Self {
        Self {
            outbound,
            next_id: Arc::new(AtomicU64::new(1)),
            pending_requests: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn lock_pending(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<u64, oneshot::Sender<Result<Value, String>>>> {
        self.pending_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Send a JSON-RPC notification (`method` + `params`) to the ACP client.
    pub fn send_notification<P: Serialize>(&self, method: &str, params: &P) {
        let frame = json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        });
        if let Ok(encoded) = serde_json::to_string(&frame) {
            let _ = self.outbound.send(encoded);
        }
    }

    /// Send a `session/update` notification for `session_id`.
    pub fn send_session_update(&self, session_id: &str, update: SessionUpdate) {
        let notif = SessionNotification::new(session_id.to_owned(), update);
        self.send_notification("session/update", &notif);
    }

    /// Send an agent→client `session/request_permission` JSON-RPC request and
    /// await the client's [`RequestPermissionResponse`].
    ///
    /// # Errors
    ///
    /// Returns an error if the ACP stream closes, times out, or the client
    /// replies with a JSON-RPC error or malformed payload.
    pub async fn request_permission(
        &self,
        request: RequestPermissionRequest,
    ) -> Result<RequestPermissionResponse> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let frame = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "session/request_permission",
            "params": request,
        });
        let encoded = serde_json::to_string(&frame)
            .context("failed to serialize session/request_permission")?;

        let (tx, rx) = oneshot::channel();
        self.lock_pending().insert(id, tx);

        if self.outbound.send(encoded).is_err() {
            self.lock_pending().remove(&id);
            bail!("ACP client connection closed before sending permission request");
        }

        let raw_result = match tokio::time::timeout(PERMISSION_REQUEST_TIMEOUT, rx).await {
            Ok(Ok(Ok(val))) => val,
            Ok(Ok(Err(err))) => bail!("ACP client rejected permission request: {err}"),
            Ok(Err(_)) => bail!("ACP client closed connection while awaiting permission response"),
            Err(_) => {
                self.lock_pending().remove(&id);
                bail!("ACP client did not answer permission request before timeout");
            }
        };

        serde_json::from_value(raw_result)
            .context("ACP client returned malformed RequestPermissionResponse")
    }

    fn send_result<R: Serialize>(&self, id: &Value, result: &R) {
        let frame = json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": result,
        });
        if let Ok(encoded) = serde_json::to_string(&frame) {
            let _ = self.outbound.send(encoded);
        }
    }

    fn send_error(&self, id: &Value, code: i64, message: impl Into<String>) {
        let frame = json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": code,
                "message": message.into(),
            },
        });
        if let Ok(encoded) = serde_json::to_string(&frame) {
            let _ = self.outbound.send(encoded);
        }
    }

    fn resolve_client_response(&self, frame: &Value) {
        let Some(id) = frame.get("id").and_then(Value::as_u64) else {
            return;
        };
        let waiter = self.lock_pending().remove(&id);
        let Some(tx) = waiter else {
            return;
        };
        if let Some(err) = frame.get("error") {
            let msg = err["message"]
                .as_str()
                .unwrap_or("client RPC error")
                .to_owned();
            let _ = tx.send(Err(msg));
        } else {
            let _ = tx.send(Ok(frame.get("result").cloned().unwrap_or(Value::Null)));
        }
    }

    fn fail_all_pending(&self) {
        let pending = std::mem::take(&mut *self.lock_pending());
        for (_, tx) in pending {
            let _ = tx.send(Err("ACP client disconnected".to_owned()));
        }
    }
}

/// Serve ACP v1 over `reader` and `writer` until `reader` reaches EOF.
///
/// # Errors
///
/// Returns an error only on fatal I/O failures while reading from `reader`.
pub async fn serve<R, W>(
    reader: R,
    mut writer: W,
    daemon: DaemonClient,
    defaults: AgentDefaults,
) -> Result<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
    let writer_task = tokio::spawn(async move {
        while let Some(mut line) = out_rx.recv().await {
            if !line.ends_with('\n') {
                line.push('\n');
            }
            if writer.write_all(line.as_bytes()).await.is_err() {
                break;
            }
            if writer.flush().await.is_err() {
                break;
            }
        }
    });

    let peer = AcpPeer::new(out_tx);
    let store = Arc::new(SessionStore::new());
    let defaults = Arc::new(defaults);

    let mut lines = BufReader::new(reader);
    let mut buf = String::new();
    loop {
        buf.clear();
        let bytes = lines.read_line(&mut buf).await?;
        if bytes == 0 {
            break;
        }
        let trimmed = buf.trim();
        if trimmed.is_empty() {
            continue;
        }
        let frame: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(err) => {
                peer.send_error(
                    &Value::Null,
                    JSONRPC_PARSE_ERROR,
                    format!("parse error: {err}"),
                );
                continue;
            }
        };

        let method = frame
            .get("method")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let id = frame.get("id").cloned();

        match (method, id) {
            // Response from the ACP client to an agent→client request (e.g. request_permission).
            (None, Some(_)) => {
                peer.resolve_client_response(&frame);
            }
            // Client notification (e.g. session/cancel).
            (Some(method), None) => {
                let params = frame.get("params").cloned().unwrap_or_else(|| json!({}));
                let daemon = daemon.clone();
                let store = Arc::clone(&store);
                tokio::spawn(async move {
                    handle_notification(&method, params, &daemon, &store).await;
                });
            }
            // Client request expecting a response.
            (Some(method), Some(req_id)) => {
                let params = frame.get("params").cloned().unwrap_or_else(|| json!({}));
                let daemon = daemon.clone();
                let peer = peer.clone();
                let store = Arc::clone(&store);
                let defaults = Arc::clone(&defaults);
                tokio::spawn(async move {
                    handle_request(&method, &req_id, params, &daemon, &peer, &store, &defaults)
                        .await;
                });
            }
            (None, None) => {}
        }
    }

    peer.fail_all_pending();

    // Clean up any ephemeral discovery sessions created via `session/new` on
    // this connection that never received a prompt (e.g. Pi's model-discovery
    // probe session) so empty agents do not accumulate in Intent.
    for (agent_id, workspace_id) in store.unprompted_sessions().await {
        let _ = daemon
            .call_with_timeout(
                "agent.delete",
                json!({ "agentId": agent_id, "workspaceId": workspace_id }),
                Duration::from_secs(5),
            )
            .await;
    }

    drop(peer);
    let _ = writer_task.await;
    Ok(())
}

async fn handle_notification(
    method: &str,
    params: Value,
    daemon: &DaemonClient,
    store: &SessionStore,
) {
    if method == "session/cancel" {
        let Ok(notif) = serde_json::from_value::<CancelNotification>(params) else {
            tracing::warn!("ignoring malformed session/cancel notification");
            return;
        };
        let session_id = notif.session_id.0.as_ref();
        if let Some(session) = store.get(session_id).await {
            session.cancel_flag.store(true, Ordering::SeqCst);
            let _ = daemon
                .call(
                    "agent.stop",
                    json!({
                        "agentId": session.session_id,
                        "workspaceId": session.workspace_id,
                    }),
                )
                .await;
        }
    }
}

async fn handle_request(
    method: &str,
    id: &Value,
    params: Value,
    daemon: &DaemonClient,
    peer: &AcpPeer,
    store: &SessionStore,
    defaults: &AgentDefaults,
) {
    match method {
        "initialize" => {
            let _req: InitializeRequest = match serde_json::from_value(params) {
                Ok(r) => r,
                Err(err) => {
                    peer.send_error(
                        id,
                        JSONRPC_INVALID_PARAMS,
                        format!("invalid initialize params: {err}"),
                    );
                    return;
                }
            };
            let caps = AgentCapabilities::new()
                .load_session(true)
                .prompt_capabilities(PromptCapabilities::new().image(true).embedded_context(true))
                .session_capabilities(
                    SessionCapabilities::new().list(SessionListCapabilities::new()),
                );
            let info = Implementation::new("intentd-acp", env!("CARGO_PKG_VERSION"))
                .title("Intent Daemon ACP");
            let resp = InitializeResponse::new(ProtocolVersion::V1)
                .agent_capabilities(caps)
                .agent_info(info);
            peer.send_result(id, &resp);
        }
        "authenticate" => {
            peer.send_result(id, &AuthenticateResponse::new());
        }
        "session/new" => {
            let req: NewSessionRequest = match serde_json::from_value(params) {
                Ok(r) => r,
                Err(err) => {
                    peer.send_error(
                        id,
                        JSONRPC_INVALID_PARAMS,
                        format!("invalid session/new params: {err}"),
                    );
                    return;
                }
            };
            match create_session(daemon, store, &req.cwd, defaults).await {
                Ok(opened) => {
                    let sid = opened.state.session_id.clone();
                    let resp = NewSessionResponse::new(sid.clone())
                        .modes(opened.modes)
                        .config_options(opened.config_options);
                    peer.send_result(id, &resp);
                    emit_available_commands(daemon, peer, &sid);
                }
                Err(err) => {
                    peer.send_error(id, JSONRPC_INTERNAL_ERROR, format!("{err:#}"));
                }
            }
        }
        "session/load" => {
            let req: LoadSessionRequest = match serde_json::from_value(params) {
                Ok(r) => r,
                Err(err) => {
                    peer.send_error(
                        id,
                        JSONRPC_INVALID_PARAMS,
                        format!("invalid session/load params: {err}"),
                    );
                    return;
                }
            };
            let sid = req.session_id.0.as_ref();
            match load_session(daemon, store, sid, Some(&req.cwd), true, defaults).await {
                Ok(opened) => {
                    // Per ACP spec: replay historical updates before returning LoadSessionResponse.
                    for update in opened.replay_updates {
                        peer.send_session_update(&opened.state.session_id, update);
                    }
                    let resp = LoadSessionResponse::new()
                        .modes(opened.modes)
                        .config_options(opened.config_options);
                    peer.send_result(id, &resp);
                    emit_available_commands(daemon, peer, &opened.state.session_id);
                }
                Err(err) => {
                    peer.send_error(id, JSONRPC_INTERNAL_ERROR, format!("{err:#}"));
                }
            }
        }
        "session/list" => {
            let req: ListSessionsRequest = match serde_json::from_value(params) {
                Ok(r) => r,
                Err(err) => {
                    peer.send_error(
                        id,
                        JSONRPC_INVALID_PARAMS,
                        format!("invalid session/list params: {err}"),
                    );
                    return;
                }
            };
            match list_sessions(daemon, req.cwd.as_deref()).await {
                Ok(sessions) => {
                    peer.send_result(id, &ListSessionsResponse::new(sessions));
                }
                Err(err) => {
                    peer.send_error(id, JSONRPC_INTERNAL_ERROR, format!("{err:#}"));
                }
            }
        }
        "session/set_mode" => {
            let req: SetSessionModeRequest = match serde_json::from_value(params) {
                Ok(r) => r,
                Err(err) => {
                    peer.send_error(
                        id,
                        JSONRPC_INVALID_PARAMS,
                        format!("invalid session/set_mode params: {err}"),
                    );
                    return;
                }
            };
            let sid = req.session_id.0.as_ref();
            let mode_id = req.mode_id.0.as_ref();
            match set_mode(daemon, store, sid, mode_id, defaults).await {
                Ok((state, config_options)) => {
                    peer.send_result(id, &SetSessionModeResponse::new());
                    peer.send_session_update(
                        &state.session_id,
                        SessionUpdate::CurrentModeUpdate(CurrentModeUpdate::new(
                            state.permission_policy.clone(),
                        )),
                    );
                    peer.send_session_update(
                        &state.session_id,
                        SessionUpdate::ConfigOptionUpdate(ConfigOptionUpdate::new(config_options)),
                    );
                }
                Err(err) => {
                    peer.send_error(id, JSONRPC_INVALID_PARAMS, format!("{err:#}"));
                }
            }
        }
        "session/set_config_option" => {
            let req: SetSessionConfigOptionRequest = match serde_json::from_value(params) {
                Ok(r) => r,
                Err(err) => {
                    peer.send_error(
                        id,
                        JSONRPC_INVALID_PARAMS,
                        format!("invalid session/set_config_option params: {err}"),
                    );
                    return;
                }
            };
            let sid = req.session_id.0.as_ref();
            let config_id = req.config_id.0.as_ref();
            match set_config_option(daemon, store, sid, config_id, &req.value, defaults).await {
                Ok((state, config_options, new_mode)) => {
                    peer.send_result(
                        id,
                        &SetSessionConfigOptionResponse::new(config_options.clone()),
                    );
                    if let Some(mode) = new_mode {
                        peer.send_session_update(
                            &state.session_id,
                            SessionUpdate::CurrentModeUpdate(CurrentModeUpdate::new(mode)),
                        );
                    }
                    peer.send_session_update(
                        &state.session_id,
                        SessionUpdate::ConfigOptionUpdate(ConfigOptionUpdate::new(config_options)),
                    );
                }
                Err(err) => {
                    peer.send_error(id, JSONRPC_INVALID_PARAMS, format!("{err:#}"));
                }
            }
        }
        "session/set_model" => {
            let Some(sid) = params["sessionId"].as_str().filter(|s| !s.is_empty()) else {
                peer.send_error(id, JSONRPC_INVALID_PARAMS, "missing sessionId");
                return;
            };
            let Some(model_id) = params["modelId"].as_str().filter(|s| !s.is_empty()) else {
                peer.send_error(id, JSONRPC_INVALID_PARAMS, "missing modelId");
                return;
            };
            match set_model(daemon, store, sid, model_id, defaults).await {
                Ok((state, config_options)) => {
                    peer.send_result(id, &json!({}));
                    peer.send_session_update(
                        &state.session_id,
                        SessionUpdate::ConfigOptionUpdate(ConfigOptionUpdate::new(config_options)),
                    );
                }
                Err(err) => {
                    peer.send_error(id, JSONRPC_INVALID_PARAMS, format!("{err:#}"));
                }
            }
        }
        "session/prompt" => {
            let req: PromptRequest = match serde_json::from_value(params) {
                Ok(r) => r,
                Err(err) => {
                    peer.send_error(
                        id,
                        JSONRPC_INVALID_PARAMS,
                        format!("invalid session/prompt params: {err}"),
                    );
                    return;
                }
            };
            let sid = req.session_id.0.as_ref();
            let session = match ensure_session(daemon, store, sid, defaults).await {
                Ok(s) => s,
                Err(err) => {
                    peer.send_error(id, JSONRPC_INVALID_PARAMS, format!("{err:#}"));
                    return;
                }
            };
            let _guard = session.turn_lock.lock().await;
            match run_prompt_turn(daemon, peer, &session, &req.prompt).await {
                Ok(resp) => peer.send_result(id, &resp),
                Err(err) => peer.send_error(id, JSONRPC_INTERNAL_ERROR, format!("{err:#}")),
            }
        }
        other => {
            peer.send_error(
                id,
                JSONRPC_METHOD_NOT_FOUND,
                format!("unsupported ACP method `{other}`"),
            );
        }
    }
}

fn emit_available_commands(daemon: &DaemonClient, peer: &AcpPeer, session_id: &str) {
    let commands = available_commands(daemon);
    if !commands.is_empty() {
        peer.send_session_update(
            session_id,
            SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(commands)),
        );
    }
}
