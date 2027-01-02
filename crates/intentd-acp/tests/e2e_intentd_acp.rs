//! End-to-end tests driving the real `intentd-acp` binary over stdio against a
//! real `intentd` daemon (backed by `mock-acp-agent.mjs`).
//!
//! Covers:
//! 1. Local UDS transport: `initialize`, `session/new` (non-isolated workspace
//!    creation and reuse on matching `cwd`), `session/prompt` (streaming
//!    thinking, tool calls, tool results, and text), `/status` slash command,
//!    `session/set_mode` + interactive `session/request_permission` round-trip,
//!    `session/cancel`, `session/list`, and `session/load` history replay.
//! 2. Remote WSS transport via `--pair-uri` (pinned TLS + Bearer token) and
//!    Tailcat pipe routing (`tc=` + `--tailcat-bin`).

#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use intentd_acp::connection::ConnectionTarget;
use intentd_acp::daemon::DaemonClient;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

const AUTH_TOKEN: &str = "e2e-intentd-acp-test-token-0123456789";

fn repo_mock_agent_script() -> PathBuf {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../intentd/tests/fixtures/mock-acp-agent.mjs");
    intent_core::canonicalize(&path).expect("mock-acp-agent.mjs fixture must exist")
}

fn locate_intentd_bin() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("INTENTD_BIN") {
        let pb = PathBuf::from(p);
        if pb.exists() {
            return Some(pb);
        }
    }
    let acp_bin = Path::new(env!("CARGO_BIN_EXE_intentd-acp"));
    let dir = acp_bin.parent()?;
    let candidate = dir.join("intentd");
    if candidate.exists() {
        return Some(candidate);
    }
    None
}

struct TestDaemon {
    _data_dir: TempDir,
    socket_path: PathBuf,
    wss_port: u16,
    fingerprint: String,
    child: Child,
}

impl Drop for TestDaemon {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

async fn spawn_test_daemon(behavior: &Value) -> Option<TestDaemon> {
    let Some(intentd_bin) = locate_intentd_bin() else {
        eprintln!(
            "skipping intentd-acp E2E: intentd binary not found (run `cargo build --bin intentd` or set INTENTD_BIN)"
        );
        return None;
    };
    let mock_script = repo_mock_agent_script();

    let data_dir = TempDir::new().expect("create temp data dir");
    let config_path = data_dir.path().join("config.toml");
    std::fs::write(&config_path, "[server.wsApi]\nenabled = true\n").expect("write config.toml");

    let socket_path = data_dir.path().join("intentd.sock");
    let behavior_json = serde_json::to_string(behavior).expect("serialize behavior");

    let mut cmd = Command::new(&intentd_bin);
    cmd.arg("serve")
        .env("INTENTD_DATA_DIR", data_dir.path())
        .env("INTENTD_TCP_PORT", "0")
        .env("INTENTD_AUTH_TOKEN", AUTH_TOKEN)
        .env("MOCK_AGENT_SCRIPT_PATH", &mock_script)
        .env("MOCK_AGENT_BEHAVIOR", &behavior_json)
        .env("INTENTD_LOG", "warn")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let child = cmd.spawn().expect("spawn intentd serve");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut wss_port = 0u16;
    let mut fingerprint = String::new();

    while tokio::time::Instant::now() < deadline {
        if socket_path.exists() {
            if let Ok(client) = DaemonClient::connect(&ConnectionTarget::Local {
                socket_path: socket_path.clone(),
            })
            .await
            {
                if let Ok(status) = client.call("system.status", json!({})).await {
                    let port = status["port"].as_u64().unwrap_or(0);
                    let fp = status["fingerprint"].as_str().unwrap_or("");
                    if port > 0 && !fp.is_empty() {
                        wss_port = u16::try_from(port).expect("valid port");
                        fp.clone_into(&mut fingerprint);
                        break;
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert!(
        wss_port > 0 && !fingerprint.is_empty(),
        "intentd did not expose UDS + WSS within 30s"
    );

    Some(TestDaemon {
        _data_dir: data_dir,
        socket_path,
        wss_port,
        fingerprint,
        child,
    })
}

struct AcpTestClient {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
}

impl Drop for AcpTestClient {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

impl AcpTestClient {
    fn spawn(args: &[&str]) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_intentd-acp"));
        cmd.args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        let mut child = cmd.spawn().expect("spawn intentd-acp");
        let stdin = child.stdin.take();
        let stdout = BufReader::new(child.stdout.take().expect("stdout"));
        Self {
            child,
            stdin,
            stdout,
            next_id: 1,
        }
    }

    async fn send_frame(&mut self, value: &Value) {
        let mut line = serde_json::to_string(value).expect("encode JSON");
        line.push('\n');
        let stdin = self.stdin.as_mut().expect("stdin still open");
        stdin.write_all(line.as_bytes()).await.expect("write frame");
        stdin.flush().await.expect("flush frame");
    }

    async fn close_stdin_and_wait(&mut self) -> std::process::ExitStatus {
        self.stdin.take();
        tokio::time::timeout(Duration::from_secs(10), self.child.wait())
            .await
            .expect("intentd-acp exit after EOF")
            .expect("wait status")
    }

    async fn read_frame(&mut self, timeout_secs: u64) -> Value {
        let mut line = String::new();
        let n = tokio::time::timeout(
            Duration::from_secs(timeout_secs),
            self.stdout.read_line(&mut line),
        )
        .await
        .expect("timed out reading frame from intentd-acp")
        .expect("IO error reading frame from intentd-acp");
        assert!(n > 0, "intentd-acp closed stdout unexpectedly");
        serde_json::from_str(line.trim()).expect("valid JSON-RPC frame")
    }

    async fn request(&mut self, method: &str, params: Value) -> (Value, Vec<Value>) {
        let id = self.next_id;
        self.next_id += 1;
        self.send_frame(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
        .await;

        let mut updates = Vec::new();
        loop {
            let frame = self.read_frame(30).await;
            if frame.get("id").and_then(Value::as_u64) == Some(id) && frame.get("method").is_none()
            {
                assert!(
                    frame.get("error").is_none(),
                    "ACP `{method}` returned error: {frame}"
                );
                return (frame["result"].clone(), updates);
            }
            updates.push(frame);
        }
    }

    async fn notify(&mut self, method: &str, params: Value) {
        self.send_frame(&json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }))
        .await;
    }
}

#[tokio::test]
async fn e2e_local_uds_lifecycle_streaming_permissions_cancel_and_load() {
    let behavior = json!({
        "rules": [
            {
                "ifPromptContains": "need-perm",
                "clientCalls": [
                    {
                        "method": "session/request_permission",
                        "params": {
                            "sessionId": "mock-session-1",
                            "toolCall": {
                                "toolCallId": "tc-write-1",
                                "title": "Write config file"
                            },
                            "options": [
                                { "optionId": "allow_once", "name": "Allow once", "kind": "allow_once" },
                                { "optionId": "reject_once", "name": "Deny", "kind": "reject_once" }
                            ]
                        },
                        "assertResult": {
                            "outcome": { "outcome": "selected", "optionId": "allow_once" }
                        }
                    }
                ],
                "response": "Permission granted and write finished."
            },
            {
                "ifPromptContains": "hang-cancel",
                "rawUpdates": [
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": "Starting long task...\n" }
                    }
                ],
                "delayMs": 10000,
                "response": "Should be cancelled"
            },
            {
                "ifPromptContains": "stream-rich",
                "rawUpdates": [
                    {
                        "sessionUpdate": "agent_thought_chunk",
                        "content": { "type": "text", "text": "Checking workspace files..." }
                    },
                    {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "tc-read-1",
                        "title": "Read README.md",
                        "kind": "read",
                        "status": "in_progress",
                        "rawInput": { "path": "README.md" }
                    },
                    {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-read-1",
                        "status": "completed",
                        "rawOutput": "README contents ok"
                    }
                ],
                "usage": {
                    "inputTokens": 120,
                    "outputTokens": 45,
                    "cachedReadTokens": 10,
                    "cachedWriteTokens": 5,
                    "totalTokens": 180
                },
                "response": "Rich streaming answer complete."
            }
        ],
        "response": "Default mock reply."
    });

    let Some(daemon) = spawn_test_daemon(&behavior).await else {
        return;
    };

    let project_dir = TempDir::new().expect("temp project dir");
    let project_path = project_dir.path().to_string_lossy().into_owned();
    let socket_str = daemon.socket_path.to_string_lossy().into_owned();

    let mut acp = AcpTestClient::spawn(&["--socket", &socket_str, "--provider", "mock"]);

    // 1. initialize
    let (init, _) = acp
        .request(
            "initialize",
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {},
                "clientInfo": { "name": "pi-e2e-test", "version": "0.1.0" }
            }),
        )
        .await;
    assert_eq!(init["protocolVersion"], 1);
    assert_eq!(init["agentCapabilities"]["loadSession"], true);
    assert_eq!(
        init["agentCapabilities"]["promptCapabilities"]["image"],
        true
    );
    assert!(init["agentCapabilities"]["sessionCapabilities"]["list"].is_object());
    assert_eq!(init["agentInfo"]["name"], "intentd-acp");

    // 2. session/new creates a non-isolated workspace for cwd
    let (new1, _) = acp
        .request(
            "session/new",
            json!({ "cwd": project_path, "mcpServers": [] }),
        )
        .await;
    let session_id = new1["sessionId"].as_str().expect("sessionId").to_owned();
    assert!(session_id.starts_with("agent-"), "session_id={session_id}");
    assert_eq!(new1["modes"]["currentModeId"], "allow");
    let cfg_ids: Vec<&str> = new1["configOptions"]
        .as_array()
        .expect("configOptions")
        .iter()
        .filter_map(|o| o["id"].as_str())
        .collect();
    assert!(cfg_ids.contains(&"mode"), "configOptions={new1}");
    assert!(cfg_ids.contains(&"model"), "configOptions={new1}");

    // Drain available_commands_update emitted right after session/new
    let cmd_frame = acp.read_frame(10).await;
    assert_eq!(cmd_frame["method"], "session/update");
    assert_eq!(
        cmd_frame["params"]["update"]["sessionUpdate"],
        "available_commands_update"
    );

    // 3. Second session/new with the same cwd reuses the same workspace
    let (new2, _) = acp
        .request(
            "session/new",
            json!({ "cwd": project_path, "mcpServers": [] }),
        )
        .await;
    let session_id_2 = new2["sessionId"].as_str().expect("sessionId 2").to_owned();
    assert_ne!(session_id, session_id_2);
    let _ = acp.read_frame(10).await; // available_commands_update for session 2

    let direct_daemon = DaemonClient::connect(&ConnectionTarget::Local {
        socket_path: daemon.socket_path.clone(),
    })
    .await
    .expect("connect direct daemon");
    let ws_list = direct_daemon
        .call("workspace.list", json!({}))
        .await
        .expect("workspace.list");
    assert_eq!(
        ws_list["workspaces"].as_array().unwrap().len(),
        1,
        "second session/new must reuse the existing cwd workspace: {ws_list}"
    );
    assert_eq!(ws_list["workspaces"][0]["skipWorktree"], true);

    // 4. session/prompt streams thinking, tool_call, tool_call_update, and assistant text
    let (prompt_res, updates) = acp
        .request(
            "session/prompt",
            json!({
                "sessionId": session_id,
                "prompt": [{ "type": "text", "text": "please run stream-rich" }]
            }),
        )
        .await;
    assert_eq!(prompt_res["stopReason"], "end_turn");
    assert_eq!(
        prompt_res["usage"]["inputTokens"], 120,
        "expected per-turn usage on PromptResponse: {prompt_res}"
    );
    assert_eq!(prompt_res["usage"]["outputTokens"], 45);
    assert_eq!(prompt_res["usage"]["cachedReadTokens"], 10);
    assert_eq!(prompt_res["usage"]["cachedWriteTokens"], 5);
    assert_eq!(prompt_res["usage"]["totalTokens"], 180);

    let mut thought_text = String::new();
    let mut assistant_text = String::new();
    let mut saw_tool_call = false;
    let mut saw_tool_completed = false;
    for u in &updates {
        let upd = &u["params"]["update"];
        match upd["sessionUpdate"].as_str() {
            Some("agent_thought_chunk") => {
                thought_text.push_str(upd["content"]["text"].as_str().unwrap_or(""));
            }
            Some("agent_message_chunk") => {
                assistant_text.push_str(upd["content"]["text"].as_str().unwrap_or(""));
            }
            Some("tool_call") => {
                saw_tool_call = true;
                assert_eq!(upd["title"], "Read README.md");
                assert!(
                    upd["name"].as_str().is_some_and(|n| !n.is_empty()),
                    "tool_call must carry programmatic name: {upd}"
                );
                assert!(
                    upd["rawInput"].get("_acpTitle").is_none(),
                    "internal _acpTitle must be stripped from rawInput: {upd}"
                );
                assert_eq!(upd["rawInput"]["path"], "README.md");
            }
            Some("tool_call_update") if upd["status"].as_str() == Some("completed") => {
                saw_tool_completed = true;
            }
            _ => {}
        }
    }
    assert!(
        thought_text.contains("Checking workspace files"),
        "expected thought chunk, got updates={updates:?}"
    );
    assert!(saw_tool_call, "expected tool_call update: {updates:?}");
    assert!(
        saw_tool_completed,
        "expected completed tool_call_update: {updates:?}"
    );
    assert!(
        assistant_text.contains("Rich streaming answer complete."),
        "expected assistant text, got {assistant_text:?}"
    );

    // 5. /status slash command
    let (status_res, status_updates) = acp
        .request(
            "session/prompt",
            json!({
                "sessionId": session_id,
                "prompt": [{ "type": "text", "text": "/status" }]
            }),
        )
        .await;
    assert_eq!(status_res["stopReason"], "end_turn");
    let status_text: String = status_updates
        .iter()
        .filter_map(|u| u["params"]["update"]["content"]["text"].as_str())
        .collect();
    assert!(status_text.contains(&session_id), "status={status_text}");

    // 6. Switch mode to interactive and verify session/request_permission round-trip
    let (_, _) = acp
        .request(
            "session/set_mode",
            json!({ "sessionId": session_id, "modeId": "interactive" }),
        )
        .await;
    // Drain current_mode_update + config_option_update
    let m1 = acp.read_frame(10).await;
    let m2 = acp.read_frame(10).await;
    let mode_kinds = [
        m1["params"]["update"]["sessionUpdate"].as_str(),
        m2["params"]["update"]["sessionUpdate"].as_str(),
    ];
    assert!(mode_kinds.contains(&Some("current_mode_update")));
    assert!(mode_kinds.contains(&Some("config_option_update")));

    let perm_prompt_id = acp.next_id;
    acp.next_id += 1;
    acp.send_frame(&json!({
        "jsonrpc": "2.0",
        "id": perm_prompt_id,
        "method": "session/prompt",
        "params": {
            "sessionId": session_id,
            "prompt": [{ "type": "text", "text": "please run need-perm" }]
        }
    }))
    .await;

    let mut saw_perm_request = false;
    let mut perm_answer_text = String::new();
    let perm_stop = loop {
        let frame = acp.read_frame(30).await;
        if frame.get("method").and_then(Value::as_str) == Some("session/request_permission") {
            saw_perm_request = true;
            assert_eq!(frame["params"]["sessionId"], session_id);
            let req_id = frame["id"].clone();
            acp.send_frame(&json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "outcome": {
                        "outcome": "selected",
                        "optionId": "allow_once"
                    }
                }
            }))
            .await;
            continue;
        }
        if frame.get("id").and_then(Value::as_u64) == Some(perm_prompt_id)
            && frame.get("method").is_none()
        {
            assert!(frame.get("error").is_none(), "perm prompt error: {frame}");
            break frame["result"]["stopReason"]
                .as_str()
                .unwrap_or("")
                .to_owned();
        }
        if frame["params"]["update"]["sessionUpdate"] == "agent_message_chunk" {
            perm_answer_text.push_str(
                frame["params"]["update"]["content"]["text"]
                    .as_str()
                    .unwrap_or(""),
            );
        }
    };
    assert!(
        saw_perm_request,
        "expected ACP session/request_permission (stop={perm_stop}, text={perm_answer_text:?})"
    );
    assert_eq!(perm_stop, "end_turn");
    assert!(
        perm_answer_text.contains("Permission granted and write finished."),
        "perm_answer_text={perm_answer_text:?}"
    );

    // 7. session/cancel interrupts an in-flight turn cleanly
    let cancel_prompt_id = acp.next_id;
    acp.next_id += 1;
    acp.send_frame(&json!({
        "jsonrpc": "2.0",
        "id": cancel_prompt_id,
        "method": "session/prompt",
        "params": {
            "sessionId": session_id_2,
            "prompt": [{ "type": "text", "text": "please run hang-cancel" }]
        }
    }))
    .await;

    let mut cancel_sent = false;
    let cancel_stop = loop {
        let frame = acp.read_frame(30).await;
        if frame.get("id").and_then(Value::as_u64) == Some(cancel_prompt_id)
            && frame.get("method").is_none()
        {
            assert!(frame.get("error").is_none(), "cancel prompt error: {frame}");
            break frame["result"]["stopReason"]
                .as_str()
                .unwrap_or("")
                .to_owned();
        }
        if !cancel_sent && frame["params"]["update"]["sessionUpdate"] == "agent_message_chunk" {
            cancel_sent = true;
            acp.notify("session/cancel", json!({ "sessionId": session_id_2 }))
                .await;
        }
    };
    assert!(cancel_sent, "expected streamed chunk before cancel");
    assert_eq!(cancel_stop, "cancelled");

    // 8. session/list returns our active sessions for cwd
    let (listed, _) = acp
        .request("session/list", json!({ "cwd": project_path }))
        .await;
    let listed_ids: Vec<&str> = listed["sessions"]
        .as_array()
        .expect("sessions array")
        .iter()
        .filter_map(|s| s["sessionId"].as_str())
        .collect();
    assert!(listed_ids.contains(&session_id.as_str()), "listed={listed}");
    assert!(
        listed_ids.contains(&session_id_2.as_str()),
        "listed={listed}"
    );

    // 9. session/load on a fresh intentd-acp instance replays conversation history
    let mut acp2 = AcpTestClient::spawn(&["--socket", &socket_str, "--provider", "mock"]);
    let (_, _) = acp2
        .request(
            "initialize",
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {},
                "clientInfo": { "name": "pi-e2e-reload", "version": "0.1.0" }
            }),
        )
        .await;
    let (loaded, replay) = acp2
        .request(
            "session/load",
            json!({
                "sessionId": session_id,
                "cwd": project_path,
                "mcpServers": []
            }),
        )
        .await;
    assert_eq!(loaded["modes"]["currentModeId"], "interactive");
    let saw_replayed_user = replay
        .iter()
        .any(|f| f["params"]["update"]["sessionUpdate"] == "user_message_chunk");
    let saw_replayed_assistant = replay.iter().any(|f| {
        f["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
            && f["params"]["update"]["content"]["text"]
                .as_str()
                .is_some_and(|t| t.contains("Rich streaming answer complete."))
    });
    assert!(saw_replayed_user, "expected user replay: {replay:?}");
    assert!(
        saw_replayed_assistant,
        "expected assistant replay: {replay:?}"
    );

    // 10. Unprompted discovery session created via session/new is cleaned up on
    // clean EOF so Pi model discovery does not leave ghost empty agents behind.
    let mut acp_disc = AcpTestClient::spawn(&["--socket", &socket_str, "--provider", "mock"]);
    let (_, _) = acp_disc
        .request(
            "initialize",
            json!({ "protocolVersion": 1, "clientCapabilities": {} }),
        )
        .await;
    let (disc_sess, _) = acp_disc
        .request(
            "session/new",
            json!({ "cwd": project_path, "mcpServers": [] }),
        )
        .await;
    let disc_id = disc_sess["sessionId"].as_str().expect("disc_id").to_owned();
    let _ = acp_disc.read_frame(10).await; // available_commands_update
                                           // Close stdin cleanly and wait for intentd-acp to exit.
    let status = acp_disc.close_stdin_and_wait().await;
    assert!(
        status.success(),
        "intentd-acp should exit cleanly: {status}"
    );

    let ws_id = ws_list["workspaces"][0]["id"].as_str().expect("ws id");
    let agents_after = direct_daemon
        .call("agent.list", json!({ "workspaceId": ws_id }))
        .await
        .expect("agent.list after discovery cleanup");
    let remaining_ids: Vec<&str> = agents_after["agents"]
        .as_array()
        .expect("agents array")
        .iter()
        .filter_map(|a| a["id"].as_str())
        .collect();
    assert!(
        !remaining_ids.contains(&disc_id.as_str()),
        "unprompted discovery session {disc_id} should be deleted on EOF: {agents_after}"
    );
    assert!(
        remaining_ids.contains(&session_id.as_str()),
        "prompted session {session_id} must remain: {agents_after}"
    );
}

#[tokio::test]
async fn e2e_remote_wss_pair_uri_and_tailcat_pipe_route() {
    let behavior = json!({
        "response": "Remote WSS reply ok."
    });

    let Some(daemon) = spawn_test_daemon(&behavior).await else {
        return;
    };

    let project_dir = TempDir::new().expect("temp project dir");
    let project_path = project_dir.path().to_string_lossy().into_owned();

    // 1. Direct pinned WSS via intent://pair?v=1&...
    let direct_pair_uri = format!(
        "intent://pair?v=1&host=127.0.0.1&port={}&fp={}&token={AUTH_TOKEN}",
        daemon.wss_port, daemon.fingerprint
    );
    let mut acp_wss = AcpTestClient::spawn(&["--pair-uri", &direct_pair_uri, "--provider", "mock"]);
    let (_, _) = acp_wss
        .request(
            "initialize",
            json!({ "protocolVersion": 1, "clientCapabilities": {} }),
        )
        .await;
    let (sess, _) = acp_wss
        .request(
            "session/new",
            json!({ "cwd": project_path, "mcpServers": [] }),
        )
        .await;
    let sid = sess["sessionId"].as_str().expect("sid").to_owned();
    let _ = acp_wss.read_frame(10).await; // available_commands_update

    let (prompt_res, updates) = acp_wss
        .request(
            "session/prompt",
            json!({
                "sessionId": sid,
                "prompt": [{ "type": "text", "text": "hello over direct wss" }]
            }),
        )
        .await;
    assert_eq!(prompt_res["stopReason"], "end_turn");
    let text: String = updates
        .iter()
        .filter_map(|u| u["params"]["update"]["content"]["text"].as_str())
        .collect();
    assert!(text.contains("Remote WSS reply ok."), "wss text={text:?}");

    // 2. Tailcat pipe-client route via `tc=` in pairing URI + `--tailcat-bin`
    let shim_dir = TempDir::new().expect("tailcat shim dir");
    let shim_path = shim_dir.path().join("fake-tailcat.mjs");
    let shim_source = r"#!/usr/bin/env node
import net from 'node:net';
const addr = process.argv[2];
const port = Number(process.argv[3]);
if (addr !== 'tc-e2e-route' || !Number.isInteger(port) || port <= 0) {
  process.exit(2);
}
const sock = net.connect({ host: '127.0.0.1', port });
process.stdin.pipe(sock);
sock.pipe(process.stdout);
sock.on('error', () => process.exit(1));
sock.on('close', () => process.exit(0));
";
    std::fs::write(&shim_path, shim_source).expect("write fake tailcat shim");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&shim_path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod fake tailcat shim");
    }

    let tc_pair_uri = format!(
        "intent://pair?v=1&port={}&fp={}&token={AUTH_TOKEN}&tc=tc-e2e-route",
        daemon.wss_port, daemon.fingerprint
    );
    let shim_str = shim_path.to_string_lossy().into_owned();
    let mut acp_tc = AcpTestClient::spawn(&[
        "--pair-uri",
        &tc_pair_uri,
        "--tailcat-bin",
        &shim_str,
        "--provider",
        "mock",
    ]);
    let (_, _) = acp_tc
        .request(
            "initialize",
            json!({ "protocolVersion": 1, "clientCapabilities": {} }),
        )
        .await;
    let (tc_sess, _) = acp_tc
        .request(
            "session/new",
            json!({ "cwd": project_path, "mcpServers": [] }),
        )
        .await;
    let tc_sid = tc_sess["sessionId"].as_str().expect("tc sid").to_owned();
    let _ = acp_tc.read_frame(10).await; // available_commands_update

    let (tc_res, tc_updates) = acp_tc
        .request(
            "session/prompt",
            json!({
                "sessionId": tc_sid,
                "prompt": [{ "type": "text", "text": "hello over tailcat" }]
            }),
        )
        .await;
    assert_eq!(tc_res["stopReason"], "end_turn");
    let tc_text: String = tc_updates
        .iter()
        .filter_map(|u| u["params"]["update"]["content"]["text"].as_str())
        .collect();
    assert!(
        tc_text.contains("Remote WSS reply ok."),
        "tailcat text={tc_text:?}"
    );
}
