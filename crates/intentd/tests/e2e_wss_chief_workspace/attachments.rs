//! Assistant (`__chief__`) attachments over pinned-TLS WSS against a live
//! `intentd serve`: the hello advertises `chiefAttachments: 1`, a screenshot
//! placed in the Assistant reads back through `file.getAttachmentInfo` and
//! `file.readChunk` (the capture editor's path), and an `attachmentId` image
//! reference on an Assistant send reaches the provider as the same image.

use super::{
    await_uds, client_config, common, connect_ws, gate, poll_conversation, spawn_serve,
    temp_data_dir, wss_rpc_envelope, Daemon, CHIEF_WORKSPACE_ID, TOKEN,
};
use base64::Engine as _;
use serde_json::{json, Value};

/// A 1×1 PNG: real image bytes the provider accepts.
const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==";

#[track_caller]
fn ok(envelope: &Value, what: &str) -> Value {
    assert!(envelope.get("error").is_none(), "{what}: {envelope}");
    envelope["result"].clone()
}

#[tokio::test]
async fn assistant_screenshot_places_reads_back_and_reaches_the_agent_over_wss() {
    let Some(script) = gate("WSS Assistant attachments E2E") else {
        return;
    };
    let data_dir_guard = temp_data_dir();
    let data_dir = data_dir_guard.path().to_path_buf();
    let prompt_log = data_dir.join("assistant-attachment-prompts.jsonl");
    let prompt_log_str = prompt_log.to_string_lossy().into_owned();
    let behavior = json!({ "response": "seen" }).to_string();
    let env: [(&str, &str); 4] = [
        ("INTENTD_AUTH_TOKEN", TOKEN),
        ("MOCK_AGENT_SCRIPT_PATH", &script),
        ("MOCK_AGENT_BEHAVIOR", &behavior),
        ("MOCK_AGENT_PROMPT_LOG", &prompt_log_str),
    ];
    let _daemon = Daemon {
        child: spawn_serve(&data_dir, "both", &env),
    };
    let socket = data_dir.join("intentd.sock");
    assert!(await_uds(&socket).await, "daemon did not start");
    let status = common::await_wss_status(&socket).await;
    let port =
        u16::try_from(status["result"]["port"].as_u64().expect("port")).expect("value fits in u16");
    let fingerprint = status["result"]["fingerprint"]
        .as_str()
        .expect("fingerprint")
        .to_string();
    let mut rpc = connect_ws(port, client_config(&fingerprint)).await;

    let hello = ok(
        &wss_rpc_envelope(
            &mut rpc,
            1,
            "client.hello",
            json!({ "clientId": "assistant-attachments" }),
        )
        .await,
        "client.hello",
    );
    assert_eq!(
        hello["server"]["capabilities"]["chiefAttachments"],
        json!(1),
        "hello advertises Assistant attachments: {hello}"
    );

    let created = ok(
        &wss_rpc_envelope(
            &mut rpc,
            2,
            "agent.create",
            json!({
                "workspaceId": CHIEF_WORKSPACE_ID, "name": "Screenshot chat",
                "model": "default", "provider": "mock",
            }),
        )
        .await,
        "agent.create",
    );
    let agent_id = created["agent"]["id"]
        .as_str()
        .expect("agent id")
        .to_string();

    let bytes = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .expect("png");
    let placed = ok(
        &wss_rpc_envelope(
            &mut rpc,
            3,
            "file.placeAttachment",
            json!({
                "workspaceId": CHIEF_WORKSPACE_ID,
                "fileName": "capture-original.png",
                "data": PNG,
                "mimeType": "image/png",
                "idempotencyKey": "assistant-attachments-e2e",
            }),
        )
        .await,
        "file.placeAttachment",
    );
    let attachment_id = placed["attachmentId"]
        .as_str()
        .expect("attachmentId")
        .to_string();
    let path = placed["path"].as_str().expect("path").to_string();
    assert_eq!(path, ".intent/attachments/capture-original.png", "{placed}");
    assert_eq!(placed["size"], json!(bytes.len()), "{placed}");
    assert_eq!(
        std::fs::read(intent_core::chief_cwd_root(&data_dir).join(&path)).expect("placed file"),
        bytes,
        "the screenshot lives in the Assistant root"
    );

    let info = ok(
        &wss_rpc_envelope(
            &mut rpc,
            4,
            "file.getAttachmentInfo",
            json!({ "workspaceId": CHIEF_WORKSPACE_ID, "attachmentId": attachment_id }),
        )
        .await,
        "file.getAttachmentInfo",
    );
    assert_eq!(info["exists"], json!(true), "{info}");
    assert_eq!(info["path"], json!(path), "{info}");
    assert_eq!(info["size"], json!(bytes.len()), "{info}");

    let chunk = ok(
        &wss_rpc_envelope(
            &mut rpc,
            5,
            "file.readChunk",
            json!({
                "workspaceId": CHIEF_WORKSPACE_ID, "path": path,
                "offset": 0, "length": bytes.len(),
            }),
        )
        .await,
        "file.readChunk",
    );
    assert_eq!(chunk["content"], json!(PNG), "{chunk}");
    assert_eq!(chunk["bytesRead"], json!(bytes.len()), "{chunk}");

    let sent = ok(
        &wss_rpc_envelope(
            &mut rpc,
            6,
            "agent.sendMessage",
            json!({
                "workspaceId": CHIEF_WORKSPACE_ID, "agentId": agent_id,
                "content": "ASSISTANT_SCREENSHOT_TURN",
                "imageBlocks": [{ "type": "image", "attachmentId": attachment_id, "mimeType": "image/png" }],
            }),
        )
        .await,
        "agent.sendMessage",
    );
    assert_eq!(sent["success"], json!(true), "{sent}");
    poll_conversation(&mut rpc, 100, &agent_id, "assistant reply", |messages| {
        messages
            .as_array()?
            .iter()
            .any(|m| m["role"] == "assistant")
            .then_some(())
    })
    .await;

    let log = std::fs::read_to_string(&prompt_log).expect("provider prompt log");
    let prompt: Value = log
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|p| {
            p["text"]
                .as_str()
                .is_some_and(|t| t.contains("ASSISTANT_SCREENSHOT_TURN"))
        })
        .expect("the Assistant turn reached the provider");
    let images: Vec<&Value> = prompt["blocks"]
        .as_array()
        .expect("prompt blocks")
        .iter()
        .filter(|b| b["type"] == "image")
        .collect();
    assert_eq!(images.len(), 1, "one image block: {prompt}");
    assert_eq!(images[0]["data"], json!(PNG), "the placed bytes: {prompt}");
    assert_eq!(images[0]["mimeType"], json!("image/png"), "{prompt}");
    let _ = wss_rpc_envelope(&mut rpc, 200, "agent.stop", json!({ "agentId": agent_id })).await;
}
