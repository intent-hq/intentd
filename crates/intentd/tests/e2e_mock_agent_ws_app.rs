//! E2E coverage for chief-gated ws.app.* surface via mock ACP agent.
//!
//! Drives real MCP tool invocations through the `workspace_api` tool with the
//! mock-acp-agent.mjs fixture, asserting:
//! - ws.app.workspaces.list returns user workspaces (never __chief__), and
//!   ws.app.workspaces.search finds one by title
//! - ws.app.agents.list returns agent metadata
//! - ws.app.proposal.show persists application/vnd.intent.proposal+json resource
//! - Non-chief workspace agents are gated from ws.app.*
//!
//! Pattern: reuses the harness from `e2e_mock_agent_workspace_api_bindings.rs`.

use crate::common;

use std::collections::BTreeMap;
use std::sync::Arc;

use intent_acp::{EventSink, SpawnOptions};
use intent_core::{now_iso, AgentId, Workspace, WorkspaceApi, WorkspaceId, CHIEF_WORKSPACE_ID};
use intent_providers::ProviderConfig;
use intent_services::{AgentManager, BusEventSink, EventBus, Services, SubscriptionFilter};
use intent_store::Store;
use serde_json::json;

fn workspace(id: &WorkspaceId, path: Option<std::path::PathBuf>, title: &str) -> Workspace {
    let ts = now_iso();
    Workspace {
        id: id.clone(),
        title: title.to_string(),
        branch: "main".to_string(),
        created_at: ts.clone(),
        updated_at: ts,
        path: path.as_ref().map(|p| p.to_string_lossy().to_string()),
        worktree_path: path.map(|p| p.to_string_lossy().to_string()),
        ..Default::default()
    }
}

fn gate() -> Option<String> {
    let script = std::env::var("MOCK_AGENT_SCRIPT_PATH").unwrap_or_else(|_| {
        format!(
            "{}/tests/fixtures/mock-acp-agent.mjs",
            env!("CARGO_MANIFEST_DIR")
        )
    });
    if intent_providers::resolve_on_path("node").is_none() {
        eprintln!("skipping ws.app e2e: node not on PATH");
        return None;
    }
    if !std::path::Path::new(&script).exists() {
        eprintln!("skipping ws.app e2e: script missing at {script}");
        return None;
    }
    Some(script)
}

/// Gap 1 (P2): Chief-workspace agent calls ws.app.workspaces.list via MCP and
/// receives 2+ seeded user workspaces (never __chief__).
#[intent_test_macros::daemon_test]
async fn chief_agent_ws_app_workspaces_list() {
    let Some(script) = gate() else { return };

    let db_dir = common::test_tempdir("intentd-e2e-ws-app-");
    let db = db_dir.path().join("intentd.db");
    let store = Store::open(&db).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let ws_root = common::hermetic_workspaces_root();
    let services = Services::new_isolated(store.clone())
        .with_workspaces_root(ws_root.path().to_path_buf())
        .with_settings_registry(common::registry_with_default_provider(ws_root.path()))
        .with_event_bus(bus.clone());
    // Pin `workspaceApi.toonOutput` off so the workspace_api tool body stays
    // plain JSON for the serde_json assertions below (TOON is on by default).
    services
        .settings_update(json!([{ "path": "workspaceApi.toonOutput", "value": false }]))
        .await
        .expect("disable toonOutput");

    // Seed 2+ user workspaces
    let ws1 = WorkspaceId::new();
    store
        .insert_workspace(&workspace(&ws1, None, "Amber Forest"))
        .await
        .expect("insert ws1");

    let ws2 = WorkspaceId::new();
    store
        .insert_workspace(&workspace(&ws2, None, "Indigo Valley"))
        .await
        .expect("insert ws2");

    // Create a chief-workspace agent
    let chief_ws = WorkspaceId(CHIEF_WORKSPACE_ID.to_string());
    let agent_val = services
        .agent_create(
            chief_ws.clone(),
            Some("Chief E2E".into()),
            None,
            None,
            None,
            None,
            intent_core::AgentCreateExtra::default(),
        )
        .await
        .expect("create chief agent");
    let agent_id = AgentId::from(agent_val["agent"]["id"].as_str().unwrap());

    let script_static: &'static str = Box::leak(script.into_boxed_str());
    let base_args: &'static [&'static str] = Box::leak(vec![script_static].into_boxed_slice());
    let provider = ProviderConfig {
        command: "node",
        base_args,
        supports_authenticate: true,
        supports_mcp_config: true,
        mcp_config_flag: Some("--mcp-config"),
        ..*intent_providers::find_provider("mock").unwrap()
    };

    // Call ws.app.workspaces.list via MCP
    let js = r"
        const result = await ws.app.workspaces.list({});
        const found = await ws.app.workspaces.search('indigo');
        return { workspaces: result, found };
    ";

    let behavior = json!({
        "toolCall": {
            "name": "workspace_api",
            "arguments": { "code": js, "summary": "ws.app.workspaces.list e2e" }
        },
        "response": "list workspaces",
        "emitToolBlocks": true,
    })
    .to_string();

    let mut extra_env = BTreeMap::new();
    extra_env.insert("MOCK_AGENT_BEHAVIOR".to_string(), behavior);
    // Guarded agent cwd: context-engine children (auggie) write logs into
    // their cwd; a bare temp_dir() would leak them at the TMPDIR root.
    let cwd_dir = common::test_tempdir("itd-agent-cwd-");
    let cwd = cwd_dir.path().to_path_buf();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&cwd);
    opts.extra_env = extra_env;

    let sink: Arc<dyn EventSink> = Arc::new(BusEventSink::new(bus.clone()));
    let manager = AgentManager::new(services.clone(), sink, 8)
        .with_mcp_bridge_exe(env!("CARGO_BIN_EXE_intentd"));

    manager
        .create_agent(
            agent_id.clone(),
            chief_ws.clone(),
            "Chief E2E",
            "interactive",
            cwd.clone(),
            &opts,
        )
        .await
        .expect("create_agent");
    let acp_session = manager
        .start_session(&agent_id, cwd.clone(), &provider)
        .await
        .expect("start_session");
    let block: intent_acp::session::ContentBlock =
        serde_json::from_value(json!({ "type": "text", "text": "list workspaces" })).unwrap();
    let stop = manager
        .run_turn(&agent_id, &chief_ws, &acp_session, vec![block], None)
        .await
        .expect("run_turn");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    // Assert the persisted tool output contains the seeded workspaces and __chief__ is excluded
    let transcript = services
        .agent_get_conversation(
            agent_id.clone(),
            None,
            Some(chief_ws.clone()),
            None,
            None,
            None,
            None,
            false,
        )
        .await
        .expect("get conversation");
    let messages = transcript["messages"].as_array().expect("messages array");
    let tool_outputs: Vec<_> = messages
        .iter()
        .filter_map(|m| m["contentBlocks"].as_array())
        .flatten()
        .filter_map(|b| {
            if b["type"] == "tool_result" {
                // output is an array of MCP content blocks; extract the first text block
                b["output"]
                    .as_array()
                    .and_then(|arr| arr.first())
                    .and_then(|item| item["text"].as_str())
            } else {
                None
            }
        })
        .collect();
    assert!(
        !tool_outputs.is_empty(),
        "Expected tool result blocks in transcript"
    );
    let last_output = tool_outputs.last().expect("tool outputs");
    let output_json: serde_json::Value =
        serde_json::from_str(last_output).expect("tool output should be JSON");
    let workspaces = output_json["workspaces"]
        .as_array()
        .expect("workspaces array");
    assert!(
        workspaces
            .iter()
            .any(|w| w["title"] == json!("Amber Forest")),
        "Expected seeded 'Amber Forest' workspace"
    );
    assert!(
        workspaces
            .iter()
            .any(|w| w["title"] == json!("Indigo Valley")),
        "Expected seeded 'Indigo Valley' workspace"
    );
    assert!(
        !workspaces
            .iter()
            .any(|w| w["id"] == json!(CHIEF_WORKSPACE_ID)),
        "Expected __chief__ to be excluded from list"
    );
    // ws.app.workspaces.search reaches the daemon through the same bridge.
    let found = output_json["found"]["matches"]
        .as_array()
        .expect("search matches");
    assert_eq!(found.len(), 1, "{}", output_json["found"]);
    assert_eq!(found[0]["id"], json!(ws2.as_str()));
    assert_eq!(found[0]["matchedOn"], json!(["title"]));
    assert!(found[0]["markdownLink"].is_string(), "{}", found[0]);

    manager.shutdown().await;
}

/// Gap 2 (P2): Chief-workspace agent calls ws.app.proposal.show and the
/// persisted transcript contains the application/vnd.intent.proposal+json
/// resource content item.
#[intent_test_macros::daemon_test]
async fn chief_agent_ws_app_proposal_resource_persisted() {
    let Some(script) = gate() else { return };

    let db_dir = common::test_tempdir("intentd-e2e-ws-app-prop-");
    let db = db_dir.path().join("intentd.db");
    let store = Store::open(&db).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let ws_root = common::hermetic_workspaces_root();
    let services = Services::new_isolated(store.clone())
        .with_workspaces_root(ws_root.path().to_path_buf())
        .with_settings_registry(common::registry_with_default_provider(ws_root.path()))
        .with_event_bus(bus.clone());

    // Create a chief-workspace agent
    let chief_ws = WorkspaceId(CHIEF_WORKSPACE_ID.to_string());
    let agent_val = services
        .agent_create(
            chief_ws.clone(),
            Some("Chief Proposal E2E".into()),
            None,
            None,
            None,
            None,
            intent_core::AgentCreateExtra::default(),
        )
        .await
        .expect("create chief agent");
    let agent_id = AgentId::from(agent_val["agent"]["id"].as_str().unwrap());

    let script_static: &'static str = Box::leak(script.into_boxed_str());
    let base_args: &'static [&'static str] = Box::leak(vec![script_static].into_boxed_slice());
    let provider = ProviderConfig {
        command: "node",
        base_args,
        supports_authenticate: true,
        supports_mcp_config: true,
        mcp_config_flag: Some("--mcp-config"),
        ..*intent_providers::find_provider("mock").unwrap()
    };

    // Call ws.app.proposal.show via MCP
    let js = r#"
        const proposal = {
            kind: "settings-change",
            payload: { key: "test.setting", value: "new-value" },
            preview: {
                title: "Update Test Setting",
                description: "Change test setting to new value"
            }
        };
        const result = await ws.app.proposal.show(proposal);
        return result;
    "#;

    let behavior = json!({
        "toolCall": {
            "name": "workspace_api",
            "arguments": { "code": js, "summary": "ws.app.proposal.show e2e" }
        },
        "response": "show proposal",
        "emitToolBlocks": true,
    })
    .to_string();

    let mut extra_env = BTreeMap::new();
    extra_env.insert("MOCK_AGENT_BEHAVIOR".to_string(), behavior);
    // Guarded agent cwd: context-engine children (auggie) write logs into
    // their cwd; a bare temp_dir() would leak them at the TMPDIR root.
    let cwd_dir = common::test_tempdir("itd-agent-cwd-");
    let cwd = cwd_dir.path().to_path_buf();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&cwd);
    opts.extra_env = extra_env;

    let sink: Arc<dyn EventSink> = Arc::new(BusEventSink::new(bus.clone()));
    let manager = AgentManager::new(services.clone(), sink, 8)
        .with_mcp_bridge_exe(env!("CARGO_BIN_EXE_intentd"));

    manager
        .create_agent(
            agent_id.clone(),
            chief_ws.clone(),
            "Chief Proposal E2E",
            "interactive",
            cwd.clone(),
            &opts,
        )
        .await
        .expect("create_agent");
    let acp_session = manager
        .start_session(&agent_id, cwd.clone(), &provider)
        .await
        .expect("start_session");
    let block: intent_acp::session::ContentBlock =
        serde_json::from_value(json!({ "type": "text", "text": "show proposal" })).unwrap();
    let stop = manager
        .run_turn(&agent_id, &chief_ws, &acp_session, vec![block], None)
        .await
        .expect("run_turn");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    // Verify the proposal resource block is persisted in the transcript.
    // ws.app.proposal.show returns MCP content items: [text, resource].
    // The mock agent emits these via tool_call_update.rawOutput, which the daemon
    // stores in the tool_result block's `output` array.
    let conversation = services
        .agent_get_conversation(
            agent_id.clone(),
            None,
            Some(chief_ws.clone()),
            None,
            None,
            None,
            None,
            false,
        )
        .await
        .expect("read conversation");
    let messages = conversation["messages"].as_array().expect("messages array");

    let has_proposal_resource = messages.iter().any(|msg| {
        if let Some(blocks) = msg["contentBlocks"].as_array() {
            blocks.iter().any(|block| {
                // The resource is nested in tool_result.output[N].resource
                if block["type"] == "tool_result" {
                    if let Some(output) = block["output"].as_array() {
                        return output.iter().any(|item| {
                            item["type"] == "resource"
                                && item["resource"]["mimeType"]
                                    == "application/vnd.intent.proposal+json"
                        });
                    }
                }
                false
            })
        } else {
            false
        }
    });
    assert!(
        has_proposal_resource,
        "Proposal resource not found in persisted transcript: {}",
        serde_json::to_string_pretty(&conversation).unwrap()
    );

    // §7.1: the proposal resource is ALSO lifted into its own standalone
    // top-level block right after the tool_result, so the FE can render a
    // ProposalCard without digging through tool output.
    let has_standalone_proposal_block = messages.iter().any(|msg| {
        msg["contentBlocks"].as_array().is_some_and(|blocks| {
            blocks.iter().any(|block| {
                block["type"] == "resource"
                    && block["resource"]["mimeType"] == "application/vnd.intent.proposal+json"
                    && block["id"].is_string()
            })
        })
    });
    assert!(
        has_standalone_proposal_block,
        "Standalone proposal resource block not found in persisted transcript: {}",
        serde_json::to_string_pretty(&conversation).unwrap()
    );

    manager.shutdown().await;
}

/// intent-hq/monorepo#511 regression class: a provider that collapses the MCP
/// content items into `{ output: "<stringified {ok, proposal}>" }` (auggie's
/// shape — the resource item is dropped entirely) still yields the standalone
/// proposal-resource block in the persisted transcript via the fallback lift.
#[intent_test_macros::daemon_test]
async fn chief_agent_ws_app_proposal_lifted_from_collapsed_output() {
    let Some(script) = gate() else { return };

    let db_dir = common::test_tempdir("intentd-e2e-ws-app-collapse-");
    let db = db_dir.path().join("intentd.db");
    let store = Store::open(&db).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let ws_root = common::hermetic_workspaces_root();
    let services = Services::new_isolated(store.clone())
        .with_workspaces_root(ws_root.path().to_path_buf())
        .with_settings_registry(common::registry_with_default_provider(ws_root.path()))
        .with_event_bus(bus.clone());

    // Create a chief-workspace agent
    let chief_ws = WorkspaceId(CHIEF_WORKSPACE_ID.to_string());
    let agent_val = services
        .agent_create(
            chief_ws.clone(),
            Some("Chief Collapse E2E".into()),
            None,
            None,
            None,
            None,
            intent_core::AgentCreateExtra::default(),
        )
        .await
        .expect("create chief agent");
    let agent_id = AgentId::from(agent_val["agent"]["id"].as_str().unwrap());

    let script_static: &'static str = Box::leak(script.into_boxed_str());
    let base_args: &'static [&'static str] = Box::leak(vec![script_static].into_boxed_slice());
    let provider = ProviderConfig {
        command: "node",
        base_args,
        supports_authenticate: true,
        supports_mcp_config: true,
        mcp_config_flag: Some("--mcp-config"),
        ..*intent_providers::find_provider("mock").unwrap()
    };

    // Call ws.app.proposal.show via MCP; the mock collapses the tool output.
    let js = r#"
        const proposal = {
            kind: "settings-change",
            payload: { key: "test.setting", value: "new-value" },
            preview: {
                title: "Update Test Setting",
                description: "Change test setting to new value"
            }
        };
        const result = await ws.app.proposal.show(proposal);
        return result;
    "#;

    let behavior = json!({
        "toolCall": {
            "name": "workspace_api",
            "arguments": { "code": js, "summary": "ws.app.proposal.show collapsed e2e" }
        },
        "response": "show proposal",
        "emitToolBlocks": true,
        "collapseToolOutput": true,
    })
    .to_string();

    let mut extra_env = BTreeMap::new();
    extra_env.insert("MOCK_AGENT_BEHAVIOR".to_string(), behavior);
    // Guarded agent cwd: context-engine children (auggie) write logs into
    // their cwd; a bare temp_dir() would leak them at the TMPDIR root.
    let cwd_dir = common::test_tempdir("itd-agent-cwd-");
    let cwd = cwd_dir.path().to_path_buf();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&cwd);
    opts.extra_env = extra_env;

    let sink: Arc<dyn EventSink> = Arc::new(BusEventSink::new(bus.clone()));
    let manager = AgentManager::new(services.clone(), sink, 8)
        .with_mcp_bridge_exe(env!("CARGO_BIN_EXE_intentd"));

    manager
        .create_agent(
            agent_id.clone(),
            chief_ws.clone(),
            "Chief Collapse E2E",
            "interactive",
            cwd.clone(),
            &opts,
        )
        .await
        .expect("create_agent");
    let acp_session = manager
        .start_session(&agent_id, cwd.clone(), &provider)
        .await
        .expect("start_session");
    let block: intent_acp::session::ContentBlock =
        serde_json::from_value(json!({ "type": "text", "text": "show proposal" })).unwrap();
    let stop = manager
        .run_turn(&agent_id, &chief_ws, &acp_session, vec![block], None)
        .await
        .expect("run_turn");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    let conversation = services
        .agent_get_conversation(
            agent_id.clone(),
            None,
            Some(chief_ws.clone()),
            None,
            None,
            None,
            None,
            false,
        )
        .await
        .expect("read conversation");
    let messages = conversation["messages"].as_array().expect("messages array");

    // The collapsed tool_result carries NO resource item — the output is the
    // provider-flattened `{ output: "<string>" }` object.
    let collapsed_result_present = messages.iter().any(|msg| {
        msg["contentBlocks"].as_array().is_some_and(|blocks| {
            blocks.iter().any(|block| {
                block["type"] == "tool_result" && block["output"]["output"].is_string()
            })
        })
    });
    assert!(
        collapsed_result_present,
        "Expected the collapsed tool_result shape in transcript: {}",
        serde_json::to_string_pretty(&conversation).unwrap()
    );

    // §7.1 fallback: the standalone proposal-resource block is still lifted,
    // rebuilt from the daemon's own {ok, proposal} payload.
    let standalone = messages.iter().find_map(|msg| {
        msg["contentBlocks"].as_array().and_then(|blocks| {
            blocks.iter().find(|block| {
                block["type"] == "resource"
                    && block["resource"]["mimeType"] == "application/vnd.intent.proposal+json"
                    && block["id"].is_string()
            })
        })
    });
    let standalone = standalone.unwrap_or_else(|| {
        panic!(
            "Standalone proposal resource block not lifted from collapsed output: {}",
            serde_json::to_string_pretty(&conversation).unwrap()
        )
    });
    assert_eq!(standalone["resource"]["name"], "Update Test Setting");
    assert_eq!(
        standalone["resource"]["uri"],
        "intent-proposal://settings-change/Update%20Test%20Setting"
    );
    let text = standalone["resource"]["text"].as_str().expect("text");
    let parsed: serde_json::Value = serde_json::from_str(text).expect("proposal text parses");
    assert_eq!(parsed["kind"], "settings-change");
    assert_eq!(parsed["payload"]["key"], "test.setting");

    manager.shutdown().await;
}

/// §7.1 deterministic attach: a provider whose tool echo is GARBLED beyond
/// repair (collapsed, truncated, and corrupted — neither the resource item
/// nor a parseable `{ok, proposal}` payload survives, so both the array path
/// and the collapsed-output lift fail) still yields the standalone
/// proposal-resource block in the persisted transcript, because
/// `ws.app.proposal.show`'s dispatch registered the canonical payload in the
/// turn-attachment registry in-process and the transcript writer claims it
/// when the tool call completes.
#[intent_test_macros::daemon_test]
async fn chief_agent_ws_app_proposal_attached_from_garbled_output() {
    let Some(script) = gate() else { return };

    let db_dir = common::test_tempdir("intentd-e2e-ws-app-garble-");
    let db = db_dir.path().join("intentd.db");
    let store = Store::open(&db).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let ws_root = common::hermetic_workspaces_root();
    let services = Services::new_isolated(store.clone())
        .with_workspaces_root(ws_root.path().to_path_buf())
        .with_settings_registry(common::registry_with_default_provider(ws_root.path()))
        .with_event_bus(bus.clone());

    let chief_ws = WorkspaceId(CHIEF_WORKSPACE_ID.to_string());
    let agent_val = services
        .agent_create(
            chief_ws.clone(),
            Some("Chief Garble E2E".into()),
            None,
            None,
            None,
            None,
            intent_core::AgentCreateExtra::default(),
        )
        .await
        .expect("create chief agent");
    let agent_id = AgentId::from(agent_val["agent"]["id"].as_str().unwrap());

    let script_static: &'static str = Box::leak(script.into_boxed_str());
    let base_args: &'static [&'static str] = Box::leak(vec![script_static].into_boxed_slice());
    let provider = ProviderConfig {
        command: "node",
        base_args,
        supports_authenticate: true,
        supports_mcp_config: true,
        mcp_config_flag: Some("--mcp-config"),
        ..*intent_providers::find_provider("mock").unwrap()
    };

    // Call ws.app.proposal.show via MCP; the mock garbles the tool output.
    let js = r#"
        const proposal = {
            kind: "settings-change",
            payload: { key: "test.setting", value: "new-value" },
            preview: {
                title: "Update Test Setting",
                description: "Change test setting to new value"
            }
        };
        const result = await ws.app.proposal.show(proposal);
        return result;
    "#;

    let behavior = json!({
        "toolCall": {
            "name": "workspace_api",
            "arguments": { "code": js, "summary": "ws.app.proposal.show garbled e2e" }
        },
        "response": "show proposal",
        "emitToolBlocks": true,
        "garbleToolOutput": true,
    })
    .to_string();

    let mut extra_env = BTreeMap::new();
    extra_env.insert("MOCK_AGENT_BEHAVIOR".to_string(), behavior);
    // Guarded agent cwd: context-engine children (auggie) write logs into
    // their cwd; a bare temp_dir() would leak them at the TMPDIR root.
    let cwd_dir = common::test_tempdir("itd-agent-cwd-");
    let cwd = cwd_dir.path().to_path_buf();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&cwd);
    opts.extra_env = extra_env;

    let sink: Arc<dyn EventSink> = Arc::new(BusEventSink::new(bus.clone()));
    let manager = AgentManager::new(services.clone(), sink, 8)
        .with_mcp_bridge_exe(env!("CARGO_BIN_EXE_intentd"));

    manager
        .create_agent(
            agent_id.clone(),
            chief_ws.clone(),
            "Chief Garble E2E",
            "interactive",
            cwd.clone(),
            &opts,
        )
        .await
        .expect("create_agent");
    let acp_session = manager
        .start_session(&agent_id, cwd.clone(), &provider)
        .await
        .expect("start_session");
    let block: intent_acp::session::ContentBlock =
        serde_json::from_value(json!({ "type": "text", "text": "show proposal" })).unwrap();
    let stop = manager
        .run_turn(&agent_id, &chief_ws, &acp_session, vec![block], None)
        .await
        .expect("run_turn");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    let conversation = services
        .agent_get_conversation(
            agent_id.clone(),
            None,
            Some(chief_ws.clone()),
            None,
            None,
            None,
            None,
            false,
        )
        .await
        .expect("read conversation");
    let messages = conversation["messages"].as_array().expect("messages array");

    // The garbled tool_result is preserved as echoed — truncated/corrupted,
    // NOT a parseable {ok, proposal} payload and NOT a content-item array.
    let garbled_result_present = messages.iter().any(|msg| {
        msg["contentBlocks"].as_array().is_some_and(|blocks| {
            blocks.iter().any(|block| {
                block["type"] == "tool_result"
                    && block["output"]["output"]
                        .as_str()
                        .is_some_and(|s| s.starts_with("[tool ran]"))
            })
        })
    });
    assert!(
        garbled_result_present,
        "Expected the garbled tool_result shape in transcript: {}",
        serde_json::to_string_pretty(&conversation).unwrap()
    );

    // Deterministic attach: the standalone proposal-resource block is still
    // present, carrying the CANONICAL payload from the registry (not the
    // garbled echo).
    let standalone = messages.iter().find_map(|msg| {
        msg["contentBlocks"].as_array().and_then(|blocks| {
            blocks.iter().find(|block| {
                block["type"] == "resource"
                    && block["resource"]["mimeType"] == "application/vnd.intent.proposal+json"
                    && block["id"].is_string()
            })
        })
    });
    let standalone = standalone.unwrap_or_else(|| {
        panic!(
            "Standalone proposal resource block not attached from garbled output: {}",
            serde_json::to_string_pretty(&conversation).unwrap()
        )
    });
    assert_eq!(standalone["resource"]["name"], "Update Test Setting");
    assert_eq!(
        standalone["resource"]["uri"],
        "intent-proposal://settings-change/Update%20Test%20Setting"
    );
    let text = standalone["resource"]["text"].as_str().expect("text");
    let parsed: serde_json::Value = serde_json::from_str(text).expect("proposal text parses");
    assert_eq!(parsed["kind"], "settings-change");
    assert_eq!(parsed["payload"]["key"], "test.setting");
    assert_eq!(parsed["payload"]["value"], "new-value");

    manager.shutdown().await;
}

/// Regression e2e (monorepo#2637): the agent's JS DISCARDS the proposal
/// envelope (`await ws.app.proposal.show(...)` then returns a plain object),
/// so the tool output carries no `__mcpContentItems` at all — previously
/// nothing registered and no card rendered while the JS saw `ok: true`.
/// Drives the full mock-ACP path (`tool_call_update` → transcript writer) and
/// asserts the standalone proposal-resource block is still persisted from
/// the binding-time registration + FIFO claim.
#[intent_test_macros::daemon_test]
async fn chief_agent_ws_app_proposal_attached_when_js_discards_envelope() {
    let Some(script) = gate() else { return };

    let db_dir = common::test_tempdir("intentd-e2e-ws-app-discard-");
    let db = db_dir.path().join("intentd.db");
    let store = Store::open(&db).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let ws_root = common::hermetic_workspaces_root();
    let services = Services::new_isolated(store.clone())
        .with_workspaces_root(ws_root.path().to_path_buf())
        .with_settings_registry(common::registry_with_default_provider(ws_root.path()))
        .with_event_bus(bus.clone());

    let chief_ws = WorkspaceId(CHIEF_WORKSPACE_ID.to_string());
    let agent_val = services
        .agent_create(
            chief_ws.clone(),
            Some("Chief Discard E2E".into()),
            None,
            None,
            None,
            None,
            intent_core::AgentCreateExtra::default(),
        )
        .await
        .expect("create chief agent");
    let agent_id = AgentId::from(agent_val["agent"]["id"].as_str().unwrap());

    let script_static: &'static str = Box::leak(script.into_boxed_str());
    let base_args: &'static [&'static str] = Box::leak(vec![script_static].into_boxed_slice());
    let provider = ProviderConfig {
        command: "node",
        base_args,
        supports_authenticate: true,
        supports_mcp_config: true,
        mcp_config_flag: Some("--mcp-config"),
        ..*intent_providers::find_provider("mock").unwrap()
    };

    // Call ws.app.proposal.show via MCP but DISCARD the returned envelope —
    // the tool output is a plain `{ ok: true }` with no resource item.
    let js = r#"
        const proposal = {
            kind: "settings-change",
            payload: { key: "test.setting", value: "new-value" },
            preview: {
                title: "Update Test Setting",
                description: "Change test setting to new value"
            }
        };
        const result = await ws.app.proposal.show(proposal);
        return { ok: result.ok };
    "#;

    let behavior = json!({
        "toolCall": {
            "name": "workspace_api",
            "arguments": { "code": js, "summary": "ws.app.proposal.show discarded e2e" }
        },
        "response": "show proposal",
        "emitToolBlocks": true,
    })
    .to_string();

    let mut extra_env = BTreeMap::new();
    extra_env.insert("MOCK_AGENT_BEHAVIOR".to_string(), behavior);
    // Guarded agent cwd: context-engine children (auggie) write logs into
    // their cwd; a bare temp_dir() would leak them at the TMPDIR root.
    let cwd_dir = common::test_tempdir("itd-agent-cwd-");
    let cwd = cwd_dir.path().to_path_buf();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&cwd);
    opts.extra_env = extra_env;

    let sink: Arc<dyn EventSink> = Arc::new(BusEventSink::new(bus.clone()));
    let manager = AgentManager::new(services.clone(), sink, 8)
        .with_mcp_bridge_exe(env!("CARGO_BIN_EXE_intentd"));

    manager
        .create_agent(
            agent_id.clone(),
            chief_ws.clone(),
            "Chief Discard E2E",
            "interactive",
            cwd.clone(),
            &opts,
        )
        .await
        .expect("create_agent");
    let acp_session = manager
        .start_session(&agent_id, cwd.clone(), &provider)
        .await
        .expect("start_session");
    let block: intent_acp::session::ContentBlock =
        serde_json::from_value(json!({ "type": "text", "text": "show proposal" })).unwrap();
    let stop = manager
        .run_turn(&agent_id, &chief_ws, &acp_session, vec![block], None)
        .await
        .expect("run_turn");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    let conversation = services
        .agent_get_conversation(
            agent_id.clone(),
            None,
            Some(chief_ws.clone()),
            None,
            None,
            None,
            None,
            false,
        )
        .await
        .expect("read conversation");
    let messages = conversation["messages"].as_array().expect("messages array");

    // The tool_result carries NO resource item anywhere — the JS returned a
    // plain object, so the output is just the rendered `{ ok: true }` body.
    let tool_result_has_resource = messages.iter().any(|msg| {
        msg["contentBlocks"].as_array().is_some_and(|blocks| {
            blocks.iter().any(|block| {
                block["type"] == "tool_result"
                    && block["output"]
                        .as_array()
                        .is_some_and(|output| output.iter().any(|item| item["type"] == "resource"))
            })
        })
    });
    assert!(
        !tool_result_has_resource,
        "Discarded envelope must not surface a resource item in tool output: {}",
        serde_json::to_string_pretty(&conversation).unwrap()
    );

    // Deterministic attach (monorepo#2637): the standalone proposal-resource
    // block is still persisted, claimed from the binding-time registration.
    let standalone = messages.iter().find_map(|msg| {
        msg["contentBlocks"].as_array().and_then(|blocks| {
            blocks.iter().find(|block| {
                block["type"] == "resource"
                    && block["resource"]["mimeType"] == "application/vnd.intent.proposal+json"
                    && block["id"].is_string()
            })
        })
    });
    let standalone = standalone.unwrap_or_else(|| {
        panic!(
            "Standalone proposal resource block not attached when JS discarded the envelope: {}",
            serde_json::to_string_pretty(&conversation).unwrap()
        )
    });
    assert_eq!(standalone["resource"]["name"], "Update Test Setting");
    assert_eq!(
        standalone["resource"]["uri"],
        "intent-proposal://settings-change/Update%20Test%20Setting"
    );
    let text = standalone["resource"]["text"].as_str().expect("text");
    let parsed: serde_json::Value = serde_json::from_str(text).expect("proposal text parses");
    assert_eq!(parsed["kind"], "settings-change");
    assert_eq!(parsed["payload"]["key"], "test.setting");
    assert_eq!(parsed["payload"]["value"], "new-value");

    manager.shutdown().await;
}

/// Regression e2e (intent-hq/intent#4491): the auggie provider titles a
/// `workspace_api` call with the model-authored `summary` (prose, no
/// `workspace_api` anywhere in the name), sends no `name`, and reports
/// `kind: other` — only `rawInput` (`{ code, summary }`) identifies the tool.
/// When the agent's JS returns a non-envelope value the nonce route misses,
/// and the FIFO fallback — previously gated on the recorded tool name
/// containing `workspace_api` — never fired, so no card rendered while the
/// JS saw `ok: true`. Asserts the completed `agent:tool:call` event carries
/// `registeredAttachments` + `proposalBlockIds`, records the call as
/// `workspace_api`, and the transcript has the standalone proposal block.
#[intent_test_macros::daemon_test]
async fn chief_agent_ws_app_proposal_attached_on_auggie_shaped_tool_call() {
    let Some(script) = gate() else { return };

    let db_dir = common::test_tempdir("intentd-e2e-ws-app-auggie-");
    let db = db_dir.path().join("intentd.db");
    let store = Store::open(&db).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let ws_root = common::hermetic_workspaces_root();
    let services = Services::new_isolated(store.clone())
        .with_workspaces_root(ws_root.path().to_path_buf())
        .with_settings_registry(common::registry_with_default_provider(ws_root.path()))
        .with_event_bus(bus.clone());

    let chief_ws = WorkspaceId(CHIEF_WORKSPACE_ID.to_string());
    let agent_val = services
        .agent_create(
            chief_ws.clone(),
            Some("Chief Auggie Shape E2E".into()),
            None,
            None,
            None,
            None,
            intent_core::AgentCreateExtra::default(),
        )
        .await
        .expect("create chief agent");
    let agent_id = AgentId::from(agent_val["agent"]["id"].as_str().unwrap());

    let script_static: &'static str = Box::leak(script.into_boxed_str());
    let base_args: &'static [&'static str] = Box::leak(vec![script_static].into_boxed_slice());
    let provider = ProviderConfig {
        command: "node",
        base_args,
        supports_authenticate: true,
        supports_mcp_config: true,
        mcp_config_flag: Some("--mcp-config"),
        ..*intent_providers::find_provider("mock").unwrap()
    };

    // Non-envelope return: the output carries no nonce, so only the FIFO
    // fallback can attach the registered batch.
    let js = r#"
        const proposal = {
            kind: "settings-change",
            payload: { key: "test.setting", value: "new-value" },
            preview: {
                title: "Update Test Setting",
                description: "Change test setting to new value"
            }
        };
        const result = await ws.app.proposal.show(proposal);
        return { ok: result.ok };
    "#;

    // The summary deliberately contains neither `workspace_api` nor a
    // `<name>: ` identifier prefix — a plain prose title, as auggie sends.
    let summary = "Propose the follow-up settings change";
    let behavior = json!({
        "toolCall": {
            "name": "workspace_api",
            "arguments": { "code": js, "summary": summary }
        },
        "response": "show proposal",
        "emitToolBlocks": true,
        "auggieToolCallShape": true,
        "collapseToolOutput": true,
    })
    .to_string();

    let mut extra_env = BTreeMap::new();
    extra_env.insert("MOCK_AGENT_BEHAVIOR".to_string(), behavior);
    let cwd_dir = common::test_tempdir("itd-agent-cwd-");
    let cwd = cwd_dir.path().to_path_buf();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&cwd);
    opts.extra_env = extra_env;

    let sink: Arc<dyn EventSink> = Arc::new(BusEventSink::new(bus.clone()));
    let manager = AgentManager::new(services.clone(), sink, 8)
        .with_mcp_bridge_exe(env!("CARGO_BIN_EXE_intentd"));

    // Capture the live `agent:tool:call` events for the turn.
    let mut tool_events = bus.subscribe(SubscriptionFilter {
        event_types: vec!["agent:tool:call".to_string()],
        ..Default::default()
    });

    manager
        .create_agent(
            agent_id.clone(),
            chief_ws.clone(),
            "Chief Auggie Shape E2E",
            "interactive",
            cwd.clone(),
            &opts,
        )
        .await
        .expect("create_agent");
    let acp_session = manager
        .start_session(&agent_id, cwd.clone(), &provider)
        .await
        .expect("start_session");
    let block: intent_acp::session::ContentBlock =
        serde_json::from_value(json!({ "type": "text", "text": "show proposal" })).unwrap();
    let stop = manager
        .run_turn(&agent_id, &chief_ws, &acp_session, vec![block], None)
        .await
        .expect("run_turn");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    // The completed `agent:tool:call` event: recorded as the daemon's own
    // `workspace_api` tool (not the prose summary) and carrying the claimed
    // batch + the materialized proposal block ids.
    let deadline = tokio::time::Instant::now()
        + intentd_test_support::test_timeout(std::time::Duration::from_secs(10));
    let mut completed = None;
    while completed.is_none() {
        let batch = tokio::time::timeout_at(deadline, tool_events.recv())
            .await
            .expect("timed out waiting for the completed agent:tool:call event")
            .expect("event bus closed");
        completed = batch
            .into_iter()
            .find(|ev| ev.data["status"] == "completed" && ev.data["agentId"] == agent_id.0);
    }
    let completed = completed.unwrap();
    assert_eq!(
        completed.data["toolName"],
        "workspace_api",
        "auggie-shaped call must be recorded as workspace_api: {}",
        serde_json::to_string_pretty(&completed.data).unwrap()
    );
    assert_eq!(completed.data["title"], summary);
    // The kind derives from the recorded name, so it no longer varies with
    // whatever words the model put in the summary (a summary mentioning
    // "note" used to record as `note`); `workspace_api` is `other` on every
    // provider.
    assert_eq!(completed.data["toolKind"], "other");
    let registered = completed.data["registeredAttachments"]
        .as_array()
        .unwrap_or_else(|| {
            panic!(
                "completed agent:tool:call must carry registeredAttachments: {}",
                serde_json::to_string_pretty(&completed.data).unwrap()
            )
        });
    assert_eq!(registered.len(), 1);
    assert_eq!(
        registered[0]["resource"]["mimeType"],
        "application/vnd.intent.proposal+json"
    );
    let proposal_block_ids = completed.data["proposalBlockIds"]
        .as_array()
        .unwrap_or_else(|| {
            panic!(
                "completed agent:tool:call must carry proposalBlockIds: {}",
                serde_json::to_string_pretty(&completed.data).unwrap()
            )
        });
    assert_eq!(proposal_block_ids.len(), 1);

    let conversation = services
        .agent_get_conversation(
            agent_id.clone(),
            None,
            Some(chief_ws.clone()),
            None,
            None,
            None,
            None,
            false,
        )
        .await
        .expect("read conversation");
    let messages = conversation["messages"].as_array().expect("messages array");

    // Collapsed non-envelope output: no resource item inside the tool_result.
    let tool_result_has_resource = messages.iter().any(|msg| {
        msg["contentBlocks"].as_array().is_some_and(|blocks| {
            blocks.iter().any(|block| {
                block["type"] == "tool_result"
                    && block["output"]
                        .as_array()
                        .is_some_and(|output| output.iter().any(|item| item["type"] == "resource"))
            })
        })
    });
    assert!(
        !tool_result_has_resource,
        "Collapsed non-envelope output must not surface a resource item in tool output: {}",
        serde_json::to_string_pretty(&conversation).unwrap()
    );

    // The standalone proposal-resource block is persisted, with the id the
    // event announced.
    let standalone = messages.iter().find_map(|msg| {
        msg["contentBlocks"].as_array().and_then(|blocks| {
            blocks.iter().find(|block| {
                block["type"] == "resource"
                    && block["resource"]["mimeType"] == "application/vnd.intent.proposal+json"
                    && block["id"].is_string()
            })
        })
    });
    let standalone = standalone.unwrap_or_else(|| {
        panic!(
            "Standalone proposal resource block not attached on the auggie-shaped tool call: {}",
            serde_json::to_string_pretty(&conversation).unwrap()
        )
    });
    assert_eq!(standalone["id"], proposal_block_ids[0]);
    assert_eq!(standalone["resource"]["name"], "Update Test Setting");
    assert_eq!(
        standalone["resource"]["uri"],
        "intent-proposal://settings-change/Update%20Test%20Setting"
    );
    let text = standalone["resource"]["text"].as_str().expect("text");
    let parsed: serde_json::Value = serde_json::from_str(text).expect("proposal text parses");
    assert_eq!(parsed["kind"], "settings-change");
    assert_eq!(parsed["payload"]["key"], "test.setting");
    assert_eq!(parsed["payload"]["value"], "new-value");

    manager.shutdown().await;
}

/// Regression for opencode Code Mode `execute`: opencode routes
/// `workspace-mcp.workspace_api` through an outer `execute` tool call whose
/// `rawInput` has only `{ code }` (no `summary`), whose completed
/// `tool_call_update` places the script output text in ACP `content`, and whose
/// `rawOutput` holds only `{ metadata: { toolCalls: [...], truncated } }`.
/// Verifies both:
/// 1. Single nested call with stamped nonce in ACP `content` (nonce path).
/// 2. Two nested calls inside one `execute` with non-envelope/truncated output
///    (no nonce anywhere — `rawOutput.metadata.toolCalls` fallback preserves
///    call order).
/// In both turns, `agent:tool:call` carries `registeredAttachments` +
/// `proposalBlockIds`, the standalone resource blocks persist, and
/// `pendingProposals` is populated in session metadata.
#[intent_test_macros::daemon_test]
async fn chief_agent_ws_app_proposal_attached_on_opencode_execute_shape() {
    let Some(script) = gate() else { return };

    let db_dir = common::test_tempdir("intentd-e2e-ws-app-opencode-");
    let db = db_dir.path().join("intentd.db");
    let store = Store::open(&db).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let ws_root = common::hermetic_workspaces_root();
    let services = Services::new_isolated(store.clone())
        .with_workspaces_root(ws_root.path().to_path_buf())
        .with_settings_registry(common::registry_with_default_provider(ws_root.path()))
        .with_event_bus(bus.clone());

    let chief_ws = WorkspaceId(CHIEF_WORKSPACE_ID.to_string());
    let agent_val = services
        .agent_create(
            chief_ws.clone(),
            Some("Chief OpenCode Execute E2E".into()),
            None,
            None,
            None,
            None,
            intent_core::AgentCreateExtra::default(),
        )
        .await
        .expect("create chief agent");
    let agent_id = AgentId::from(agent_val["agent"]["id"].as_str().unwrap());

    let script_static: &'static str = Box::leak(script.into_boxed_str());
    let base_args: &'static [&'static str] = Box::leak(vec![script_static].into_boxed_slice());
    let provider = ProviderConfig {
        command: "node",
        base_args,
        supports_authenticate: true,
        supports_mcp_config: true,
        mcp_config_flag: Some("--mcp-config"),
        ..*intent_providers::find_provider("mock").unwrap()
    };

    let js_single = r#"
        return await ws.app.proposal.show({
            kind: "settings-change",
            payload: { key: "opencode.single", value: "v1" },
            preview: { title: "OpenCode Single Proposal", description: "From ACP content nonce" }
        });
    "#;
    let js_first = r#"
        const res = await ws.app.proposal.show({
            kind: "settings-change",
            payload: { key: "opencode.multi.1", value: "first" },
            preview: { title: "OpenCode Multi First", description: "First nested call" }
        });
        return { ok: res.ok };
    "#;
    let js_second = r#"
        const res = await ws.app.proposal.show({
            kind: "settings-change",
            payload: { key: "opencode.multi.2", value: "second" },
            preview: { title: "OpenCode Multi Second", description: "Second nested call" }
        });
        return { ok: res.ok };
    "#;

    let behavior = json!({
        "rules": [
            {
                "ifPromptContains": "single",
                "toolCall": {
                    "name": "workspace_api",
                    "arguments": { "code": js_single, "summary": "Show single proposal" }
                },
                "response": "single proposal shown",
                "emitToolBlocks": true,
                "opencodeExecuteShape": true
            },
            {
                "ifPromptContains": "multi",
                "toolCalls": [
                    {
                        "name": "workspace_api",
                        "arguments": { "code": js_first, "summary": "Show first proposal" }
                    },
                    {
                        "name": "workspace_api",
                        "arguments": { "code": js_second, "summary": "Show second proposal" }
                    }
                ],
                "response": "multi proposals shown",
                "emitToolBlocks": true,
                "opencodeExecuteShape": true,
                "garbleToolOutput": true
            }
        ],
        "response": "fallback"
    })
    .to_string();

    let mut extra_env = BTreeMap::new();
    extra_env.insert("MOCK_AGENT_BEHAVIOR".to_string(), behavior);
    let cwd_dir = common::test_tempdir("itd-agent-cwd-");
    let cwd = cwd_dir.path().to_path_buf();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&cwd);
    opts.extra_env = extra_env;

    let sink: Arc<dyn EventSink> = Arc::new(BusEventSink::new(bus.clone()));
    let manager = AgentManager::new(services.clone(), sink, 8)
        .with_mcp_bridge_exe(env!("CARGO_BIN_EXE_intentd"));

    let mut tool_events = bus.subscribe(SubscriptionFilter {
        event_types: vec!["agent:tool:call".to_string()],
        ..Default::default()
    });

    manager
        .create_agent(
            agent_id.clone(),
            chief_ws.clone(),
            "Chief OpenCode Execute E2E",
            "interactive",
            cwd.clone(),
            &opts,
        )
        .await
        .expect("create_agent");
    let acp_session = manager
        .start_session(&agent_id, cwd.clone(), &provider)
        .await
        .expect("start_session");

    // Turn 1: single execute with nonce in ACP content and metadata-only rawOutput.
    let single_block: intent_acp::session::ContentBlock =
        serde_json::from_value(json!({ "type": "text", "text": "single" })).unwrap();
    let stop = manager
        .run_turn(&agent_id, &chief_ws, &acp_session, vec![single_block], None)
        .await
        .expect("run_turn single");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    let deadline = tokio::time::Instant::now()
        + intentd_test_support::test_timeout(std::time::Duration::from_secs(10));
    let mut completed_single = None;
    while completed_single.is_none() {
        let batch = tokio::time::timeout_at(deadline, tool_events.recv())
            .await
            .expect("timed out waiting for single completed agent:tool:call")
            .expect("event bus closed");
        completed_single = batch
            .into_iter()
            .find(|ev| ev.data["status"] == "completed" && ev.data["agentId"] == agent_id.0);
    }
    let completed_single = completed_single.unwrap();
    assert_eq!(completed_single.data["toolName"], "execute");
    assert_eq!(
        completed_single.data["registeredAttachments"]
            .as_array()
            .map(Vec::len),
        Some(1),
        "single execute must carry 1 registeredAttachment: {}",
        serde_json::to_string_pretty(&completed_single.data).unwrap()
    );
    assert_eq!(
        completed_single.data["proposalBlockIds"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );

    // Turn 2: two nested workspace_api calls inside one execute with garbled
    // content (no nonce) -> metadata.toolCalls fallback attaches both in order.
    let multi_block: intent_acp::session::ContentBlock =
        serde_json::from_value(json!({ "type": "text", "text": "multi" })).unwrap();
    let stop = manager
        .run_turn(&agent_id, &chief_ws, &acp_session, vec![multi_block], None)
        .await
        .expect("run_turn multi");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    let deadline = tokio::time::Instant::now()
        + intentd_test_support::test_timeout(std::time::Duration::from_secs(10));
    let mut completed_multi = None;
    while completed_multi.is_none() {
        let batch = tokio::time::timeout_at(deadline, tool_events.recv())
            .await
            .expect("timed out waiting for multi completed agent:tool:call")
            .expect("event bus closed");
        completed_multi = batch
            .into_iter()
            .find(|ev| ev.data["status"] == "completed" && ev.data["agentId"] == agent_id.0);
    }
    let completed_multi = completed_multi.unwrap();
    let multi_registered = completed_multi.data["registeredAttachments"]
        .as_array()
        .expect("multi execute must carry registeredAttachments");
    assert_eq!(multi_registered.len(), 2);
    assert_eq!(
        multi_registered[0]["resource"]["name"],
        "OpenCode Multi First"
    );
    assert_eq!(
        multi_registered[1]["resource"]["name"],
        "OpenCode Multi Second"
    );

    // Verify persisted standalone proposal blocks in conversation.
    let conversation = services
        .agent_get_conversation(
            agent_id.clone(),
            None,
            Some(chief_ws.clone()),
            None,
            None,
            None,
            None,
            false,
        )
        .await
        .expect("read conversation");
    let proposal_names: Vec<&str> = conversation["messages"]
        .as_array()
        .expect("messages array")
        .iter()
        .filter_map(|msg| msg["contentBlocks"].as_array())
        .flatten()
        .filter(|b| {
            b["type"] == "resource"
                && b["resource"]["mimeType"] == "application/vnd.intent.proposal+json"
        })
        .filter_map(|b| b["resource"]["name"].as_str())
        .collect();
    assert_eq!(
        proposal_names,
        vec![
            "OpenCode Single Proposal",
            "OpenCode Multi First",
            "OpenCode Multi Second",
        ],
        "persisted standalone proposal blocks in call order: {}",
        serde_json::to_string_pretty(&conversation).unwrap()
    );

    // Verify pendingProposals metadata is populated for all three proposals.
    let agent_info = services
        .agent_get(agent_id.clone(), Some(chief_ws.clone()))
        .await
        .expect("agent_get");
    let agent_json = serde_json::to_value(&agent_info).expect("serialize agent");
    let pending_ids: Vec<&str> = agent_json["metadata"]["pendingProposals"]
        .as_array()
        .expect("pendingProposals array")
        .iter()
        .filter_map(|p| p["proposalId"].as_str())
        .collect();
    assert_eq!(
        pending_ids,
        vec![
            "OpenCode Single Proposal",
            "OpenCode Multi First",
            "OpenCode Multi Second",
        ],
        "pendingProposals metadata: {}",
        serde_json::to_string_pretty(&agent_json).unwrap()
    );

    manager.shutdown().await;
}

/// Gap 3 (P3): Non-chief workspace agent calls ws.app.* and receives the
/// gating error through the MCP tool result.
#[intent_test_macros::daemon_test]
async fn non_chief_agent_ws_app_gating_error() {
    let Some(script) = gate() else { return };

    let db_dir = common::test_tempdir("intentd-e2e-ws-app-gate-");
    let db = db_dir.path().join("intentd.db");
    let store = Store::open(&db).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let ws_root = common::hermetic_workspaces_root();
    let services = Services::new_isolated(store.clone())
        .with_workspaces_root(ws_root.path().to_path_buf())
        .with_settings_registry(common::registry_with_default_provider(ws_root.path()))
        .with_event_bus(bus.clone());
    // Pin `workspaceApi.toonOutput` off so the workspace_api tool body stays
    // plain JSON for the serde_json assertions below (TOON is on by default).
    services
        .settings_update(json!([{ "path": "workspaceApi.toonOutput", "value": false }]))
        .await
        .expect("disable toonOutput");

    // Create a regular (non-chief) workspace
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&workspace(&ws, None, "Regular Workspace"))
        .await
        .expect("insert ws");

    // Create an agent in the non-chief workspace
    let agent_val = services
        .agent_create(
            ws.clone(),
            Some("Regular Agent".into()),
            None,
            None,
            None,
            None,
            intent_core::AgentCreateExtra::default(),
        )
        .await
        .expect("create agent");
    let agent_id = AgentId::from(agent_val["agent"]["id"].as_str().unwrap());

    let script_static: &'static str = Box::leak(script.into_boxed_str());
    let base_args: &'static [&'static str] = Box::leak(vec![script_static].into_boxed_slice());
    let provider = ProviderConfig {
        command: "node",
        base_args,
        supports_authenticate: true,
        supports_mcp_config: true,
        mcp_config_flag: Some("--mcp-config"),
        ..*intent_providers::find_provider("mock").unwrap()
    };

    // Try to call ws.app.workspaces.list from non-chief workspace
    let js = r"
        try {
            const result = await ws.app.workspaces.list({});
            return { success: true, result };
        } catch (error) {
            return { success: false, error: error.message };
        }
    ";

    let behavior = json!({
        "toolCall": {
            "name": "workspace_api",
            "arguments": { "code": js, "summary": "ws.app gating e2e" }
        },
        "response": "gating check",
        "emitToolBlocks": true,
    })
    .to_string();

    let mut extra_env = BTreeMap::new();
    extra_env.insert("MOCK_AGENT_BEHAVIOR".to_string(), behavior);
    // Guarded agent cwd: context-engine children (auggie) write logs into
    // their cwd; a bare temp_dir() would leak them at the TMPDIR root.
    let cwd_dir = common::test_tempdir("itd-agent-cwd-");
    let cwd = cwd_dir.path().to_path_buf();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&cwd);
    opts.extra_env = extra_env;

    let sink: Arc<dyn EventSink> = Arc::new(BusEventSink::new(bus.clone()));
    let manager = AgentManager::new(services.clone(), sink, 8)
        .with_mcp_bridge_exe(env!("CARGO_BIN_EXE_intentd"));

    manager
        .create_agent(
            agent_id.clone(),
            ws.clone(),
            "Regular Agent",
            "interactive",
            cwd.clone(),
            &opts,
        )
        .await
        .expect("create_agent");
    let acp_session = manager
        .start_session(&agent_id, cwd.clone(), &provider)
        .await
        .expect("start_session");
    let block: intent_acp::session::ContentBlock =
        serde_json::from_value(json!({ "type": "text", "text": "test gating" })).unwrap();
    let stop = manager
        .run_turn(&agent_id, &ws, &acp_session, vec![block], None)
        .await
        .expect("run_turn");
    assert_eq!(serde_json::to_value(stop).unwrap(), json!("end_turn"));

    // Assert the persisted tool output contains success: false and the gating error string
    let transcript = services
        .agent_get_conversation(
            agent_id.clone(),
            None,
            Some(ws.clone()),
            None,
            None,
            None,
            None,
            false,
        )
        .await
        .expect("get conversation");
    let messages = transcript["messages"].as_array().expect("messages array");
    let tool_outputs: Vec<_> = messages
        .iter()
        .filter_map(|m| m["contentBlocks"].as_array())
        .flatten()
        .filter_map(|b| {
            if b["type"] == "tool_result" {
                // output is an array of MCP content blocks; extract the first text block
                b["output"]
                    .as_array()
                    .and_then(|arr| arr.first())
                    .and_then(|item| item["text"].as_str())
            } else {
                None
            }
        })
        .collect();
    assert!(
        !tool_outputs.is_empty(),
        "Expected tool result blocks in transcript"
    );
    let last_output = tool_outputs.last().expect("tool outputs");
    let output_json: serde_json::Value =
        serde_json::from_str(last_output).expect("tool output should be JSON");
    assert_eq!(
        output_json["success"],
        json!(false),
        "Expected success: false in gating error"
    );
    let error_msg = output_json["error"]
        .as_str()
        .expect("error should be a string");
    assert!(
        error_msg.contains("ws.app.* is only available in the Assistant workspace"),
        "Expected gating error message in tool output, got: {error_msg}"
    );

    manager.shutdown().await;
}
