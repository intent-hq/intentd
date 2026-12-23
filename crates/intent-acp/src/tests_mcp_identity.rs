//! Structured MCP identity (`MappedToolCall::mcp`, PROTOCOL §7.1).
//!
//! Each frame mirrors what the named adapter sends. The identity must come from
//! adapter metadata, never from the display title, so a title format change
//! cannot break it.

#![cfg(test)]

use crate::session::SessionUpdate;
use serde_json::{json, Value};

use crate::session::{self, MappedToolCall, MappedUpdate, McpIdentity};

fn map(frame: Value) -> MappedToolCall {
    let update: SessionUpdate = serde_json::from_value(frame).expect("valid ACP frame");
    match session::map_session_update(&update) {
        Some(MappedUpdate::ToolCall(call)) => *call,
        _ => panic!("tool call expected"),
    }
}

fn identity(server: &str, tool: &str) -> McpIdentity {
    McpIdentity {
        server: server.to_string(),
        tool: tool.to_string(),
    }
}

/// claude-agent-acp 0.118.1 (`renderer.toolCall`, `GenericReporter`): title
/// `<server>: <tool>`, real SDK name in `_meta.claudeCode.toolName`.
fn claude_frame(update: &str, title: &str, tool_name: &str, raw_input: &Value) -> Value {
    json!({
        "sessionUpdate": update,
        "toolCallId": "toolu_01",
        "title": title,
        "kind": "other",
        "status": "pending",
        "rawInput": raw_input,
        "_meta": { "claudeCode": { "toolName": tool_name } }
    })
}

#[test]
fn claude_code_workspace_api_identity_comes_from_meta() {
    let call = map(claude_frame(
        "tool_call",
        "workspace-mcp: workspace_api",
        "mcp__workspace-mcp__workspace_api",
        &json!({ "code": "return 1", "summary": "Read details" }),
    ));
    assert_eq!(call.mcp, Some(identity("workspace-mcp", "workspace_api")));
    assert_eq!(call.tool_name, "workspace_api");
    assert!(call.name_authoritative);
    assert_eq!(call.input["summary"], "Read details");
}

#[test]
fn claude_code_foreign_mcp_tool_keeps_its_real_name() {
    // The `<name>: <description>` title split read this title as `github`.
    let call = map(claude_frame(
        "tool_call",
        "github: list_issues",
        "mcp__github__list_issues",
        &json!({ "repo": "intent-hq/intent" }),
    ));
    assert_eq!(call.mcp, Some(identity("github", "list_issues")));
    assert_eq!(call.tool_name, "github_list_issues");
    assert!(call.name_authoritative);
}

#[test]
fn claude_code_identity_survives_any_title_format() {
    for title in [
        "workspace-mcp: workspace_api",
        "mcp__workspace-mcp__workspace_api",
        "Workspace API (workspace-mcp)",
        "",
    ] {
        let call = map(claude_frame(
            "tool_call",
            title,
            "mcp__workspace-mcp__workspace_api",
            &json!({ "code": "return 1", "summary": "S" }),
        ));
        assert_eq!(
            call.mcp,
            Some(identity("workspace-mcp", "workspace_api")),
            "{title}"
        );
        assert_eq!(call.tool_name, "workspace_api", "{title}");
    }
}

#[test]
fn claude_code_update_carries_identity() {
    let mut frame = claude_frame(
        "tool_call_update",
        "github: list_issues",
        "mcp__github__list_issues",
        &json!({ "repo": "x" }),
    );
    frame.as_object_mut().unwrap().remove("status");
    let call = map(frame);
    assert_eq!(call.mcp, Some(identity("github", "list_issues")));
    assert_eq!(call.tool_name, "github_list_issues");
}

#[test]
fn claude_code_builtin_tool_has_no_mcp_identity() {
    let call = map(claude_frame(
        "tool_call",
        "`ls -la`",
        "Bash",
        &json!({ "command": "ls -la" }),
    ));
    assert_eq!(call.mcp, None);
    assert_eq!(call.tool_name, "`ls -la`");
}

#[test]
fn malformed_claude_code_mcp_names_have_no_identity() {
    for name in ["mcp__", "mcp____tool", "mcp__server__", "mcp__server"] {
        let call = map(claude_frame("tool_call", "Tool", name, &json!({})));
        assert_eq!(call.mcp, None, "{name}");
    }
}

#[test]
fn codex_identity_comes_from_raw_input() {
    let call = map(json!({
        "sessionUpdate": "tool_call",
        "toolCallId": "call_1",
        "title": "Tool: workspace-mcp/workspace_api",
        "kind": "other",
        "status": "pending",
        "rawInput": {
            "server": "workspace-mcp",
            "tool": "workspace_api",
            "arguments": { "code": "return 1", "summary": "S" }
        }
    }));
    assert_eq!(call.mcp, Some(identity("workspace-mcp", "workspace_api")));
    assert_eq!(call.tool_name, "workspace_api");
    assert_eq!(call.input["summary"], "S");
}

#[test]
fn antigravity_identity_comes_from_meta() {
    for title in [
        "workspace-mcp_workspace_api",
        "Run mcp_workspace-mcp_workspace_api",
        "Some future title",
    ] {
        let call = map(json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "mcp-1",
            "title": title,
            "kind": "other",
            "status": "pending",
            "rawInput": { "code": "return 1", "summary": "S" },
            "_meta": {
                "is_mcp_tool_call": true,
                "mcp": { "tool": "workspace_api", "server": "workspace-mcp" }
            }
        }));
        assert_eq!(
            call.mcp,
            Some(identity("workspace-mcp", "workspace_api")),
            "{title}"
        );
        assert_eq!(call.tool_name, "workspace_api", "{title}");
        assert!(call.name_authoritative, "{title}");
    }
}

#[test]
fn cursor_identity_comes_from_raw_input() {
    let mut call = map(json!({
        "sessionUpdate": "tool_call",
        "toolCallId": "c1",
        "title": "workspace-mcp: workspace_api",
        "kind": "other",
        "status": "pending",
        "rawInput": {
            "providerIdentifier": "workspace-mcp",
            "toolName": "workspace_api",
            "args": { "code": "return 1", "summary": "S" }
        }
    }));
    session::apply_cursor_tool_names(&mut call);
    assert_eq!(call.mcp, Some(identity("workspace-mcp", "workspace_api")));
    assert_eq!(call.tool_name, "workspace_api");
}

#[test]
fn title_alone_never_yields_an_identity() {
    for title in [
        "mcp__workspace-mcp__workspace_api",
        "mcp.workspace-mcp.workspace_api",
        "Run mcp_workspace-mcp_workspace_api",
        "workspace-mcp: workspace_api",
    ] {
        let call = map(json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "t1",
            "title": title,
            "kind": "other",
            "status": "pending",
            "rawInput": { "code": "return 1", "summary": "S" }
        }));
        assert_eq!(call.mcp, None, "{title}");
    }
}
