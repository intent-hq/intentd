//! Every `ws.<namespace>.<method>` the help text names must exist on the
//! live `ws` object agents call. The help is prose assembled across crates
//! (static docs, harness versions, live remote-placement text), so only a
//! render-and-scan check catches a name the runtime does not have
//! (`ws.agent.setModel` was one: agents that followed it got
//! "ws.agent has no method setModel").

use std::collections::BTreeSet;
use std::sync::Arc;

use intent_core::ids::ExecutorCredentialId;
use intent_core::machine_selection::{
    exposed_machines_help, load_aware_machines_help, load_aware_machines_reference,
    stable_machines_help, stable_machines_reference, PlacementHelpInputs,
};
use intent_core::machines::{ExposedMachine, RemoteMachineState};
use intent_core::settings_file::AgentFeaturesSettings;
use intent_core::{AgentId, BoxFuture, Result, WorkspaceApi, WorkspaceId};
use serde_json::{json, Value};

use crate::mcp_server::workspace_api_docs::{
    WorkspaceApiDocs, WORKSPACE_API_DOCS_V1, WORKSPACE_API_DOCS_V3_10, WORKSPACE_API_DOCS_V3_21,
};
use crate::WorkspaceMcpServer;

/// Every renderer's remote-placement text for one exposed machine.
fn placement_help() -> String {
    let machines = [ExposedMachine {
        id: "d-mac".into(),
        name: "Mac mini".into(),
        hosts: vec!["10.0.0.1".into()],
        port: 7443,
        tc_address: None,
        fingerprint: "ab".repeat(32),
        credential_id: ExecutorCredentialId::new(),
        platform: None,
        capabilities: None,
        observed_at: None,
        state: RemoteMachineState::Standby,
        added_at: "2026-10-01T00:00:00Z".into(),
        last_connected_at: None,
        node_protocol: None,
        cloud: None,
    }];
    let inputs = PlacementHelpInputs::new(&machines, &|_| true);
    [
        exposed_machines_help,
        stable_machines_help,
        stable_machines_reference,
        load_aware_machines_help,
        load_aware_machines_reference,
    ]
    .iter()
    .map(|render| render(&inputs).expect("one machine renders placement help"))
    .collect::<Vec<_>>()
    .join("\n")
}

struct FakeApi {
    placement_help: String,
}

impl WorkspaceApi for FakeApi {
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

    fn agent_placement_help(&self, _ws: WorkspaceId) -> BoxFuture<'_, Option<String>> {
        Box::pin(async move { Some(self.placement_help.clone()) })
    }

    fn offers_setup_retry(&self) -> bool {
        true
    }
}

fn all_features() -> AgentFeaturesSettings {
    AgentFeaturesSettings {
        background_hooks: true,
        host_exec: true,
        scripts: true,
        terminal_access: true,
        browser_automation: true,
        desktop_control: true,
        rich_chat_blocks: true,
        structured_questions: true,
        secret_requests: true,
        attention_requests: true,
        state_snapshot: true,
        pr_monitor: true,
        task_graph: true,
        peer_agents: true,
        mcp_tools: true,
    }
}

/// One `ws.*` reference in help text, without the `ws.` prefix.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Reference {
    /// `ws.a.b(...)` or one member of `ws.a.{b, c}`: a function.
    Method(String),
    /// `ws.a.b` not called: a function or a namespace.
    Path(String),
    /// `ws.a.*` or `ws.a.b.*`: the namespace must exist.
    Namespace(String),
}

/// Every `ws.a.b(.c…)` path, `ws.a.{b, c}` member and `ws.a.*` namespace the
/// text names. A lone `ws.help` or `ws.search` is a top-level function the
/// probe checks by its own help call.
fn references(text: &str) -> BTreeSet<Reference> {
    let bytes = text.as_bytes();
    let ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut out = BTreeSet::new();
    let mut from = 0;
    while let Some(at) = text[from..].find("ws.") {
        let start = from + at;
        from = start + 3;
        if start > 0 && (ident(bytes[start - 1]) || bytes[start - 1] == b'.') {
            continue;
        }
        let mut segments = Vec::new();
        let mut pos = from;
        loop {
            let end = bytes[pos..]
                .iter()
                .position(|b| !ident(*b))
                .map_or(bytes.len(), |n| pos + n);
            if end == pos {
                break;
            }
            segments.push(&text[pos..end]);
            pos = end;
            if pos + 1 < bytes.len() && bytes[pos] == b'.' && ident(bytes[pos + 1]) {
                pos += 1;
            } else {
                break;
            }
        }
        if segments.is_empty() {
            continue;
        }
        let path = segments.join(".");
        let rest = &text[pos..];
        if rest.starts_with(".*") {
            out.insert(Reference::Namespace(path));
        } else if let Some(list) = rest.strip_prefix(".{") {
            let Some(close) = list.find('}') else {
                continue;
            };
            for member in list[..close].split(',').map(str::trim) {
                if !member.is_empty() && member.bytes().all(ident) {
                    out.insert(Reference::Method(format!("{path}.{member}")));
                }
            }
        } else if rest.starts_with('(') {
            if segments.len() >= 2 {
                out.insert(Reference::Method(path));
            }
        } else if segments.len() >= 2 {
            out.insert(Reference::Path(path));
        }
    }
    out
}

/// Bindings the prelude installs that refuse every call, so help must not
/// name them: the "not yet available" stubs, `ws.app.*` management outside
/// the Assistant workspace (`ws.app.question` aside), and on the top-level
/// Assistant the bindings `ws.rpc` replaced.
fn callable(path: &str, is_chief: bool, is_sub_agent: bool) -> bool {
    const UNAVAILABLE_STUBS: &[&str] = &[
        "workspace.context",
        "workspace.timeline",
        "workspace.referenceDocs",
        "workspace.emitNotification",
    ];
    !UNAVAILABLE_STUBS.contains(&path)
        && (is_chief || !path.starts_with("app.") || path.starts_with("app.question."))
        && !(is_chief
            && !is_sub_agent
            && super::rpc::documents_replaced_binding(&format!("ws.{path}(")))
}

/// Known gaps, left for a follow-up: the `ws.help()` index and the compact
/// harness 1.0-3.9 tool description are still cut from the unfiltered
/// description, so they list `ws.rpc.*` to Assistant sub-agents and
/// `ws.crossWorkspace.*` to the top-level Assistant. Remove a row once its
/// surface uses `workspace_api_description_for_bridge`.
fn known_gap(surface: &str, reference: &Reference) -> bool {
    let Reference::Namespace(ns) = reference else {
        return false;
    };
    matches!(surface, "ws.help(\"\")" | "tool description")
        && matches!(ns.as_str(), "rpc" | "crossWorkspace")
}

/// Lists every function on the live `ws` and reads `ws.help()` plus
/// `ws.help(name)` for each top-level name.
const PROBE: &str = r"
const paths = [];
const walk = (obj, path, depth) => {
    for (const key of Object.keys(obj)) {
        const value = obj[key];
        const full = path ? path + '.' + key : key;
        if (typeof value === 'function') paths.push(full);
        else if (value && typeof value === 'object' && depth < 4) walk(value, full, depth + 1);
    }
};
walk(ws, '', 0);
const help = { '': await ws.help() };
for (const name of Object.keys(ws)) {
    try { help[name] = await ws.help(name); } catch (e) { help[name] = null; }
}
return { paths, help };
";

async fn probe(
    server: &WorkspaceMcpServer,
    is_chief: bool,
    is_sub_agent: bool,
) -> (BTreeSet<String>, Vec<(String, String)>) {
    let response = server
        .handle_message(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": "workspace_api", "arguments": {
                "code": PROBE, "summary": "help method probe",
            } },
        }))
        .await
        .unwrap();
    let result = &response["result"];
    assert_eq!(result["isError"], false, "{result}");
    let body: Value = serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
    let paths = body["paths"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p.as_str().unwrap().to_string())
        .filter(|p| callable(p, is_chief, is_sub_agent))
        .collect();
    let help = body["help"]
        .as_object()
        .unwrap()
        .iter()
        .filter_map(|(ns, text)| Some((format!("ws.help({ns:?})"), text.as_str()?.to_string())))
        .collect();
    (paths, help)
}

#[test]
fn the_scanner_finds_methods_lists_and_namespaces() {
    let found = references(
        "Call `ws.agent.setModel(x)`, ws.app.question.ask({…}); then ws.help(\"agent\"), \
         `ws.rpc.*`, news.ws.fake.thing, ws.note.{read, create}, `ws.app.question` and \
         ws.workspace.details().setupStatus.",
    );
    let method = |p: &str| Reference::Method(p.into());
    assert_eq!(
        found.into_iter().collect::<Vec<_>>(),
        [
            method("agent.setModel"),
            method("app.question.ask"),
            method("note.create"),
            method("note.read"),
            method("workspace.details"),
            Reference::Path("app.question".into()),
            Reference::Namespace("rpc".into()),
        ]
    );
}

#[tokio::test]
async fn every_ws_method_named_in_help_exists_at_runtime() {
    let placement = placement_help();
    let docs: [(&str, &'static dyn WorkspaceApiDocs); 3] = [
        ("1.0", &WORKSPACE_API_DOCS_V1),
        ("3.10", &WORKSPACE_API_DOCS_V3_10),
        ("3.21", &WORKSPACE_API_DOCS_V3_21),
    ];
    let mut missing = BTreeSet::new();
    for (version, docs) in docs {
        for chief in [false, true] {
            for sub_agent in [false, true] {
                for truncating in [false, true] {
                    let workspace = if chief {
                        WorkspaceId::chief()
                    } else {
                        WorkspaceId::from_string("ws-help-methods")
                    };
                    let server = WorkspaceMcpServer::new(
                        Arc::new(FakeApi {
                            placement_help: placement.clone(),
                        }),
                        workspace,
                    )
                    .with_caller_agent_id(Some(AgentId::from("agent-1")))
                    .with_agent_features(all_features())
                    .with_sub_agent(sub_agent)
                    .with_machine_models(true)
                    .with_remote_placement_help(Some(placement.clone()))
                    .with_compact_tool_descriptions(truncating)
                    .with_workspace_api_docs(docs);
                    let (live, mut texts) = probe(&server, chief, sub_agent).await;
                    assert!(live.contains("agent.create"), "{live:?}");
                    texts.push((
                        "tool description".into(),
                        server.workspace_api_tool_description(),
                    ));
                    if let Some(reference) = server.workspace_api_prompt_reference() {
                        texts.push(("prompt reference".into(), reference));
                    }
                    for (surface, text) in texts {
                        for reference in references(&text) {
                            let (shown, ok) = match &reference {
                                Reference::Method(path) => (path.clone(), live.contains(path)),
                                Reference::Path(path) => (
                                    path.clone(),
                                    live.contains(path)
                                        || live.iter().any(|p| p.starts_with(&format!("{path}."))),
                                ),
                                Reference::Namespace(ns) => (
                                    format!("{ns}.*"),
                                    live.iter().any(|p| p.starts_with(&format!("{ns}."))),
                                ),
                            };
                            if !ok && !known_gap(&surface, &reference) {
                                missing.insert(format!(
                                    "ws.{shown} in {surface} (harness {version}, chief={chief}, \
                                     subAgent={sub_agent}, truncating={truncating})"
                                ));
                            }
                        }
                    }
                }
            }
        }
    }
    assert!(
        missing.is_empty(),
        "help text names ws methods agents cannot call:\n{}",
        missing.into_iter().collect::<Vec<_>>().join("\n")
    );
}
