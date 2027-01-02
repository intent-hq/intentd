//! `ws.browser.*` bindings (WSAPI-6).
//!
//! `browser.exec` also carries native navigation on capable iOS clients.
//! Native tabs are marked `navigationOnly`; automation never moves them to desktop.
//! `browser.exec` is a **client-callable trigger** — the actual CDP work happens
//! on the connected frontend. The binding validates the actions envelope,
//! forwards it via the [`WorkspaceApi::browser_exec`] seam (the concrete impl
//! wraps a per-connection reverse channel — see `intent-transport::browser`),
//! and echoes the FE's reshaped result. `browser.listTabs` is the registry
//! read (REV-2 Model 5): a one-action `listTabs` batch through the same seam,
//! which the daemon answers from its tab registry — every host of the
//! workspace aggregated — unwrapped to the bare tab array. `browser.clients`
//! is a read-only view of the connected clients, their live connections and
//! where a browser request would go ([`WorkspaceApi::browser_clients`]); a
//! timed-out `browser.exec` points to it. `browser.docs` is
//! offline: it returns the ported `BROWSER_DOCS` topic text verbatim,
//! matching the reference `BrowserDocsTool` in `browser-tools.ts`.

use std::sync::Arc;

use intent_core::{AgentId, WorkspaceApi, WorkspaceId};
use serde_json::{json, Value};

use super::{map_err, req_str};

/// The three topics `ws.browser.docs` accepts, ported verbatim from
/// `browser-tools.ts` `BROWSER_DOCS`. Kept as an `include_str!` triple so the
/// reference markdown stays byte-for-byte reviewable.
const OVERVIEW_DOC: &str = include_str!("browser_docs/overview.md");
const CAPTURE_DOC: &str = include_str!("browser_docs/capture.md");
const EXAMPLES_DOC: &str = include_str!("browser_docs/examples.md");

pub(crate) const PRELUDE: &str = r"
    globalThis.ws = globalThis.ws || {};
    ws.browser = {
        exec: (actions, tabId) => host({ method: 'browser.exec', args: { actions, tabId } }),
        listTabs: (scope) => host({ method: 'browser.listTabs', args: { scope } }),
        clients: () => host({ method: 'browser.clients', args: {} }),
        docs: (topic) => host({ method: 'browser.docs', args: { topic } }),
    };
";

pub(crate) async fn dispatch(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
    method: &str,
    args: &Value,
) -> Result<Value, String> {
    match method {
        "exec" => exec(api, ws, caller_agent_id, args).await,
        "listTabs" => list_tabs(api, ws, caller_agent_id, args).await,
        "clients" => api
            .browser_clients(ws.clone(), caller_agent_id.cloned())
            .await
            .map_err(map_err),
        "docs" => docs(args),
        other => Err(format!("host: unknown method `browser.{other}`")),
    }
}

async fn exec(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    // Reference parity (`buildBrowserApi.exec`): `actions` must be present and
    // a non-empty array; the FE surfaces a friendlier error than the daemon's
    // envelope check would, so we mirror those messages here.
    let actions = match args.get("actions") {
        Some(Value::Array(a)) => a.clone(),
        _ => return Err("actions parameter is required and must be an array".to_string()),
    };
    if actions.is_empty() {
        return Err("actions array cannot be empty".to_string());
    }
    let tab_id = args
        .get("tabId")
        .and_then(Value::as_str)
        .map(str::to_string);
    let mut envelope = api
        .browser_exec(ws.clone(), actions, tab_id, caller_agent_id.cloned())
        .await
        .map_err(|e| with_timeout_hint(map_err(e)))?;
    store_inline_screenshots(api, ws, &mut envelope).await;
    Ok(envelope)
}

/// Move screenshot bytes a client left inline into workspace assets, as the
/// client itself normally does: the result then names `assetUrl`, and
/// `ws.note.readAsset` shows a reduced copy. A failed save keeps the bytes.
async fn store_inline_screenshots(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    envelope: &mut Value,
) {
    let mut payloads: Vec<&mut Value> = Vec::new();
    if let Some(object) = envelope.as_object_mut() {
        for (key, value) in object.iter_mut() {
            match (key.as_str(), value) {
                ("result", value) => payloads.push(value),
                ("results", Value::Array(results)) => {
                    payloads.extend(results.iter_mut().filter_map(|r| r.get_mut("result")));
                }
                _ => {}
            }
        }
    }
    for payload in payloads {
        let Some(data) = payload.get("base64").and_then(Value::as_str) else {
            continue;
        };
        let mime_type = payload
            .get("mimeType")
            .and_then(Value::as_str)
            .unwrap_or("image/png");
        let saved = api
            .save_asset(ws.clone(), data.to_string(), mime_type.to_string(), None)
            .await;
        match (saved, payload.as_object_mut()) {
            (Ok(saved), Some(object)) => {
                object.remove("base64");
                object.insert("assetUrl".to_string(), Value::String(saved.url));
            }
            (Err(error), _) => {
                tracing::warn!(%error, "browser screenshot kept inline: saving it as an asset failed");
            }
            (Ok(_), None) => {}
        }
    }
}

/// The suffix only a daemon-side deadline adds to a `browser.exec` failure
/// (`… on connection <n> over <transport>, connected <ts> did not accept or
/// answer the request within <s>s`, intent-transport `reverse::primary`). An
/// error the client itself returns never carries it, even when its text
/// says "timed out".
const DAEMON_TIMEOUT_MARKER: &str = " did not accept or answer the request within ";

/// Point a `browser.exec` the daemon gave up waiting on at the read that
/// shows which connection received it; other errors pass through unchanged.
fn with_timeout_hint(message: String) -> String {
    if message.contains(DAEMON_TIMEOUT_MARKER) {
        format!(
            "{message}. Call ws.browser.clients() to see this client's live connections and \
             which one received the request."
        )
    } else {
        message
    }
}

async fn list_tabs(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let mut action = json!({ "action": "listTabs" });
    match args.get("scope") {
        None | Some(Value::Null) => {}
        Some(Value::String(scope)) => {
            action["scope"] = Value::String(scope.clone());
        }
        Some(_) => return Err("scope must be \"mine\", \"unclaimed\" or \"all\"".to_string()),
    }
    let envelope = api
        .browser_exec(ws.clone(), vec![action], None, caller_agent_id.cloned())
        .await
        .map_err(map_err)?;
    if envelope["success"] == true {
        Ok(envelope["result"].clone())
    } else {
        Err(envelope["error"]
            .as_str()
            .unwrap_or("browser.listTabs failed")
            .to_string())
    }
}

fn docs(args: &Value) -> Result<Value, String> {
    // Reference parity (`BrowserDocsTool.execute`): the tool exposes the topic
    // list on the schema; if a caller supplies an unknown topic, echo the
    // available topic list back so they can retry without a round-trip.
    let topic = req_str(args, "topic").map_err(|_| topic_error(""))?;
    match topic.as_str() {
        "overview" => Ok(Value::String(OVERVIEW_DOC.to_string())),
        "capture" => Ok(Value::String(CAPTURE_DOC.to_string())),
        "examples" => Ok(Value::String(EXAMPLES_DOC.to_string())),
        other => Err(topic_error(other)),
    }
}

fn topic_error(topic: &str) -> String {
    format!("Unknown topic: {topic}. Available topics: overview, capture, examples")
}
