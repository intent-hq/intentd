//! Authenticated-agent-only desktop bindings; no generic client/RPC passthrough.
use intent_core::{WorkspaceApi, WorkspaceId};
use serde_json::{json, Value};
use std::sync::Arc;
pub(crate) const PRELUDE: &str = r"
    globalThis.ws = globalThis.ws || {};
    ws.desktop = Object.fromEntries(['startControl','endControl','listDisplay','screenshot','move','click','type','keypress','scroll','drag','focusWindow','batch','uiTree','clickElement','setValue','pressMenu'].map(method => [method, (...args) => {
        if (args.length > 1) throw new Error('Desktop methods accept at most one argument');
        return host({method: 'desktop.' + method, args: args.length ? args[0] : {}});
    }]));
";

pub(crate) async fn dispatch(
    api: &Arc<dyn WorkspaceApi>,
    workspace: &WorkspaceId,
    method: &str,
    args: &Value,
) -> Result<Value, String> {
    let method = match method {
        "startControl" => "startControl",
        "endControl" => "endControl",
        "listDisplay" => "listDisplay",
        "screenshot" => "screenshot",
        "move" => "move",
        "click" => "click",
        "type" => "type",
        "keypress" => "keypress",
        "scroll" => "scroll",
        "drag" => "drag",
        "focusWindow" => "focusWindow",
        "batch" => "batch",
        "uiTree" => "uiTree",
        "clickElement" => "clickElement",
        "setValue" => "setValue",
        "pressMenu" => "pressMenu",
        other => return Err(format!("Unknown desktop method: {other}")),
    };
    intent_core::desktop::validate_action(method, args).map_err(|e| e.to_string())?;
    let mut result = api
        .desktop_agent_call(workspace.clone(), method.to_string(), args.clone())
        .await
        .map_err(|e| e.to_string())?;
    shrink_inline_image(api, method, args, &mut result).await;
    Ok(attach_inline_mcp_image(method, result))
}

/// The display entry that carries a capture's inline image.
fn captured_display<'a>(method: &str, result: &'a mut Value) -> Option<&'a mut Value> {
    let shot = match method {
        "screenshot" => result,
        "batch" => result.get_mut("screenshot")?,
        _ => return None,
    };
    shot.get_mut("displays")?.get_mut(0)
}

/// Reduce an inline capture that is larger than the call asked for (a client
/// that ignores `maxEdge`, or a full-resolution PNG taken for its asset).
/// `imageWidth` / `imageHeight` follow, so the model still maps the pixels it
/// sees onto the display's coordinates.
async fn shrink_inline_image(
    api: &Arc<dyn WorkspaceApi>,
    method: &str,
    args: &Value,
    result: &mut Value,
) {
    let options = match method {
        "batch" => args.get("captureOptions").unwrap_or(&Value::Null),
        _ => args,
    };
    let max_edge = options
        .get("maxEdge")
        .and_then(Value::as_u64)
        .filter(|edge| *edge > 0)
        .map_or(intent_core::MODEL_IMAGE_MAX_EDGE, |edge| {
            u32::try_from(edge)
                .unwrap_or(u32::MAX)
                .min(intent_core::MODEL_IMAGE_MAX_EDGE_LIMIT)
        });
    let Some(display) = captured_display(method, result) else {
        return;
    };
    let (Some(data), Some(mime_type)) = (display["data"].as_str(), display["mimeType"].as_str())
    else {
        return;
    };
    let shown = api
        .shrink_model_image(data.to_string(), mime_type.to_string(), max_edge)
        .await;
    if let Some(shown) = shown {
        display["data"] = Value::String(shown.data);
        display["mimeType"] = Value::String(shown.mime_type);
        display["imageWidth"] = json!(shown.width);
        display["imageHeight"] = json!(shown.height);
    }
}

/// Extract inline base64 image bytes from a `screenshot` (or `batch` with trailing
/// `screenshot`) into native MCP image content items so the model receives both
/// compact metadata and pixels in a single tool turn without base64 bloat in text.
fn attach_inline_mcp_image(method: &str, mut value: Value) -> Value {
    let image = match method {
        "screenshot" => extract_display_image(&mut value),
        "batch" => value.get_mut("screenshot").and_then(extract_display_image),
        _ => None,
    };
    if let Some((mime_type, data)) = image {
        let meta_text = value.to_string();
        if let Some(obj) = value.as_object_mut() {
            obj.insert(
                "__mcpContentItems".to_string(),
                json!([
                    { "type": "text", "text": meta_text },
                    { "type": "image", "mimeType": mime_type, "data": data },
                ]),
            );
        }
    }
    value
}

fn extract_display_image(shot: &mut Value) -> Option<(String, String)> {
    let display = shot
        .get_mut("displays")
        .and_then(Value::as_array_mut)?
        .first_mut()?
        .as_object_mut()?;
    if display.get("unchanged").and_then(Value::as_bool) == Some(true) {
        return None;
    }
    let mime = match display.get("mimeType").and_then(Value::as_str)? {
        "image/jpeg" => "image/jpeg",
        "image/png" => "image/png",
        _ => return None,
    };
    let data = display.remove("data")?.as_str()?.to_string();
    if data.is_empty() {
        return None;
    }
    Some((mime.to_string(), data))
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_core::settings_file::AgentFeaturesSettings;
    #[test]
    fn desktop_feature_gates_acquisition_but_never_cleanup_or_delegation() {
        let features = AgentFeaturesSettings::default();
        for delegated in [false, true] {
            let enabled = super::super::prelude_for_bridge(&features, delegated);
            for method in [
                "'startControl'",
                "'listDisplay'",
                "'move'",
                "'focusWindow'",
                "'batch'",
                "'uiTree'",
                "'clickElement'",
                "'setValue'",
                "'pressMenu'",
            ] {
                assert!(enabled.contains(method), "{method}");
            }
            let disabled = super::super::prelude_for_bridge(
                &AgentFeaturesSettings {
                    desktop_control: false,
                    ..features.clone()
                },
                delegated,
            );
            assert!(!disabled.contains("'startControl'"));
            assert!(!disabled.contains("'batch'"));
            assert!(!disabled.contains("'uiTree'"));
            assert!(!disabled.contains("ws.desktop ="));
        }
    }

    #[test]
    fn inline_screenshot_and_batch_attach_mcp_image_items_and_strip_text_base64() {
        let shot = json!({
            "capturedAt": "2026-12-16T00:00:00Z",
            "layoutId": "l1",
            "displays": [{
                "displayId": "d1",
                "width": 2560,
                "height": 1600,
                "originX": 0,
                "originY": 0,
                "scaleFactor": 2.0,
                "imageWidth": 1280,
                "imageHeight": 800,
                "mimeType": "image/jpeg",
                "data": "ZmFrZWpwZWc="
            }],
            "windows": []
        });
        let attached = attach_inline_mcp_image("screenshot", shot.clone());
        assert!(attached["displays"][0].get("data").is_none());
        let items = attached["__mcpContentItems"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["type"], "text");
        assert!(!items[0]["text"].as_str().unwrap().contains("ZmFrZWpwZWc="));
        assert!(items[0]["text"].as_str().unwrap().contains("l1"));
        assert_eq!(items[1]["type"], "image");
        assert_eq!(items[1]["mimeType"], "image/jpeg");
        assert_eq!(items[1]["data"], "ZmFrZWpwZWc=");

        let batch = json!({ "ok": true, "completedSteps": 3, "screenshot": shot });
        let batch_attached = attach_inline_mcp_image("batch", batch);
        assert!(batch_attached["screenshot"]["displays"][0]
            .get("data")
            .is_none());
        let batch_items = batch_attached["__mcpContentItems"].as_array().unwrap();
        assert_eq!(batch_items[1]["type"], "image");
        assert_eq!(batch_items[1]["data"], "ZmFrZWpwZWc=");

        let unchanged = json!({
            "capturedAt": "2026-12-17T00:00:00Z",
            "layoutId": "l1",
            "displays": [{
                "displayId": "d1",
                "width": 2560,
                "height": 1600,
                "originX": 0,
                "originY": 0,
                "scaleFactor": 2.0,
                "frameId": "frm-1",
                "unchanged": true
            }],
            "windows": []
        });
        let unchanged_attached = attach_inline_mcp_image("screenshot", unchanged);
        assert!(unchanged_attached.get("__mcpContentItems").is_none());
    }
}
