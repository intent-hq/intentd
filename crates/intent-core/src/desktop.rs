//! Desktop control boundary types. Agent identity never comes from arguments.
use crate::{ClientId, PrincipalId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Required reminder in active results, wakes and API documentation.
pub const RELEASE_HINT: &str = "You are controlling the workspace primary desktop. Call ws.desktop.endControl() as soon as your desktop work is finished.";
/// Pending permission ends the requesting turn without blocking it.
pub const PENDING_HINT: &str = "End this turn and wait for the desktop control permission outcome.";
/// User Stop must never invite automatic acquisition or retries.
pub const STOP_HINT: &str = "Desktop control permission was rescinded by the user. Respect the interruption; do not automatically restart or retry desktop control.";
/// A `windowId`-targeted action whose window is not ready for input.
pub const TARGET_MISMATCH: &str = "desktop-target-mismatch";
/// Documented `desktop-target-mismatch` reasons, in check order.
pub const TARGET_REASONS: &[&str] = &[
    "window_unavailable",
    "not_frontmost",
    "outside_window",
    "obscured",
    "not_focused",
];
/// Desktop failures preserve their stable protocol code and execution outcome.
pub type DesktopResult<T> = std::result::Result<T, DesktopError>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DesktopError {
    pub code: String,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution: Option<String>,
    /// Which window-target check failed; only with `desktop-target-mismatch`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}
impl DesktopError {
    /// Construct a failure before an execution outcome has been established.
    #[must_use]
    pub fn new(code: &str, detail: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            detail: detail.into(),
            execution: None,
            reason: None,
        }
    }
    /// Keep `reason` only where the contract defines it: a documented
    /// `desktop-target-mismatch` reason. Anything else is dropped so native
    /// replies cannot smuggle free-form text into model-visible errors.
    #[must_use]
    pub fn sanitized(mut self) -> Self {
        if self.code != TARGET_MISMATCH
            || !self
                .reason
                .as_deref()
                .is_some_and(|reason| TARGET_REASONS.contains(&reason))
        {
            self.reason = None;
        }
        self
    }
    /// JSON-RPC envelope code for the structured desktop failure.
    #[must_use]
    pub fn numeric_code(&self) -> i32 {
        match self.code.as_str() {
            "forbidden" => -32003,
            "invalid-params"
            | "not-found"
            | "desktop-not-active"
            | "desktop-stale-request"
            | "desktop-stale-command"
            | "desktop-stale-layout"
            | "desktop-display-selection-required"
            | "desktop-display-unavailable"
            | TARGET_MISMATCH
            | "desktop-command-expired" => -32602,
            _ => -32603,
        }
    }
}
impl std::fmt::Display for DesktopError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.detail)?;
        match (&self.execution, &self.reason) {
            (Some(execution), Some(reason)) => {
                write!(f, " (execution: {execution}, reason: {reason})")?;
            }
            (Some(execution), None) => write!(f, " (execution: {execution})")?,
            (None, Some(reason)) => write!(f, " (reason: {reason})")?,
            (None, None) => {}
        }
        Ok(())
    }
}
impl std::error::Error for DesktopError {}
impl From<crate::Error> for DesktopError {
    fn from(error: crate::Error) -> Self {
        let code = match error {
            crate::Error::NotFound(_) => "not-found",
            crate::Error::Forbidden(_) => "forbidden",
            _ => "desktop-execution-failed",
        };
        Self::new(code, error.to_string())
    }
}

/// Mint a fresh connection incarnation on admission and every hello.
#[must_use]
pub fn new_connection_epoch() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// Additive fast-execution capabilities advertised by an executor during `prepare`.
/// Older v1 executors omit this object and all fields default to `false`.
#[expect(
    clippy::struct_excessive_bools,
    reason = "wire capability flags mirror protocol prepare.capabilities"
)]
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default)]
pub struct DesktopExecutorCapabilities {
    pub execute_command: bool,
    pub batch: bool,
    pub inline_screenshot: bool,
    pub ui_tree: bool,
    pub semantic_actions: bool,
    pub warm_capture: bool,
    pub frame_diff: bool,
    pub frame_stream: bool,
}

/// An opaque incarnation, bound to admission and the latest hello. Never inferred
/// from a logical hello ID. Transport verifies it again before each dispatch.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DesktopConnection {
    pub client_id: ClientId,
    pub principal_id: PrincipalId,
    pub connection_epoch: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum DesktopState {
    #[default]
    Inactive,
    PendingPermission {
        #[serde(rename = "requestId")]
        request_id: String,
        #[serde(rename = "computerName", skip_serializing_if = "Option::is_none")]
        computer_name: Option<String>,
    },
    Active {
        #[serde(rename = "sessionId")]
        session_id: String,
        #[serde(rename = "computerName")]
        computer_name: String,
        hint: String,
    },
}

/// Validate optional coordinate-scaling fields (`imageWidth`, `imageHeight`,
/// `cropOffset`, `cropWidth`, `cropHeight`) on pointer actions.
fn validate_coord_scaling(object: &serde_json::Map<String, Value>) -> DesktopResult<()> {
    let invalid = || DesktopError::new("invalid-params", "Invalid desktop action arguments");
    let pos_finite = |v: &Value| v.as_f64().is_some_and(|n| n.is_finite() && n > 0.0);
    let nonneg_finite = |v: &Value| v.as_f64().is_some_and(|n| n.is_finite() && n >= 0.0);
    let has_img_width = object.contains_key("imageWidth");
    let has_img_height = object.contains_key("imageHeight");
    if has_img_width != has_img_height {
        return Err(invalid());
    }
    if has_img_width && (!pos_finite(&object["imageWidth"]) || !pos_finite(&object["imageHeight"]))
    {
        return Err(invalid());
    }
    let has_crop_width = object.contains_key("cropWidth");
    let has_crop_height = object.contains_key("cropHeight");
    if has_crop_width != has_crop_height {
        return Err(invalid());
    }
    if has_crop_width && (!pos_finite(&object["cropWidth"]) || !pos_finite(&object["cropHeight"])) {
        return Err(invalid());
    }
    let has_offset = object.contains_key("cropOffset");
    if has_crop_width && !has_offset {
        return Err(invalid());
    }
    if has_offset && has_img_width && !has_crop_width {
        return Err(invalid());
    }
    if let Some(offset) = object.get("cropOffset") {
        let map = offset.as_object().ok_or_else(invalid)?;
        if map.len() != 2
            || !nonneg_finite(map.get("x").ok_or_else(invalid)?)
            || !nonneg_finite(map.get("y").ok_or_else(invalid)?)
        {
            return Err(invalid());
        }
    }
    Ok(())
}

/// Validate the complete model action before any reverse request is sent.
///
/// # Errors
/// Returns invalid-params for unknown fields, identity overrides or invalid input.
pub fn validate_action(kind: &str, args: &Value) -> DesktopResult<Value> {
    validate_action_inner(kind, args, false, None)
}

fn validate_action_inner(
    kind: &str,
    args: &Value,
    in_batch: bool,
    inherited_layout_id: Option<&str>,
) -> DesktopResult<Value> {
    let invalid = || DesktopError::new("invalid-params", "Invalid desktop action arguments");
    let object = args.as_object().ok_or_else(invalid)?;
    let allowed: &[&str] = match kind {
        "startControl" | "endControl" | "listDisplay" if !in_batch => &[],
        "screenshot" => &[
            "displayId",
            "layoutId",
            "maxEdge",
            "format",
            "quality",
            "inline",
            "saveAsset",
            "cropWindowId",
            "region",
            "diffFrom",
            "diffMode",
            "maxAgeMs",
        ],
        "move" => &[
            "displayId",
            "layoutId",
            "x",
            "y",
            "windowId",
            "imageWidth",
            "imageHeight",
            "cropOffset",
            "cropWidth",
            "cropHeight",
        ],
        "click" => &[
            "displayId",
            "layoutId",
            "x",
            "y",
            "button",
            "clickCount",
            "windowId",
            "imageWidth",
            "imageHeight",
            "cropOffset",
            "cropWidth",
            "cropHeight",
        ],
        "type" => &["text", "windowId"],
        "keypress" => &["key", "modifiers", "windowId"],
        "scroll" => &[
            "displayId",
            "layoutId",
            "x",
            "y",
            "deltaX",
            "deltaY",
            "windowId",
            "imageWidth",
            "imageHeight",
            "cropOffset",
            "cropWidth",
            "cropHeight",
        ],
        "drag" => &[
            "displayId",
            "layoutId",
            "from",
            "to",
            "windowId",
            "imageWidth",
            "imageHeight",
            "cropOffset",
            "cropWidth",
            "cropHeight",
        ],
        "focusWindow" => &["windowId"],
        "batch" if !in_batch => &[
            "steps",
            "layoutId",
            "displayId",
            "windowId",
            "captureAfter",
            "settleMs",
            "captureOptions",
        ],
        "wait" if in_batch => &["ms"],
        "waitForChange" if in_batch => {
            &["timeoutMs", "settleMs", "displayId", "layoutId", "windowId"]
        }
        "uiTree" if !in_batch => &[
            "windowId",
            "maxDepth",
            "maxNodes",
            "interactiveOnly",
            "query",
        ],
        "clickElement" => &["elementId", "windowId"],
        "setValue" => &["elementId", "value", "windowId"],
        "pressMenu" => &["path", "windowId"],
        _ => return Err(invalid()),
    };
    if object.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(invalid());
    }
    let nonempty = |key: &str| args[key].as_str().is_some_and(|s| !s.is_empty());
    let coordinate = |v: &Value| v.as_f64().is_some_and(|n| n.is_finite() && n >= 0.0);
    if object.contains_key("displayId") && !nonempty("displayId") {
        return Err(invalid());
    }
    if object.contains_key("layoutId") && !nonempty("layoutId") {
        return Err(invalid());
    }
    // An opaque screenshot window ID: never empty, null or non-string, and
    // forwarded unchanged so the executor can check the target.
    if (object.contains_key("windowId") || kind == "focusWindow") && !nonempty("windowId") {
        return Err(invalid());
    }
    if object.contains_key("cropWindowId") && !nonempty("cropWindowId") {
        return Err(invalid());
    }
    let effective_layout = args["layoutId"].as_str().or(inherited_layout_id);
    if matches!(kind, "move" | "click" | "scroll" | "drag")
        && effective_layout.is_none_or(str::is_empty)
    {
        return Err(invalid());
    }
    if matches!(kind, "move" | "click" | "scroll" | "drag") {
        validate_coord_scaling(object)?;
    }
    if matches!(kind, "move" | "click" | "scroll")
        && (!coordinate(&args["x"]) || !coordinate(&args["y"]))
    {
        return Err(invalid());
    }
    match kind {
        "screenshot" => {
            if let Some(v) = object.get("maxEdge") {
                if v.as_u64().is_none_or(|n| n > 8192) {
                    return Err(invalid());
                }
            }
            if let Some(v) = object.get("format") {
                if !matches!(v.as_str(), Some("jpeg" | "png")) {
                    return Err(invalid());
                }
            }
            if let Some(v) = object.get("quality") {
                if !v.as_u64().is_some_and(|n| (1..=100).contains(&n)) {
                    return Err(invalid());
                }
            }
            for flag in ["inline", "saveAsset"] {
                if let Some(v) = object.get(flag) {
                    if !v.is_boolean() {
                        return Err(invalid());
                    }
                }
            }
            if let Some(region) = object.get("region") {
                let map = region.as_object().ok_or_else(invalid)?;
                let pos = |v: &Value| v.as_f64().is_some_and(|n| n.is_finite() && n > 0.0);
                if map.len() != 4
                    || !coordinate(map.get("x").ok_or_else(invalid)?)
                    || !coordinate(map.get("y").ok_or_else(invalid)?)
                    || !pos(map.get("width").ok_or_else(invalid)?)
                    || !pos(map.get("height").ok_or_else(invalid)?)
                {
                    return Err(invalid());
                }
            }
            if object
                .get("diffFrom")
                .is_some_and(|v| !v.as_str().is_some_and(|s| !s.is_empty() && s.len() <= 128))
            {
                return Err(invalid());
            }
            if object
                .get("diffMode")
                .is_some_and(|v| !matches!(v.as_str(), Some("auto" | "crop" | "skip")))
            {
                return Err(invalid());
            }
            if object
                .get("maxAgeMs")
                .is_some_and(|v| v.as_u64().is_none_or(|n| n > 10_000))
            {
                return Err(invalid());
            }
        }
        "click" => {
            if object
                .get("button")
                .is_some_and(|v| !matches!(v.as_str(), Some("left" | "right")))
                || object
                    .get("clickCount")
                    .is_some_and(|v| !matches!(v.as_u64(), Some(1 | 2)))
            {
                return Err(invalid());
            }
        }
        "type" => {
            if args["text"].as_str().is_none_or(|s| s.len() > 16_384) {
                return Err(invalid());
            }
        }
        "keypress" => {
            let key = args["key"].as_str().ok_or_else(invalid)?;
            let named = [
                "Enter",
                "Tab",
                "Escape",
                "Backspace",
                "Delete",
                "Insert",
                "Home",
                "End",
                "PageUp",
                "PageDown",
                "ArrowUp",
                "ArrowDown",
                "ArrowLeft",
                "ArrowRight",
                "Space",
            ];
            let function = (1..=24).any(|n| key == format!("F{n}"));
            if !(named.contains(&key)
                || function
                || (key.chars().count() == 1 && key.chars().all(|c| !c.is_control())))
            {
                return Err(invalid());
            }
            if let Some(modifiers) = object.get("modifiers") {
                let modifiers = modifiers.as_array().ok_or_else(invalid)?;
                let mut seen = std::collections::HashSet::new();
                for modifier in modifiers {
                    let modifier = modifier.as_str().ok_or_else(invalid)?;
                    if !["Shift", "Control", "Alt", "Meta"].contains(&modifier)
                        || !seen.insert(modifier)
                    {
                        return Err(invalid());
                    }
                }
            }
        }
        "scroll" => {
            if !["deltaX", "deltaY"]
                .iter()
                .all(|key| args[key].as_f64().is_some_and(f64::is_finite))
            {
                return Err(invalid());
            }
        }
        "drag" => {
            for key in ["from", "to"] {
                let point = args[key].as_object().ok_or_else(invalid)?;
                if point.len() != 2 || !coordinate(&args[key]["x"]) || !coordinate(&args[key]["y"])
                {
                    return Err(invalid());
                }
            }
        }
        "wait" => {
            if !args["ms"]
                .as_u64()
                .is_some_and(|n| (10..=5_000).contains(&n))
            {
                return Err(invalid());
            }
        }
        "waitForChange" => {
            if let Some(v) = object.get("timeoutMs") {
                if !v.as_u64().is_some_and(|n| (50..=5_000).contains(&n)) {
                    return Err(invalid());
                }
            }
            if let Some(v) = object.get("settleMs") {
                if v.as_u64().is_none_or(|n| n > 2_000) {
                    return Err(invalid());
                }
            }
        }
        "batch" => {
            let steps = object
                .get("steps")
                .and_then(Value::as_array)
                .ok_or_else(invalid)?;
            if steps.is_empty() || steps.len() > 32 {
                return Err(invalid());
            }
            if let Some(v) = object.get("captureAfter") {
                if !v.is_boolean() {
                    return Err(invalid());
                }
            }
            if let Some(v) = object.get("settleMs") {
                if v.as_u64().is_none_or(|n| n > 2_000) {
                    return Err(invalid());
                }
            }
            let top_layout = args["layoutId"].as_str();
            let mut validated_steps = Vec::with_capacity(steps.len());
            for step in steps {
                let mut map = step.as_object().ok_or_else(invalid)?.clone();
                let step_kind = map
                    .remove("kind")
                    .and_then(|v| v.as_str().map(str::to_string))
                    .ok_or_else(invalid)?;
                let validated =
                    validate_action_inner(&step_kind, &Value::Object(map), true, top_layout)?;
                validated_steps.push(validated);
            }
            let mut action = object.clone();
            if let Some(opts) = object.get("captureOptions") {
                let mut validated_opts =
                    validate_action_inner("screenshot", opts, false, top_layout)?;
                if let Some(o) = validated_opts.as_object_mut() {
                    o.remove("kind");
                }
                action.insert("captureOptions".into(), validated_opts);
            }
            action.insert("steps".into(), Value::Array(validated_steps));
            action.insert("kind".into(), "batch".into());
            return Ok(Value::Object(action));
        }
        "uiTree" => {
            if let Some(v) = object.get("maxDepth") {
                if !v.as_u64().is_some_and(|n| (1..=20).contains(&n)) {
                    return Err(invalid());
                }
            }
            if let Some(v) = object.get("maxNodes") {
                if !v.as_u64().is_some_and(|n| (1..=500).contains(&n)) {
                    return Err(invalid());
                }
            }
            if let Some(v) = object.get("interactiveOnly") {
                if !v.is_boolean() {
                    return Err(invalid());
                }
            }
            if let Some(v) = object.get("query") {
                if v.as_str().is_none_or(|s| s.len() > 256) {
                    return Err(invalid());
                }
            }
        }
        "clickElement" => {
            if !nonempty("elementId") {
                return Err(invalid());
            }
        }
        "setValue" => {
            if !nonempty("elementId") || args["value"].as_str().is_none_or(|s| s.len() > 16_384) {
                return Err(invalid());
            }
        }
        "pressMenu" => {
            let path = object
                .get("path")
                .and_then(Value::as_array)
                .ok_or_else(invalid)?;
            if path.is_empty()
                || path.len() > 8
                || !path
                    .iter()
                    .all(|v| v.as_str().is_some_and(|s| !s.is_empty() && s.len() <= 256))
            {
                return Err(invalid());
            }
        }
        _ => {}
    }
    let mut action = object.clone();
    action.insert("kind".into(), kind.into());
    Ok(Value::Object(action))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn model_visible_error_retains_execution_classification() {
        for execution in ["not_started", "partial", "unknown"] {
            let mut error =
                DesktopError::new("desktop-execution-failed", "Native operation failed");
            error.execution = Some(execution.into());
            let rendered = error.to_string();
            assert!(rendered.contains("desktop-execution-failed"));
            assert!(rendered.contains("Native operation failed"));
            assert!(rendered.contains(&format!("execution: {execution}")));
        }
    }
    use serde_json::json;
    #[test]
    fn refuses_identity_and_unknown_fields_for_every_operation() {
        for kind in [
            "startControl",
            "endControl",
            "listDisplay",
            "screenshot",
            "move",
            "click",
            "type",
            "keypress",
            "scroll",
            "drag",
            "focusWindow",
        ] {
            for field in [
                "agentId",
                "clientId",
                "workspaceId",
                "computerId",
                "sessionId",
                "decision",
            ] {
                assert!(validate_action(kind, &json!({field:"forged"})).is_err());
            }
        }
    }
    #[test]
    fn display_selection_is_optional_but_never_empty_or_identity_controlled() {
        assert!(validate_action("listDisplay", &json!({})).is_ok());
        assert!(validate_action("listDisplay", &json!({"displayId":"screen"})).is_err());
        for kind in ["screenshot", "move", "click", "scroll", "drag"] {
            let mut args = match kind {
                "move" | "click" => json!({"layoutId":"layout","x":0,"y":0}),
                "scroll" => json!({"layoutId":"layout","x":0,"y":0,"deltaX":0,"deltaY":1}),
                "drag" => json!({"layoutId":"layout","from":{"x":0,"y":0},"to":{"x":1,"y":1}}),
                _ => json!({}),
            };
            assert!(validate_action(kind, &args).is_ok());
            args["displayId"] = "screen".into();
            assert!(validate_action(kind, &args).is_ok());
            for invalid in [json!(""), json!(null), json!(17)] {
                args["displayId"] = invalid;
                assert!(validate_action(kind, &args).is_err());
            }
        }
    }
    #[test]
    fn move_requires_finite_nonnegative_coordinates_and_rejects_button_semantics() {
        let valid = json!({"layoutId":"layout","x":0,"y":1.5});
        assert_eq!(
            validate_action("move", &valid).unwrap(),
            json!({"kind":"move","layoutId":"layout","x":0,"y":1.5})
        );
        for field in ["x", "y", "layoutId"] {
            let mut args = valid.clone();
            args.as_object_mut().unwrap().remove(field);
            assert!(validate_action("move", &args).is_err());
        }
        for field in ["x", "y"] {
            for value in [
                json!(-1),
                json!("1"),
                json!(null),
                json!(true),
                json!(f64::NAN),
                json!(f64::INFINITY),
                json!(f64::NEG_INFINITY),
            ] {
                let mut args = valid.clone();
                args[field] = value;
                assert!(validate_action("move", &args).is_err(), "{args}");
            }
        }
        for field in ["button", "clickCount", "from", "to", "modifiers"] {
            let mut args = valid.clone();
            args[field] = json!(1);
            assert!(validate_action("move", &args).is_err(), "{field}");
        }
    }
    #[test]
    fn window_target_is_optional_opaque_and_forwarded_unchanged() {
        let cases = [
            ("move", json!({"layoutId":"l","x":1,"y":1})),
            ("click", json!({"layoutId":"l","x":1,"y":1})),
            (
                "scroll",
                json!({"layoutId":"l","x":1,"y":1,"deltaX":0,"deltaY":120}),
            ),
            (
                "drag",
                json!({"layoutId":"l","from":{"x":0,"y":0},"to":{"x":1,"y":1}}),
            ),
            ("type", json!({"text":"hello"})),
            ("keypress", json!({"key":"a"})),
        ];
        for (kind, args) in cases {
            assert!(validate_action(kind, &args).is_ok(), "{kind} untargeted");
            let mut targeted = args.clone();
            targeted["windowId"] = "win-safari".into();
            let action = validate_action(kind, &targeted).unwrap();
            assert_eq!(action["windowId"], "win-safari", "{kind}");
            assert_eq!(action["kind"], kind);
            for invalid in [json!(""), json!(null), json!(7), json!({"id":"w"})] {
                let mut args = args.clone();
                args["windowId"] = invalid;
                assert!(validate_action(kind, &args).is_err(), "{kind} {args}");
            }
        }
        for kind in ["startControl", "endControl", "listDisplay", "screenshot"] {
            assert!(
                validate_action(kind, &json!({"windowId":"w"})).is_err(),
                "{kind}"
            );
        }
    }
    #[test]
    fn focus_window_requires_only_a_window_id() {
        assert_eq!(
            validate_action("focusWindow", &json!({"windowId":"win-slack"})).unwrap(),
            json!({"kind":"focusWindow","windowId":"win-slack"})
        );
        for args in [
            json!({}),
            json!({"windowId":""}),
            json!({"windowId":null}),
            json!({"windowId":7}),
        ] {
            assert!(validate_action("focusWindow", &args).is_err(), "{args}");
        }
        for field in [
            "x",
            "y",
            "layoutId",
            "displayId",
            "text",
            "key",
            "button",
            "agentId",
            "clientId",
            "sessionId",
        ] {
            let args = json!({"windowId":"w", field: "1"});
            assert!(validate_action("focusWindow", &args).is_err(), "{field}");
        }
    }
    #[test]
    fn target_mismatch_keeps_documented_reasons_only() {
        let mismatch: DesktopError = serde_json::from_value(json!({
            "code":"desktop-target-mismatch",
            "detail":"The target window is not ready for input.",
            "execution":"not_started",
            "reason":"not_frontmost"
        }))
        .unwrap();
        let mismatch = mismatch.sanitized();
        assert_eq!(mismatch.numeric_code(), -32602);
        assert_eq!(mismatch.reason.as_deref(), Some("not_frontmost"));
        let rendered = mismatch.to_string();
        assert!(rendered.contains("desktop-target-mismatch"));
        assert!(rendered.contains("execution: not_started"));
        assert!(rendered.contains("reason: not_frontmost"));
        assert_eq!(
            serde_json::to_value(&mismatch).unwrap()["reason"],
            "not_frontmost"
        );
        for reason in TARGET_REASONS {
            let mut e = DesktopError::new(TARGET_MISMATCH, "x");
            e.reason = Some((*reason).into());
            assert_eq!(e.sanitized().reason.as_deref(), Some(*reason));
        }
        let mut unknown = DesktopError::new(TARGET_MISMATCH, "x");
        unknown.reason = Some("made up".into());
        assert_eq!(unknown.sanitized().reason, None);
        let mut other = DesktopError::new("desktop-execution-failed", "x");
        other.reason = Some("not_frontmost".into());
        let other = other.sanitized();
        assert_eq!(other.reason, None);
        assert!(serde_json::to_value(&other)
            .unwrap()
            .get("reason")
            .is_none());
        assert!(serde_json::from_value::<DesktopError>(
            json!({"code":"x","detail":"y","surprise":true})
        )
        .is_err());
    }
    #[test]
    fn validates_input_limits_and_coordinates() {
        assert!(validate_action(
            "click",
            &json!({"displayId":"d","layoutId":"l","x":0,"y":1,"button":"right","clickCount":2})
        )
        .is_ok());
        assert!(validate_action(
            "click",
            &json!({"displayId":"d","layoutId":"l","x":-1,"y":1})
        )
        .is_err());
        assert!(validate_action("type", &json!({"text":"🦀".repeat(4096)})).is_ok());
        assert!(validate_action("type", &json!({"text":"🦀".repeat(4097)})).is_err());
        assert!(validate_action(
            "keypress",
            &json!({"key":"F24","modifiers":["Meta","Shift"]})
        )
        .is_ok());
        assert!(validate_action("keypress", &json!({"key":"F25"})).is_err());
        assert!(
            validate_action("keypress", &json!({"key":"x","modifiers":["Meta","Meta"]})).is_err()
        );
        assert!(validate_action(
            "drag",
            &json!({"displayId":"d","layoutId":"l","from":{"x":0,"y":1,"z":2},"to":{"x":1,"y":2}})
        )
        .is_err());
    }
    #[test]
    fn validates_fast_screenshot_batch_and_semantic_actions() {
        assert!(validate_action(
            "screenshot",
            &json!({"maxEdge":1280,"format":"jpeg","quality":78,"inline":true,"saveAsset":false,"cropWindowId":"w-1","region":{"x":10,"y":20,"width":300,"height":200}})
        )
        .is_ok());
        assert!(validate_action("screenshot", &json!({"format":"bmp"})).is_err());
        assert!(validate_action("screenshot", &json!({"quality":0})).is_err());
        assert!(validate_action("screenshot", &json!({"maxEdge":9000})).is_err());
        assert!(validate_action(
            "click",
            &json!({"layoutId":"l","x":100,"y":200,"imageWidth":800,"imageHeight":500,"cropOffset":{"x":10,"y":20},"cropWidth":1600,"cropHeight":1000})
        )
        .is_ok());
        assert!(validate_action(
            "click",
            &json!({"layoutId":"l","x":100,"y":200,"imageWidth":1280,"imageHeight":800,"cropOffset":{"x":10,"y":20}})
        )
        .is_err());
        assert!(validate_action(
            "click",
            &json!({"layoutId":"l","x":100,"y":200,"cropWidth":1600,"cropHeight":1000})
        )
        .is_err());
        assert!(validate_action(
            "click",
            &json!({"layoutId":"l","x":100,"y":200,"imageWidth":1280})
        )
        .is_err());
        assert!(validate_action(
            "batch",
            &json!({
                "layoutId": "l",
                "windowId": "win-1",
                "captureAfter": true,
                "settleMs": 120,
                "steps": [
                    {"kind": "click", "x": 10, "y": 20},
                    {"kind": "type", "text": "hello"},
                    {"kind": "keypress", "key": "Enter"},
                    {"kind": "wait", "ms": 50},
                    {"kind": "waitForChange", "timeoutMs": 1500, "settleMs": 100},
                    {"kind": "clickElement", "elementId": "el-1"},
                    {"kind": "setValue", "elementId": "el-2", "value": "abc"},
                    {"kind": "pressMenu", "path": ["File", "Save"]}
                ]
            })
        )
        .is_ok());
        assert!(validate_action("batch", &json!({"steps": []})).is_err());
        assert!(validate_action(
            "batch",
            &json!({"steps": [{"kind": "batch", "steps": [{"kind": "type", "text": "x"}]}]})
        )
        .is_err());
        assert!(validate_action(
            "uiTree",
            &json!({"windowId":"win-1","maxDepth":6,"maxNodes":120,"interactiveOnly":true,"query":"save"})
        )
        .is_ok());
        assert!(validate_action("clickElement", &json!({"elementId":"el-1"})).is_ok());
        assert!(validate_action("clickElement", &json!({"elementId":""})).is_err());
        assert!(validate_action("setValue", &json!({"elementId":"el-1","value":"hi"})).is_ok());
        assert!(validate_action("pressMenu", &json!({"path":["File","Export"]})).is_ok());
        assert!(validate_action("pressMenu", &json!({"path":[]})).is_err());
        assert!(validate_action(
            "screenshot",
            &json!({"diffFrom":"frm-1","diffMode":"auto","maxAgeMs":500})
        )
        .is_ok());
        assert!(validate_action("screenshot", &json!({"diffFrom":""})).is_err());
        assert!(validate_action("screenshot", &json!({"diffMode":"invalid"})).is_err());
        assert!(validate_action("screenshot", &json!({"maxAgeMs":10001})).is_err());
    }
}

// Connection provenance is transport-owned; hooks/agents cannot manufacture it.
tokio::task_local! { static CONNECTION: Option<DesktopConnection>; }
pub fn current_connection() -> Option<DesktopConnection> {
    CONNECTION.try_with(Clone::clone).ok().flatten()
}
pub fn with_connection<F: std::future::Future>(
    connection: Option<DesktopConnection>,
    future: F,
) -> impl std::future::Future<Output = F::Output> {
    CONNECTION.scope(connection, future)
}

#[must_use]
pub fn event_visible(event: &crate::Event) -> bool {
    if !event.event_type.starts_with("desktop:") {
        return true;
    }
    let Some(crate::Caller::Wire { principal_id, .. }) = crate::current_caller() else {
        return false;
    };
    let Some(metadata) = &event.metadata else {
        return false;
    };
    if metadata["desktopPrincipalId"].as_str() != Some(principal_id.as_str()) {
        return false;
    }
    metadata["desktopConnectionEpoch"]
        .as_str()
        .is_none_or(|epoch| {
            current_connection().is_some_and(|connection| connection.connection_epoch == epoch)
        })
}
