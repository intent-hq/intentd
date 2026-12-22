//! `ws.script.*` bindings (WSAPI-5).
//!
//! Thin wrappers over the `WorkspaceApi` script surface, mirroring the
//! reference `ws-script-api.ts` builder. `script.create` accepts the same
//! `(name, command, mode, options)` positional signature; `mode` must be
//! `"service"` or `"command"` and any other value is rejected with the
//! reference error text before the call reaches the daemon.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use intent_core::{AgentId, ScriptCreateParams, ScriptMode, WorkspaceApi, WorkspaceId};
use serde_json::Value;

use super::{map_err, opt_bool, opt_i64, opt_str, req_str};

/// Seconds held back from the `workspace_api` eval budget so `script.run`
/// can return its `timedOut` envelope before the transport aborts the call.
/// Covers the PTY host's 2s TERM grace before SIGKILL on a TERM-trapping
/// child, the kill / straggler-reap / scrollback-read tail after the run
/// timeout, and the eval time already spent before the binding is invoked.
const RUN_TIMEOUT_MARGIN_SECS: u64 = 5;

/// The largest `timeoutSeconds` one `ws.script.run` call can honor under
/// `budget`: `floor(budget) - 5`, never below 1 (25s on the default 30s
/// budget). `script_run` kills the process when its timeout elapses, so a
/// wait longer than the eval budget would be aborted by the transport while
/// the process keeps running — the binding rejects such requests up front
/// instead of clamping them (monorepo#4703).
fn run_timeout_ceiling_secs(budget: Duration) -> i64 {
    let ceiling = budget
        .as_secs()
        .saturating_sub(RUN_TIMEOUT_MARGIN_SECS)
        .max(1);
    i64::try_from(ceiling).unwrap_or(i64::MAX)
}

pub(crate) const PRELUDE: &str = r"
    globalThis.ws = globalThis.ws || {};
    ws.script = {
        monitor: (scriptId, options) => host({ method: 'script.monitor', args: { scriptId, ...(options || {}) } }),
        listPage: (options) => host({ method: 'script.listPage', args: options || {} }),
        monitorsPage: (options) => host({ method: 'script.monitorsPage', args: options || {} }),
        get: (scriptId) => host({ method: 'script.get', args: { scriptId } }),
        monitorDetails: (monitorId) => host({ method: 'script.monitorDetails', args: { monitorId } }),
        monitors: () => host({ method: 'script.monitors', args: {} }),
        unmonitor: (monitorId) => host({ method: 'script.unmonitor', args: { monitorId } }),
        list: (options) => host({ method: 'script.list', args: options || {} }),
        archive: (scriptIds) => host({ method: 'script.archive', args: { scriptIds } }),
        restore: (scriptIds) => host({ method: 'script.restore', args: { scriptIds } }),
        create: (name, command, mode, options) =>
            host({ method: 'script.create', args: { name, command, mode, ...(options || {}) } }),
        remove: (scriptId) => host({ method: 'script.remove', args: { scriptId } }),
        start: (scriptId, options) => host({ method: 'script.start', args: { scriptId, ...(options || {}) } }),
        stop: (scriptId) => host({ method: 'script.stop', args: { scriptId } }),
        restart: (scriptId, options) => host({ method: 'script.restart', args: { scriptId, ...(options || {}) } }),
        output: (scriptId, maxLines, options) =>
            host({ method: 'script.output', args: { scriptId, maxLines, ...(options || {}) } }),
        status: (scriptId, options) =>
            host({ method: 'script.status', args: { scriptId, ...(options || {}) } }),
        run: (scriptId, options) =>
            host({ method: 'script.run', args: { scriptId, ...(options || {}) } }),
    };
";

/// `budget` is the caller's effective `workspace_api` eval budget; `run`
/// derives its `timeoutSeconds` ceiling from it.
///
/// # Errors
///
/// The frame's error message: an unknown method, bad arguments, or the
/// workspace API's refusal.
pub async fn dispatch(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    budget: Duration,
    caller: Option<&AgentId>,
    secrets: bool,
    method: &str,
    args: &Value,
) -> Result<Value, String> {
    match method {
        "listPage" => api
            .script_list_view(ws.clone(), page_options(args)?)
            .await
            .map_err(map_err),
        "monitorsPage" => api
            .script_monitor_list_view(
                ws.clone(),
                Some(monitor_owner(caller)?),
                page_options(args)?,
            )
            .await
            .map_err(map_err),
        "get" => api
            .script_get(ws.clone(), req_str(args, "scriptId")?)
            .await
            .map_err(map_err),
        "monitorDetails" => api
            .script_monitor_get(
                ws.clone(),
                req_str(args, "monitorId")?,
                Some(monitor_owner(caller)?),
            )
            .await
            .map_err(map_err),
        "monitor" => api
            .script_monitor(
                ws.clone(),
                monitor_owner(caller)?,
                req_str(args, "scriptId")?,
                args.clone(),
            )
            .await
            .map_err(map_err),
        "monitors" => api
            .script_monitor_list(ws.clone(), Some(monitor_owner(caller)?))
            .await
            .map(|v| v["monitors"].clone())
            .map_err(map_err),
        "unmonitor" => api
            .script_monitor_cancel(
                ws.clone(),
                req_str(args, "monitorId")?,
                Some(monitor_owner(caller)?),
                false,
            )
            .await
            .map_err(map_err),
        "list" => list(api, ws, args).await,
        "archive" => archive(api, ws, args, true).await,
        "restore" => archive(api, ws, args, false).await,
        "create" => create(api, ws, args).await,
        "remove" => remove(api, ws, args).await,
        "start" => {
            let mut reply = start(api, ws, caller, secrets, args).await?;
            arm_start_monitor(api, ws, caller, args, &mut reply).await;
            Ok(reply)
        }
        "stop" => stop(api, ws, args).await,
        "restart" => {
            let mut reply = restart(api, ws, args).await?;
            arm_start_monitor(api, ws, caller, args, &mut reply).await;
            Ok(reply)
        }
        "output" => output(api, ws, args).await,
        "status" => status(api, ws, args).await,
        "run" => run(api, ws, budget, caller, secrets, args).await,
        other => Err(format!("host: unknown method `script.{other}`")),
    }
}

fn page_options(args: &Value) -> Result<Value, String> {
    if !args.is_object() {
        return Err("script page options must be an object".into());
    }
    let mut options = args.clone();
    options["view"] = Value::String("summary".into());
    Ok(options)
}

/// Default-on completion wake: an agent that starts or restarts a
/// command-mode script gets the same monitor `ws.script.monitor` would arm,
/// reported under `autoMonitor` (the `script.monitor` reply: `{ ok, monitor }`
/// or a refusal). Agents ended turns "waiting for the build" with nothing
/// armed and stalled until someone noticed. Best-effort: a failed arm never
/// fails the start the agent asked for; it is reported as `autoMonitorError`.
async fn arm_start_monitor(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    args: &Value,
    reply: &mut Value,
) {
    let (Some(agent), Ok(script_id), Some(run_id)) = (
        caller,
        req_str(args, "scriptId"),
        reply
            .get("runId")
            .and_then(Value::as_str)
            .filter(|r| !r.is_empty())
            .map(str::to_owned),
    ) else {
        return;
    };
    match api
        .script_start_monitor(ws.clone(), agent.clone(), script_id, run_id)
        .await
    {
        Ok(Value::Null) => {}
        Ok(monitor) => reply["autoMonitor"] = monitor,
        Err(error) => reply["autoMonitorError"] = Value::String(error.to_string()),
    }
}

fn monitor_owner(caller: Option<&AgentId>) -> Result<AgentId, String> {
    caller
        .cloned()
        .ok_or_else(|| "script monitoring requires an authenticated agent caller".into())
}

async fn archive(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
    archive: bool,
) -> Result<Value, String> {
    let ids: Vec<String> =
        serde_json::from_value(args.get("scriptIds").cloned().unwrap_or(Value::Null))
            .map_err(|e| format!("Invalid scriptIds: {e}"))?;
    if archive {
        api.script_archive(ws.clone(), ids).await.map_err(map_err)
    } else {
        api.script_restore(ws.clone(), ids).await.map_err(map_err)
    }
}

async fn list(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    // The reference `ws.script.list()` (see `ws-script-api.ts`) returns a
    // bare array of scripts, but the production `WorkspaceApi::script_list`
    // (via `intent-services::ScriptManager::list`) wraps them as
    // `{ "scripts": [...] }`. Unwrap the `scripts` field when present so
    // JS callers get the documented shape; fall back to the raw value for
    // forward-compatibility with any daemon that already returns a bare
    // array.
    let options =
        intent_core::script_lists::ScriptListOptions::parse(args, false).map_err(map_err)?;
    if options.summary {
        return Err("use script.listPage for summary pages".into());
    }
    let archive = args
        .get("archive")
        .map(|value| serde_json::from_value(value.clone()))
        .transpose()
        .map_err(|e| format!("Invalid archive: {e}"))?
        .unwrap_or(intent_core::ScriptArchiveFilter::Active);
    let raw = api
        .script_list_filtered(ws.clone(), archive)
        .await
        .map_err(map_err)?;
    if let Some(inner) = raw.get("scripts") {
        return Ok(inner.clone());
    }
    Ok(raw)
}

async fn create(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    // `remoteAuthor` is daemon-owned (`remoteScripts: 1`), never a param.
    if args.get("remoteAuthor").is_some() {
        return Err(
            "remote-script-author-readonly: remoteAuthor is set by the backend".to_string(),
        );
    }
    // Saved script definitions never persist secrets (PROTOCOL §5.56): say so
    // instead of silently ignoring the key and letting the script run without them.
    if args.get("secretEnv").is_some() {
        return Err(
            "secretEnv is not supported by ws.script.create: secrets are never saved on script definitions; pass secretEnv to ws.script.start or ws.script.run on a command-mode script, or use ws.host.exec"
                .to_string(),
        );
    }
    let name =
        req_str(args, "name").map_err(|_| "name, command, and mode are required.".to_string())?;
    let command = req_str(args, "command")
        .map_err(|_| "name, command, and mode are required.".to_string())?;
    let mode_raw =
        req_str(args, "mode").map_err(|_| "name, command, and mode are required.".to_string())?;
    let mode = match mode_raw.as_str() {
        "service" => ScriptMode::Service,
        "command" => ScriptMode::Command,
        _ => return Err("mode must be \"service\" or \"command\".".to_string()),
    };
    // `ScriptCreateParams.env` is `BTreeMap<String, String>`, so surface an
    // input error for non-object `env` or any non-string value rather than
    // silently dropping entries (`{ PORT: 3000 } → {}`) or ignoring the
    // whole field.
    let env = match args.get("env") {
        None | Some(Value::Null) => None,
        Some(Value::Object(obj)) => {
            let mut map = BTreeMap::new();
            for (k, v) in obj {
                let s = v
                    .as_str()
                    .ok_or_else(|| format!("env.{k} must be a string (got {})", type_name(v)))?;
                map.insert(k.clone(), s.to_string());
            }
            Some(map)
        }
        Some(other) => {
            return Err(format!(
                "env must be an object of string values (got {})",
                type_name(other)
            ));
        }
    };
    let params = ScriptCreateParams {
        purpose: args
            .get("purpose")
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()
            .map_err(|e| format!("Invalid purpose: {e}"))?,
        name,
        command,
        mode,
        cwd: opt_str(args, "cwd"),
        env,
        category: opt_str(args, "category"),
        auto_start: opt_bool(args, "autoStart"),
        script_id: opt_str(args, "scriptId"),
        readiness: readiness_input(args)?,
    };
    api.script_create(ws.clone(), params).await.map_err(map_err)
}

/// The readiness options (`scriptReadiness: 1`): one non-empty `healthUrl`
/// or `readyPattern`, or `clearReadiness: true` with a `scriptId`. Null or
/// other types are refused, never read as omission.
fn readiness_input(args: &Value) -> Result<Option<intent_core::ScriptReadinessInput>, String> {
    use intent_core::ScriptReadinessInput;
    let text = |name: &str| match args.get(name) {
        None => Ok(None),
        Some(Value::String(v)) if !v.is_empty() => Ok(Some(v.clone())),
        Some(_) => Err(format!("{name} must be a non-empty string")),
    };
    let health_url = text("healthUrl")?;
    let ready_pattern = text("readyPattern")?;
    let clear = match args.get("clearReadiness") {
        None => false,
        Some(Value::Bool(true)) => true,
        Some(_) => return Err("clearReadiness must be true when present".into()),
    };
    match (health_url, ready_pattern, clear) {
        (Some(_), Some(_), _) => Err("healthUrl and readyPattern are mutually exclusive".into()),
        (Some(_), None, true) | (None, Some(_), true) => {
            Err("clearReadiness cannot be combined with healthUrl or readyPattern".into())
        }
        (None, None, true) => {
            if args
                .get("scriptId")
                .and_then(Value::as_str)
                .is_some_and(|id| !id.is_empty())
            {
                Ok(Some(ScriptReadinessInput::Clear))
            } else {
                Err("clearReadiness requires the scriptId of an existing script".into())
            }
        }
        (Some(url), None, false) => Ok(Some(ScriptReadinessInput::HealthUrl(url))),
        (None, Some(pattern), false) => Ok(Some(ScriptReadinessInput::ReadyPattern(pattern))),
        (None, None, false) => Ok(None),
    }
}

async fn remove(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let script_id = req_str(args, "scriptId").map_err(|_| "scriptId is required".to_string())?;
    api.script_remove(ws.clone(), script_id)
        .await
        .map_err(map_err)
}

async fn start(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    secrets: bool,
    args: &Value,
) -> Result<Value, String> {
    let script_id = req_str(args, "scriptId").map_err(|_| "scriptId is required".to_string())?;
    if let Some(secret_env) = args.get("secretEnv").filter(|spec| !spec.is_null()) {
        let Some(caller) = caller.filter(|_| secrets) else {
            return Err(format!(
                "script: secretEnv is unavailable — {}",
                super::secret::SECRET_REQUESTS_UNAVAILABLE
            ));
        };
        return api
            .agent_script_start(ws.clone(), caller.clone(), script_id, secret_env.clone())
            .await
            .map_err(map_err);
    }
    api.script_start(ws.clone(), script_id)
        .await
        .map_err(map_err)
}

async fn stop(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let script_id = req_str(args, "scriptId").map_err(|_| "scriptId is required".to_string())?;
    api.script_stop(ws.clone(), script_id)
        .await
        .map_err(map_err)
}

async fn restart(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    if args.get("secretEnv").is_some_and(|spec| !spec.is_null()) {
        return Err(
            "secretEnv is not supported by ws.script.restart; use ws.script.start(scriptId, { secretEnv }) on a command-mode script"
                .to_string(),
        );
    }
    let script_id = req_str(args, "scriptId").map_err(|_| "scriptId is required".to_string())?;
    api.script_restart(ws.clone(), script_id)
        .await
        .map_err(map_err)
}

async fn output(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let script_id = req_str(args, "scriptId").map_err(|_| "scriptId is required".to_string())?;
    if names_remote_agent(args) {
        return api
            .script_machine_run(ws.clone(), "output".into(), args.clone())
            .await
            .map(plain_text)
            .map_err(map_err);
    }
    let max_lines = opt_i64(args, "maxLines");
    let reply = api
        .script_output(ws.clone(), script_id.clone(), max_lines, None, None)
        .await
        .map(plain_text)
        .map_err(map_err)?;
    if reply.as_str() != Some(NO_OUTPUT) {
        return Ok(reply);
    }
    Ok(machine_runs_pointer(api, ws, &script_id)
        .await
        .map_or(reply, Value::String))
}

/// Whether the call names a remote agent's machine run (`null` names none).
fn names_remote_agent(args: &Value) -> bool {
    args.get("remoteAgentId").is_some_and(|id| !id.is_null())
}

/// The backend's reply for a script with no output in its own run log.
const NO_OUTPUT: &str = "No output yet.";

/// The empty reply when remote agents ran the script on their machines
/// (intent-hq/intent#10372): whose runs exist, where, and how to read one.
/// `None` without machine runs, or when the row cannot be read.
async fn machine_runs_pointer(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    script_id: &str,
) -> Option<String> {
    let row = api
        .script_get(ws.clone(), script_id.to_owned())
        .await
        .ok()?;
    let runs: Vec<(&str, String)> = row
        .get("machineRuns")?
        .as_array()?
        .iter()
        .filter_map(|run| {
            let agent = run["remoteAgentId"].as_str()?;
            let node = run["nodeId"].as_str().unwrap_or("its machine");
            let status = run["runtime"]["status"].as_str().unwrap_or("unknown");
            let exit = run["runtime"]["exitCode"]
                .as_i64()
                .map(|code| format!(", exit code {code}"))
                .unwrap_or_default();
            Some((agent, format!("{agent} on {node} ({status}{exit})")))
        })
        .collect();
    let (first, _) = runs.first()?;
    let listed: Vec<&str> = runs.iter().map(|(_, line)| line.as_str()).collect();
    // JSON strings are valid JS string literals, whatever the ids contain.
    let quote = |text: &str| Value::String(text.to_owned()).to_string();
    Some(format!(
        "No output yet on this backend. Remote agents ran this script on their machines: {}. \
         Read one with ws.script.output({}, maxLines, {{ remoteAgentId: {} }}).",
        listed.join("; "),
        quote(script_id),
        quote(first),
    ))
}

/// Agents get plain text: scripts run with `FORCE_COLOR=1`, so their raw
/// output (which the app replays in a terminal) carries ANSI escapes and
/// carriage-return redraws.
fn plain_text(value: Value) -> Value {
    match value {
        Value::String(text) => Value::String(intent_core::ansi::clean_terminal_text(&text)),
        Value::Array(items) => Value::Array(items.into_iter().map(plain_text).collect()),
        Value::Object(map) => {
            Value::Object(map.into_iter().map(|(k, v)| (k, plain_text(v))).collect())
        }
        other => other,
    }
}

async fn status(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let script_id = req_str(args, "scriptId").map_err(|_| "scriptId is required".to_string())?;
    if names_remote_agent(args) {
        return api
            .script_machine_run(ws.clone(), "status".into(), args.clone())
            .await
            .map_err(map_err);
    }
    api.script_status(ws.clone(), script_id)
        .await
        .map_err(map_err)
}

async fn run(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    budget: Duration,
    caller: Option<&AgentId>,
    secrets: bool,
    args: &Value,
) -> Result<Value, String> {
    let script_id = req_str(args, "scriptId").map_err(|_| "scriptId is required".to_string())?;
    let max_lines = opt_i64(args, "maxLines");
    let ceiling = run_timeout_ceiling_secs(budget);
    // `timeoutSeconds` with the `timeout` alias (reference parity). An
    // omitted or non-positive timeout defaults to the ceiling: `None` and
    // non-positive values both make the service layer wait unbounded, so the
    // `timedOut` envelope would never be reachable within the budget.
    let timeout_seconds = match opt_i64(args, "timeoutSeconds").or_else(|| opt_i64(args, "timeout"))
    {
        Some(requested) if requested > ceiling => {
            return Err(format!(
                "ws.script.run: timeoutSeconds {requested} exceeds what one workspace_api call \
                 can wait for (ceiling {ceiling}s, budget {}s). Start the script with \
                 ws.script.start(scriptId), carry its nonempty runId into ws.script.monitor with required ttlMs, \
                 and inspect the result. Wait only on success. Handle run-finished immediately; attribute ws.script.output \
                 only when status-before/output/status-after preserve that runId, otherwise unavailable. \
                 Follow already-monitored owner instructions; never silently rearm.",
                budget.as_secs()
            ));
        }
        Some(requested) if requested > 0 => Some(requested),
        _ => Some(ceiling),
    };
    if let Some(secret_env) = args.get("secretEnv").filter(|spec| !spec.is_null()) {
        let Some(caller) = caller.filter(|_| secrets) else {
            return Err(format!(
                "script: secretEnv is unavailable — {}",
                super::secret::SECRET_REQUESTS_UNAVAILABLE
            ));
        };
        return api
            .agent_script_run(
                ws.clone(),
                caller.clone(),
                script_id,
                max_lines,
                timeout_seconds,
                secret_env.clone(),
            )
            .await
            .map(plain_text)
            .map_err(map_err);
    }
    api.script_run(ws.clone(), script_id, max_lines, timeout_seconds)
        .await
        .map(plain_text)
        .map_err(map_err)
}

fn type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_timeout_ceiling_is_budget_minus_margin_floored_at_one() {
        assert_eq!(run_timeout_ceiling_secs(Duration::from_secs(30)), 25);
        assert_eq!(run_timeout_ceiling_secs(Duration::from_millis(30_900)), 25);
        assert_eq!(run_timeout_ceiling_secs(Duration::from_secs(120)), 115);
        assert_eq!(run_timeout_ceiling_secs(Duration::from_secs(6)), 1);
        assert_eq!(run_timeout_ceiling_secs(Duration::from_secs(3)), 1);
        assert_eq!(run_timeout_ceiling_secs(Duration::from_millis(250)), 1);
    }

    struct NoApi;
    impl WorkspaceApi for NoApi {}

    const COLORED: &str = "\u{1b}[32m✓\u{1b}[39m ok\r\nProgress 10%\rProgress 100%\r\n";

    struct ColoredOutputApi;
    impl WorkspaceApi for ColoredOutputApi {
        fn script_output(
            &self,
            _: WorkspaceId,
            _: String,
            _: Option<i64>,
            _: Option<bool>,
            _: Option<String>,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Value>> {
            Box::pin(async { Ok(Value::String(COLORED.to_string())) })
        }

        fn script_run(
            &self,
            _: WorkspaceId,
            _: String,
            _: Option<i64>,
            _: Option<i64>,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Value>> {
            Box::pin(async { Ok(serde_json::json!({ "exitCode": 0, "output": COLORED })) })
        }
    }

    /// Saved scripts run with `FORCE_COLOR=1`; agents read plain text while
    /// the app's `script.output` replay keeps the raw bytes.
    #[tokio::test]
    async fn output_and_run_return_plain_text_to_agents() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(ColoredOutputApi);
        let ws = WorkspaceId::from("ws");
        let args = serde_json::json!({ "scriptId": "s" });
        assert_eq!(
            output(&api, &ws, &args).await.unwrap(),
            serde_json::json!("✓ ok\nProgress 100%\n")
        );
        assert_eq!(
            run(&api, &ws, Duration::from_secs(30), None, false, &args)
                .await
                .unwrap(),
            serde_json::json!({ "exitCode": 0, "output": "✓ ok\nProgress 100%\n" })
        );
    }

    /// A script whose backend run log is empty, with `machine_runs` as its
    /// row's `machineRuns`; records each `script_machine_run` call.
    struct MachineRunsApi {
        machine_runs: Value,
        calls: std::sync::Mutex<Vec<(String, Value)>>,
    }

    impl MachineRunsApi {
        fn new(machine_runs: Value) -> Arc<Self> {
            Arc::new(Self {
                machine_runs,
                calls: std::sync::Mutex::default(),
            })
        }
    }

    impl WorkspaceApi for MachineRunsApi {
        fn script_output(
            &self,
            _: WorkspaceId,
            _: String,
            _: Option<i64>,
            _: Option<bool>,
            _: Option<String>,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Value>> {
            Box::pin(async { Ok(Value::String("No output yet.".to_string())) })
        }

        fn script_get(
            &self,
            _: WorkspaceId,
            script_id: String,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Value>> {
            let mut row = serde_json::json!({ "id": script_id, "name": "mac-setup" });
            if !self.machine_runs.is_null() {
                row["machineRuns"] = self.machine_runs.clone();
            }
            Box::pin(async move { Ok(row) })
        }

        fn script_machine_run(
            &self,
            _: WorkspaceId,
            method: String,
            params: Value,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Value>> {
            self.calls.lock().unwrap().push((method.clone(), params));
            Box::pin(async move {
                Ok(match method.as_str() {
                    "output" => Value::String(COLORED.to_string()),
                    _ => serde_json::json!({ "status": "exited", "exitCode": 1 }),
                })
            })
        }
    }

    /// intent-hq/intent#10372: a parent on the backend could not read its
    /// remote sub-agent's script output. With `remoteAgentId`, output and
    /// status read that agent's machine run, as the app's `script.*` do.
    #[tokio::test]
    async fn remote_agent_id_reads_that_agents_machine_run() {
        let fake = MachineRunsApi::new(Value::Null);
        let api: Arc<dyn WorkspaceApi> = fake.clone();
        let ws = WorkspaceId::from("ws");
        let args =
            serde_json::json!({ "scriptId": "s", "maxLines": 50, "remoteAgentId": "agent-x" });
        assert_eq!(
            output(&api, &ws, &args).await.unwrap(),
            serde_json::json!("✓ ok\nProgress 100%\n")
        );
        assert_eq!(
            status(&api, &ws, &args).await.unwrap(),
            serde_json::json!({ "status": "exited", "exitCode": 1 })
        );
        let calls = fake.calls.lock().unwrap().clone();
        assert_eq!(
            calls,
            vec![
                ("output".to_string(), args.clone()),
                ("status".to_string(), args)
            ]
        );
    }

    /// The backend never ran the script, but remote agents did: the empty
    /// reply says so and how to read their runs, instead of a bare
    /// "No output yet." that reads as a script that printed nothing.
    #[tokio::test]
    async fn empty_output_points_at_the_scripts_machine_runs() {
        let api: Arc<dyn WorkspaceApi> = MachineRunsApi::new(serde_json::json!([{
            "remoteAgentId": "agent-x",
            "nodeId": "mac-studio",
            "runtime": { "status": "exited", "exitCode": 1, "restartCount": 0 },
        }]));
        let ws = WorkspaceId::from("ws");
        let reply = output(&api, &ws, &serde_json::json!({ "scriptId": "s" }))
            .await
            .unwrap();
        let text = reply.as_str().unwrap();
        assert!(text.starts_with("No output yet on this backend."), "{text}");
        assert!(text.contains("agent-x"), "{text}");
        assert!(text.contains("mac-studio"), "{text}");
        assert!(text.contains("exit code 1"), "{text}");
        assert!(text.contains("{ remoteAgentId: \"agent-x\" }"), "{text}");
    }

    #[tokio::test]
    async fn empty_output_without_machine_runs_stays_no_output_yet() {
        let api: Arc<dyn WorkspaceApi> = MachineRunsApi::new(Value::Null);
        let reply = output(
            &api,
            &WorkspaceId::from("ws"),
            &serde_json::json!({ "scriptId": "s" }),
        )
        .await
        .unwrap();
        assert_eq!(reply, serde_json::json!("No output yet."));
    }

    /// `remoteAuthor` is set by the backend only: a local agent supplying
    /// it is refused with the documented code before anything is saved.
    #[tokio::test]
    async fn create_refuses_a_remote_author_param() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(NoApi);
        let error = create(
            &api,
            &WorkspaceId::from("ws"),
            &serde_json::json!({
                "name": "n", "command": "true", "mode": "command",
                "remoteAuthor": { "agentId": "a", "nodeId": "n" },
            }),
        )
        .await
        .unwrap_err();
        assert!(
            error.starts_with("remote-script-author-readonly: "),
            "{error}"
        );
    }
}
