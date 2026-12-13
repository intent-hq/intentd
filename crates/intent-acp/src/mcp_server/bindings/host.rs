//! `ws.host.*` bindings.
//!
//! `host.exec` exposes the daemon's one-shot exec primitive (PROTOCOL §5.14)
//! to agent JavaScript with the wire `host.exec` semantics: argv-only (no
//! shell interpolation), optional `timeoutMs` that reaps the whole process
//! group, workspace-cwd containment, and secret-safe env (values never logged
//! or echoed). The binding forwards the raw args object to
//! [`WorkspaceApi::host_exec`]; the concrete impl pins the containment root to
//! the calling workspace and delegates to `intent-services::host_exec::run`.

use std::sync::Arc;
use std::time::Duration;

use intent_core::{AgentId, WorkspaceApi, WorkspaceId};
use serde_json::Value;

use super::{map_err, EvalBudget};

/// Held back from the calling eval's remaining budget when bounding a
/// `ws.host.exec` command's `timeoutMs`, so post-timeout process-group reap,
/// pipe drain, and reply delivery finish before the eval timer fires
/// (exceeding `host_exec`'s bounded cleanup tail and matching
/// `home_routing::EXEC_REPLY_MARGIN`). Capped at half the remaining budget so
/// a compressed test budget still leaves room for fast commands to run.
const EXEC_TIMEOUT_RESERVE: Duration = Duration::from_secs(10);

/// Maximum `timeoutMs` a `ws.host.exec` call may run for given `remaining`
/// wall-clock time left in the enclosing eval.
fn exec_timeout_ceiling_ms(remaining: Duration) -> u64 {
    let reserve = EXEC_TIMEOUT_RESERVE.min(remaining / 2);
    let ceiling = remaining.saturating_sub(reserve);
    u64::try_from(ceiling.as_millis()).unwrap_or(u64::MAX)
}

/// Clamp an explicit `timeoutMs` or supply the remaining-budget ceiling so a
/// slow command returns `timedOut: true` before the enclosing eval budget
/// expires. Non-`u64` values (negative numbers, strings) are left untouched so
/// `host_exec::parse_args` still surfaces its invalid-parameter error.
fn bound_timeout(args: &mut Value, eval_budget: EvalBudget) {
    let Some(fields) = args.as_object_mut() else {
        return;
    };
    let ceiling = exec_timeout_ceiling_ms(eval_budget.remaining());
    match fields.get("timeoutMs") {
        None | Some(Value::Null) => {
            fields.insert("timeoutMs".to_string(), Value::from(ceiling));
        }
        Some(v) => {
            if let Some(requested) = v.as_u64() {
                if requested > ceiling {
                    fields.insert("timeoutMs".to_string(), Value::from(ceiling));
                }
            }
        }
    }
}

pub(crate) const PRELUDE: &str = r"
    globalThis.ws = globalThis.ws || {};
    ws.host = {
        exec: (opts) => host({ method: 'host.exec', args: opts || {} }),
    };
";

/// `secrets` is whether agent secret requests are effective for this caller
/// (see [`super::secret_requests_effective`]); only then does `secretEnv`
/// reach the agent-scoped exec, which resolves it from the caller's own
/// memory-held secrets (PROTOCOL §5.56).
pub(crate) async fn dispatch(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    secrets: bool,
    eval_budget: EvalBudget,
    method: &str,
    args: &Value,
) -> Result<Value, String> {
    match method {
        "exec" => exec(api, ws, caller, secrets, eval_budget, args).await,
        other => Err(format!("host: unknown method `host.{other}`")),
    }
}

async fn exec(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: Option<&AgentId>,
    secrets: bool,
    eval_budget: EvalBudget,
    args: &Value,
) -> Result<Value, String> {
    let mut args = args.clone();
    bound_timeout(&mut args, eval_budget);
    if args.get("secretEnv").is_some_and(|spec| !spec.is_null()) {
        let Some(caller) = caller.filter(|_| secrets) else {
            return Err(format!(
                "host: secretEnv is unavailable — {}",
                super::secret::SECRET_REQUESTS_UNAVAILABLE
            ));
        };
        return api
            .agent_host_exec(ws.clone(), caller.clone(), args)
            .await
            .map_err(map_err);
    }
    // `secretEnv: null` is the same as omitting it: drop the key so the
    // plain exec's parser (which rejects any present `secretEnv`) accepts it.
    if let Some(fields) = args.as_object_mut() {
        fields.remove("secretEnv");
    }
    api.host_exec(ws.clone(), args).await.map_err(map_err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_core::{BoxFuture, Result, Workspace};
    use serde_json::json;
    use std::sync::Mutex;

    fn budget() -> EvalBudget {
        EvalBudget::starting_now(Duration::from_secs(30))
    }

    /// `WorkspaceApi` whose `host_exec` delegates to the real
    /// `intent-services` seam so the tests exercise the wire `host.exec`
    /// semantics (spawn, timeout reap, cwd containment) end-to-end;
    /// `get_workspace` roots the workspace at a temp dir so the containment
    /// guard has a real absolute root to check against. Owning the `TempDir`
    /// guard removes the dir when the test's api drops (monorepo#1302 —
    /// nothing else ever reclaimed these).
    struct FakeApi {
        root: tempfile::TempDir,
    }

    impl WorkspaceApi for FakeApi {
        fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
            let ws = make_workspace(id.as_str(), &self.root.path().to_string_lossy());
            Box::pin(async move { Ok(ws) })
        }

        fn host_exec(
            &self,
            workspace_id: WorkspaceId,
            params: Value,
        ) -> BoxFuture<'_, Result<Value>> {
            Box::pin(async move {
                intent_services::host_exec::run_for_workspace(self, workspace_id, params).await
            })
        }
    }

    fn make_workspace(id: &str, root: &str) -> Workspace {
        Workspace {
            id: WorkspaceId::from_string(id),
            title: "Host".to_string(),
            branch: "main".to_string(),
            created_at: "2026-01-01T00:00:00Z".to_string(),
            updated_at: "2026-01-01T00:00:00Z".to_string(),
            worktree_path: Some(root.to_string()),
            ..Default::default()
        }
    }

    fn api(tag: &str) -> (Arc<dyn WorkspaceApi>, WorkspaceId) {
        let root = tempfile::Builder::new()
            .prefix(&format!("intent-acp-hostexec-{tag}-"))
            .tempdir()
            .unwrap();
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi { root });
        (api, WorkspaceId::from_string("ws-host"))
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn null_secret_env_runs_a_plain_exec() {
        let (api, ws) = api("nullsecret");
        for secrets in [false, true] {
            let r = dispatch(
                &api,
                &ws,
                None,
                secrets,
                budget(),
                "exec",
                &json!({ "command": "echo", "args": ["ok"], "secretEnv": null }),
            )
            .await
            .unwrap();
            assert_eq!(r["exitCode"], json!(0), "{r}");
            assert_eq!(r["stdout"], json!("ok\n"), "{r}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn exec_success_captures_stdout_and_exit_code() {
        let (api, ws) = api("ok");
        let r = dispatch(
            &api,
            &ws,
            None,
            false,
            budget(),
            "exec",
            &json!({ "command": "echo", "args": ["hi"] }),
        )
        .await
        .unwrap();
        assert_eq!(r["stdout"], "hi\n");
        assert_eq!(r["exitCode"], 0);
        assert!(r.get("timedOut").is_none());
    }

    /// Regression for intent-hq/monorepo#3231: an omitted `cwd` must default
    /// to the workspace root, not the daemon's own process cwd — in-hook
    /// `git fetch` calls silently ran from the daemon's cwd and failed.
    #[cfg(unix)]
    #[tokio::test]
    async fn exec_defaults_cwd_to_workspace_root() {
        let (api, ws) = api("default-cwd");
        let root = api
            .get_workspace(ws.clone())
            .await
            .unwrap()
            .worktree_path
            .unwrap();
        let r = dispatch(
            &api,
            &ws,
            None,
            false,
            budget(),
            "exec",
            &json!({ "command": "pwd" }),
        )
        .await
        .unwrap();
        assert_eq!(r["exitCode"], 0);
        let printed = r["stdout"].as_str().unwrap().trim();
        // macOS `/tmp` resolves through a `/private` symlink; accept either.
        let canonical = intent_core::canonicalize(&root)
            .map_or_else(|_| root.clone(), |p| p.to_string_lossy().into_owned());
        assert!(
            printed == root || printed == canonical,
            "pwd must print the workspace root ({root} or {canonical}), got {printed}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn exec_reports_non_zero_exit_code() {
        let (api, ws) = api("exit");
        let r = dispatch(
            &api,
            &ws,
            None,
            false,
            budget(),
            "exec",
            &json!({ "command": "sh", "args": ["-c", "exit 7"] }),
        )
        .await
        .unwrap();
        assert_eq!(r["exitCode"], 7);
        assert!(r.get("timedOut").is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn exec_timeout_reaps_and_flags_timed_out() {
        let (api, ws) = api("timeout");
        let r = dispatch(
            &api,
            &ws,
            None,
            false,
            budget(),
            "exec",
            &json!({ "command": "sleep", "args": ["30"], "timeoutMs": 100 }),
        )
        .await
        .unwrap();
        assert_eq!(r["timedOut"], true);
    }

    #[tokio::test]
    async fn exec_rejects_cwd_outside_workspace() {
        let (api, ws) = api("cwd");
        let err = dispatch(
            &api,
            &ws,
            None,
            false,
            budget(),
            "exec",
            &json!({ "command": "echo", "cwd": "../../outside" }),
        )
        .await
        .unwrap_err();
        assert!(
            err.contains("cwd outside workspace"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn dispatch_rejects_unknown_method() {
        let (api, ws) = api("unknown");
        let err = dispatch(&api, &ws, None, false, budget(), "nope", &json!({}))
            .await
            .unwrap_err();
        assert!(err.contains("unknown method"));
    }

    #[test]
    fn exec_timeout_ceiling_holds_back_reserve_and_scales_for_short_budgets() {
        assert_eq!(exec_timeout_ceiling_ms(Duration::from_secs(60)), 50_000);
        assert_eq!(exec_timeout_ceiling_ms(Duration::from_secs(30)), 20_000);
        assert_eq!(exec_timeout_ceiling_ms(Duration::from_secs(25)), 15_000);
        assert_eq!(exec_timeout_ceiling_ms(Duration::from_secs(20)), 10_000);
        assert_eq!(exec_timeout_ceiling_ms(Duration::from_secs(10)), 5_000);
        assert_eq!(exec_timeout_ceiling_ms(Duration::from_secs(4)), 2_000);
        assert_eq!(exec_timeout_ceiling_ms(Duration::from_millis(500)), 250);
        assert_eq!(exec_timeout_ceiling_ms(Duration::ZERO), 0);
    }

    #[derive(Default)]
    struct SpyApi {
        plain_params: Mutex<Option<Value>>,
        secret_params: Mutex<Option<Value>>,
    }

    impl WorkspaceApi for SpyApi {
        fn host_exec(
            &self,
            _workspace_id: WorkspaceId,
            params: Value,
        ) -> BoxFuture<'_, Result<Value>> {
            *self.plain_params.lock().unwrap() = Some(params);
            Box::pin(async { Ok(json!({ "stdout": "", "stderr": "", "exitCode": 0 })) })
        }

        fn agent_host_exec(
            &self,
            _workspace_id: WorkspaceId,
            _agent_id: AgentId,
            params: Value,
        ) -> BoxFuture<'_, Result<Value>> {
            *self.secret_params.lock().unwrap() = Some(params);
            Box::pin(async { Ok(json!({ "stdout": "", "stderr": "", "exitCode": 0 })) })
        }
    }

    #[tokio::test]
    async fn exec_bounds_timeout_for_plain_and_secret_calls_and_preserves_shorter() {
        let spy = Arc::new(SpyApi::default());
        let api: Arc<dyn WorkspaceApi> = spy.clone();
        let ws = WorkspaceId::from_string("ws-budget");
        let caller = AgentId::from("agent-1");

        // Omitted timeoutMs gets the remaining-budget ceiling.
        dispatch(
            &api,
            &ws,
            Some(&caller),
            true,
            EvalBudget::starting_now(Duration::from_secs(60)),
            "exec",
            &json!({ "command": "echo" }),
        )
        .await
        .unwrap();
        let omitted = spy.plain_params.lock().unwrap().take().unwrap()["timeoutMs"]
            .as_u64()
            .unwrap();
        assert!((45_000..=50_000).contains(&omitted), "omitted={omitted}");

        // Explicit timeoutMs above the ceiling is capped (plain path).
        dispatch(
            &api,
            &ws,
            Some(&caller),
            true,
            EvalBudget::starting_now(Duration::from_secs(30)),
            "exec",
            &json!({ "command": "echo", "timeoutMs": 50_000 }),
        )
        .await
        .unwrap();
        let capped = spy.plain_params.lock().unwrap().take().unwrap()["timeoutMs"]
            .as_u64()
            .unwrap();
        assert!((15_000..=20_000).contains(&capped), "capped={capped}");

        // Explicit shorter timeoutMs is preserved untouched.
        dispatch(
            &api,
            &ws,
            Some(&caller),
            true,
            EvalBudget::starting_now(Duration::from_secs(30)),
            "exec",
            &json!({ "command": "echo", "timeoutMs": 250 }),
        )
        .await
        .unwrap();
        let kept = spy.plain_params.lock().unwrap().take().unwrap()["timeoutMs"]
            .as_u64()
            .unwrap();
        assert_eq!(kept, 250);

        // secretEnv path gets the same ceiling.
        dispatch(
            &api,
            &ws,
            Some(&caller),
            true,
            EvalBudget::starting_now(Duration::from_secs(30)),
            "exec",
            &json!({ "command": "echo", "timeoutMs": 50_000, "secretEnv": ["TOKEN"] }),
        )
        .await
        .unwrap();
        let secret_capped = spy.secret_params.lock().unwrap().take().unwrap()["timeoutMs"]
            .as_u64()
            .unwrap();
        assert!(
            (15_000..=20_000).contains(&secret_capped),
            "secret_capped={secret_capped}"
        );
    }

    #[tokio::test]
    async fn exec_preserves_invalid_timeout_error() {
        let (api, ws) = api("bad-timeout");
        let err = dispatch(
            &api,
            &ws,
            None,
            false,
            budget(),
            "exec",
            &json!({ "command": "echo", "timeoutMs": -5 }),
        )
        .await
        .unwrap_err();
        assert!(err.contains("timeoutMs"), "unexpected error: {err}");
    }
}
