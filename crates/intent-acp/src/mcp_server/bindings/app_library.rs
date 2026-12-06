//! `ws.appLibrary.*` bindings — install Intent apps (PROTOCOL §5.60, Labs).
//!
//! An agent writes an app bundle into its workspace from a vendored template
//! with `ws.appLibrary.scaffold` (no router call: the files come from
//! [`crate::intent_app_kit`] and land through
//! [`WorkspaceApi::file_create_bytes`] as the agent), installs it into the
//! daemon's app library with `ws.appLibrary.install`, and reads the library
//! with `list` / `get`. Those three run the router `app.*` method through
//! [`WorkspaceApi::app_call`] as the calling agent (`Caller::Agent`), bound
//! to the caller's own workspace: the binding sets `workspaceId` itself and
//! refuses one from the caller.
//!
//! Only these three library methods are bound. An agent can never approve
//! an app, open an app session or call the app-principal methods: none has
//! a binding, and the service refuses `app.approve` / `app.session.open`
//! from an agent (`forbidden` / `user-only`) on every other path too.
//!
//! The namespace is `appLibrary`, not `app`: `ws.app.*` is the Assistant
//! workspace's own namespace (`bindings/app/`).

use std::sync::Arc;

use intent_core::{AgentId, WorkspaceApi, WorkspaceId};
use serde_json::{json, Map, Value};

use super::{map_err, opt_str, opt_strict_bool, req_str};
use crate::intent_app_kit;

pub(crate) const PRELUDE: &str = r"
    globalThis.ws = globalThis.ws || {};
    ws.appLibrary = {
        install: (pathOrOpts, opts) => host({
            method: 'appLibrary.install',
            args: typeof pathOrOpts === 'string'
                ? { ...(opts || {}), path: pathOrOpts }
                : (pathOrOpts || {}),
        }),
        scaffold: (opts) => host({ method: 'appLibrary.scaffold', args: opts || {} }),
        list: () => host({ method: 'appLibrary.list', args: {} }),
        get: (appId) => host({ method: 'appLibrary.get', args: { appId } }),
    };
";

/// The `ws.appLibrary` doc lines, verbatim in both static tool descriptions
/// (`tools::WORKSPACE_API_DESCRIPTION*`; a test holds them equal), so the
/// capability map, the `Namespaces` index and `ws.help("appLibrary")` list
/// the namespace on every bridge that installs it. Every line says Labs.
#[cfg(test)]
pub(crate) const HELP: &str = "  ws.appLibrary.scaffold({ path, id, name, template? }) → { ok, path, template, files, nextStep }  // Labs: write a new app bundle from a bundled template. `template` is `quick-call` (default; level 2, model calls) or `repo-glance` (level 3, folder picker and `git`). `path` is the new bundle folder relative to the workspace root and must be missing or empty; `id` and `name` go into its `intent-app.json`. To build a bundle, read the intent-app skill (https://github.com/intent-hq/intent-apps/blob/main/skill/SKILL.md). Errors: `invalid-manifest` (bad `id` or `name`), `unknown-template`, `path-not-empty`.
  ws.appLibrary.install(path | { path, replace?, dryRun? }) → { app, replaced, approvalReset, dryRun, nextStep }  // Labs: install an app bundle into the app library. `path` is the bundle folder (it holds `intent-app.json`) relative to the workspace root; `dryRun: true` only validates. An installed id needs `replace: true`, and a new bundle hash resets the approval. `app` is `{ id, name, version, description, entry, bundleHash, fileCount, sizeBytes, permissions, risk, approval, open }`.
    The user approves each bundle hash in the app library. Agents cannot approve or open apps, so tell the user `nextStep`. Errors start with the contract code: `invalid-manifest` (with the JSON pointer `field`), `invalid-bundle`, `path-not-found`, `app-exists`. A level 3 manifest lists `permissions.scopes` for each of `network`, `exec`, `fsRead` / `fsWrite` (`fs`) and `secrets`; the user can narrow each scope at approval, and `app.risk` shows what the approval dialog flags as critical.
  ws.appLibrary.list() → { apps }  // Labs. Installed apps as `install` summary rows, sorted by name.
  ws.appLibrary.get(appId) → { app }  // Labs. One installed app with every field (window, source, publisher, signature); an unknown id fails with `app-not-found`.";

/// The `App` keys an install or list row carries: the manifest summary,
/// the bundle hash and the approval. `get` returns the whole `App`.
const SUMMARY_KEYS: &[&str] = &[
    "id",
    "name",
    "version",
    "description",
    "entry",
    "bundleHash",
    "fileCount",
    "sizeBytes",
    "permissions",
    "risk",
    "approval",
    "open",
];

/// What the agent tells the user after an install that needs approval.
const APPROVAL_NEEDED: &str = "The user must approve this version in the Intent app library before it can open. Agents cannot approve apps: ask the user.";

/// What a same-hash replace of an approved app means.
const STILL_APPROVED: &str =
    "This bundle hash is already approved; the user can open the app from the app library.";

/// What a dry run means.
const DRY_RUN_NOTE: &str =
    "Dry run: the bundle is valid and nothing was installed. Call again without dryRun to install.";

pub(crate) async fn dispatch(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
    method: &str,
    args: &Value,
) -> Result<Value, String> {
    match method {
        "scaffold" => scaffold(api, ws, caller_agent_id, args).await,
        "install" => install(api, ws, args).await,
        "list" => list(api).await,
        "get" => get(api, args).await,
        other => Err(format!("host: unknown method `appLibrary.{other}`")),
    }
}

/// What the agent does after a scaffold.
fn scaffold_next_step(path: &str) -> String {
    format!(
        "Edit the app in {path} (keep intent-sdk/ as is), then validate with ws.appLibrary.install({{ path: {}, dryRun: true }}) and install without dryRun.",
        Value::from(path)
    )
}

async fn scaffold(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    if let Some(key) = args.as_object().and_then(|obj| {
        obj.keys()
            .find(|k| !matches!(k.as_str(), "path" | "id" | "name" | "template"))
    }) {
        return Err(format!(
            "invalid params: unknown key `{key}` (expected path, id, name, template?)"
        ));
    }
    let path = req_str(args, "path")?;
    let path = path.trim_end_matches('/');
    if path.trim().is_empty() || path == "." {
        return Err(
            "invalid params: `path` must name a new bundle folder, for example apps/<id>"
                .to_owned(),
        );
    }
    let id = req_str(args, "id")?;
    let name = req_str(args, "name")?;
    let template = opt_str(args, "template");
    let files =
        intent_app_kit::scaffold(template.as_deref(), &id, &name).map_err(|e| e.to_string())?;
    let caller = caller_agent_id.cloned();
    // A folder with files is refused up front with a clear message. A
    // listing that fails (a missing folder, or one that cannot be read) is
    // no proof of absence, so the guarantee is the write itself:
    // `file_create_bytes` creates new files only and refuses an existing one.
    if let Ok(Value::Array(entries)) = api
        .file_list(ws.clone(), path.to_owned(), caller.clone())
        .await
    {
        if !entries.is_empty() {
            return Err(format!(
                "path-not-empty: {path} already has files; pick a new folder or edit the bundle there"
            ));
        }
    }
    let mut written = Vec::with_capacity(files.len());
    for (rel, bytes) in files {
        let file = format!("{path}/{rel}");
        match api
            .file_create_bytes(ws.clone(), file.clone(), bytes, caller.clone())
            .await
        {
            Ok(_) => written.push(rel),
            Err(intent_core::Error::InvalidParams(message))
                if message.starts_with("file-exists:") =>
            {
                return Err(format!(
                    "path-not-empty: {file} already exists and was left as it was; pick a new folder. Files written before it: {}",
                    Value::from(written)
                ));
            }
            Err(e) => return Err(map_err(e)),
        }
    }
    Ok(json!({
        "ok": true,
        "path": path,
        "template": template.as_deref().unwrap_or(intent_app_kit::TEMPLATES[0]),
        "files": written,
        "nextStep": scaffold_next_step(path),
    }))
}

async fn install(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let params = install_params(ws, args)?;
    let reply = api
        .app_call("app.install".to_owned(), params)
        .await
        .map_err(app_err)?;
    Ok(install_result(&reply))
}

/// The `app.install` params: the caller's workspace, `path` and the two
/// strict booleans. Any other key is refused, so a typo never installs with
/// a default the caller did not mean.
fn install_params(ws: &WorkspaceId, args: &Value) -> Result<Map<String, Value>, String> {
    if let Some(obj) = args.as_object() {
        if obj.contains_key("workspaceId") {
            return Err(
                "invalid params: `workspaceId` is not accepted; ws.appLibrary.install installs from your own workspace"
                    .to_owned(),
            );
        }
        if let Some(key) = obj
            .keys()
            .find(|k| !matches!(k.as_str(), "path" | "replace" | "dryRun"))
        {
            return Err(format!(
                "invalid params: unknown key `{key}` (expected path, replace?, dryRun?)"
            ));
        }
    }
    let path = req_str(args, "path")?;
    let mut params = Map::new();
    params.insert("workspaceId".into(), json!(ws.as_str()));
    params.insert("path".into(), json!(path));
    for key in ["replace", "dryRun"] {
        if let Some(v) = opt_strict_bool(args, key)? {
            params.insert(key.into(), json!(v));
        }
    }
    Ok(params)
}

fn install_result(reply: &Value) -> Value {
    let app = reply.get("app").unwrap_or(&Value::Null);
    let dry_run = reply.get("dryRun").and_then(Value::as_bool) == Some(true);
    let approved = app
        .pointer("/approval/status")
        .and_then(Value::as_str)
        .is_some_and(|s| s == "approved");
    let next_step = if dry_run {
        DRY_RUN_NOTE
    } else if approved {
        STILL_APPROVED
    } else {
        APPROVAL_NEEDED
    };
    json!({
        "app": summary(app),
        "replaced": reply.get("replaced").cloned().unwrap_or(json!(false)),
        "approvalReset": reply.get("approvalReset").cloned().unwrap_or(json!(false)),
        "dryRun": dry_run,
        "nextStep": next_step,
    })
}

async fn list(api: &Arc<dyn WorkspaceApi>) -> Result<Value, String> {
    let reply = api
        .app_call("app.list".to_owned(), Map::new())
        .await
        .map_err(app_err)?;
    let apps: Vec<Value> = reply
        .get("apps")
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .map(summary)
        .collect();
    Ok(json!({ "apps": apps }))
}

async fn get(api: &Arc<dyn WorkspaceApi>, args: &Value) -> Result<Value, String> {
    let app_id = req_str(args, "appId")?;
    let mut params = Map::new();
    params.insert("appId".into(), json!(app_id));
    api.app_call("app.get".to_owned(), params)
        .await
        .map_err(app_err)
}

/// Project an `App` to [`SUMMARY_KEYS`], in that order.
fn summary(app: &Value) -> Value {
    let mut out = Map::new();
    for key in SUMMARY_KEYS {
        if let Some(v) = app.get(*key) {
            out.insert((*key).to_owned(), v.clone());
        }
    }
    Value::Object(out)
}

/// Render an `app.*` refusal with its contract code first
/// (`invalid-manifest: invalid manifest: … {"field":"/name"}`), so an agent
/// can act on it; `detail` is already in the message and is left out.
// By-value so it slots point-free into `map_err(app_err)`.
#[expect(clippy::needless_pass_by_value)]
fn app_err(e: intent_core::Error) -> String {
    let intent_core::Error::App(app) = &e else {
        return e.to_string();
    };
    let code = app.data_code();
    let extra: Map<String, Value> = app
        .data
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(k, v)| !matches!(k.as_str(), "code" | "detail") && !v.is_null())
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let head = if code.is_empty() {
        app.message.clone()
    } else {
        format!("{code}: {}", app.message)
    };
    if extra.is_empty() {
        head
    } else {
        format!("{head} {}", Value::Object(extra))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_core::apps::AppError;

    fn ws() -> WorkspaceId {
        WorkspaceId::from_string("ws-1".to_owned())
    }

    #[test]
    fn help_names_every_bound_method() {
        for method in ["scaffold", "install", "list", "get"] {
            assert!(
                HELP.contains(&format!("  ws.appLibrary.{method}(")),
                "{method}"
            );
            assert!(PRELUDE.contains(&format!("{method}: (")), "{method}");
        }
        assert!(!HELP.contains("approve("), "agents get no approve binding");
    }

    #[test]
    fn install_binds_the_callers_workspace() {
        let p = install_params(&ws(), &json!({ "path": "apps/x", "dryRun": true })).unwrap();
        assert_eq!(
            Value::Object(p),
            json!({ "workspaceId": "ws-1", "path": "apps/x", "dryRun": true })
        );
    }

    #[test]
    fn install_refuses_another_workspace_and_unknown_keys() {
        let err =
            install_params(&ws(), &json!({ "path": "x", "workspaceId": "ws-2" })).unwrap_err();
        assert!(err.contains("`workspaceId` is not accepted"), "{err}");
        let err = install_params(&ws(), &json!({ "path": "x", "dryrun": true })).unwrap_err();
        assert!(err.contains("unknown key `dryrun`"), "{err}");
        let err = install_params(&ws(), &json!({ "path": "x", "replace": "yes" })).unwrap_err();
        assert!(err.contains("`replace` must be a boolean"), "{err}");
        let err = install_params(&ws(), &json!({})).unwrap_err();
        assert_eq!(err, "path is required");
    }

    #[test]
    fn install_result_says_what_the_user_must_do() {
        let app = json!({
            "id": "a", "name": "A", "version": "1.0.0", "description": null,
            "entry": "index.html", "bundleHash": "sha256:00", "fileCount": 2,
            "sizeBytes": 10, "permissions": { "level": 1, "features": [] },
            "approval": { "status": "pending" }, "open": false,
            "publisher": null, "signature": null, "icon": null,
        });
        let out = install_result(
            &json!({ "app": app, "replaced": false, "approvalReset": false, "dryRun": false }),
        );
        assert_eq!(out["nextStep"], APPROVAL_NEEDED);
        assert_eq!(out["app"]["bundleHash"], "sha256:00");
        assert!(out["app"].get("publisher").is_none());
        let dry = install_result(&json!({ "app": app, "dryRun": true }));
        assert_eq!(dry["nextStep"], DRY_RUN_NOTE);
        let mut approved = app.clone();
        approved["approval"]["status"] = json!("approved");
        let kept = install_result(&json!({ "app": approved, "replaced": true, "dryRun": false }));
        assert_eq!(kept["nextStep"], STILL_APPROVED);
    }

    #[test]
    fn refusals_lead_with_the_contract_code() {
        let e = AppError::params(
            "invalid-manifest",
            "invalid manifest: name is required",
            json!({ "detail": "name is required", "field": "/name" }),
        )
        .into_error();
        assert_eq!(
            app_err(e),
            r#"invalid-manifest: invalid manifest: name is required {"field":"/name"}"#
        );
        let e = AppError::params(
            "invalid-bundle",
            "invalid bundle: too many files",
            json!({ "detail": "too many files", "path": null }),
        )
        .into_error();
        assert_eq!(app_err(e), "invalid-bundle: invalid bundle: too many files");
    }

    /// Records `file_create_bytes`; `file_list` answers `listing` (or fails
    /// like a missing or unreadable folder); a path in `existing` fails to
    /// create like an existing file.
    /// One recorded write: path, bytes, caller.
    type Written = (String, Vec<u8>, Option<AgentId>);

    #[derive(Default)]
    struct FilesApi {
        listing: Option<Value>,
        existing: Vec<String>,
        written: std::sync::Mutex<Vec<Written>>,
    }

    impl WorkspaceApi for FilesApi {
        fn file_list(
            &self,
            _workspace_id: WorkspaceId,
            _path: String,
            _caller_agent_id: Option<AgentId>,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Value>> {
            let listing = self.listing.clone();
            Box::pin(async move {
                listing.ok_or_else(|| intent_core::Error::NotFound("missing".to_owned()))
            })
        }

        fn file_create_bytes(
            &self,
            _workspace_id: WorkspaceId,
            path: String,
            content: Vec<u8>,
            caller_agent_id: Option<AgentId>,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Value>> {
            if self.existing.contains(&path) {
                return Box::pin(async move {
                    Err(intent_core::Error::InvalidParams(format!(
                        "file-exists: {path} already exists"
                    )))
                });
            }
            self.written
                .lock()
                .unwrap()
                .push((path, content, caller_agent_id));
            Box::pin(async { Ok(json!({ "ok": true })) })
        }
    }

    #[tokio::test]
    async fn scaffold_writes_a_template_bundle_as_the_agent() {
        let fake = Arc::new(FilesApi::default());
        let api: Arc<dyn WorkspaceApi> = fake.clone();
        let agent = AgentId::from_string("agent-1".to_owned());
        let args = json!({ "path": "apps/focus/", "id": "focus", "name": "Focus", "template": "repo-glance" });
        let out = dispatch(&api, &ws(), Some(&agent), "scaffold", &args)
            .await
            .unwrap();
        assert_eq!(out["path"], "apps/focus");
        assert_eq!(out["template"], "repo-glance");
        assert!(
            out["nextStep"].as_str().unwrap().contains("dryRun: true"),
            "{out}"
        );
        let written = fake.written.lock().unwrap();
        assert_eq!(written.len(), out["files"].as_array().unwrap().len());
        assert!(written
            .iter()
            .all(|(_, _, caller)| caller.as_ref() == Some(&agent)));
        let manifest = written
            .iter()
            .find(|(path, _, _)| path == "apps/focus/intent-app.json")
            .unwrap();
        let manifest: Value = serde_json::from_slice(&manifest.1).unwrap();
        assert_eq!(
            (manifest["id"].as_str(), manifest["name"].as_str()),
            (Some("focus"), Some("Focus"))
        );
        assert!(written
            .iter()
            .any(|(path, _, _)| path == "apps/focus/icon.png"));
        assert!(written
            .iter()
            .any(|(path, _, _)| path == "apps/focus/intent-sdk/index.js"));
    }

    #[tokio::test]
    async fn scaffold_refuses_a_folder_with_files_and_bad_params() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(FilesApi {
            listing: Some(json!([{ "name": "index.html", "type": "file" }])),
            ..FilesApi::default()
        });
        let args = json!({ "path": "apps/x", "id": "xyz", "name": "X" });
        let err = dispatch(&api, &ws(), None, "scaffold", &args)
            .await
            .unwrap_err();
        assert!(err.starts_with("path-not-empty:"), "{err}");

        let api: Arc<dyn WorkspaceApi> = Arc::new(FilesApi::default());
        for (args, want) in [
            (
                json!({ "path": "apps/x", "id": "xyz", "name": "X", "force": true }),
                "invalid params: unknown key `force`",
            ),
            (
                json!({ "path": ".", "id": "xyz", "name": "X" }),
                "invalid params: `path`",
            ),
            (json!({ "path": "apps/x", "name": "X" }), "id is required"),
            (
                json!({ "path": "apps/x", "id": "X", "name": "X" }),
                "invalid-manifest:",
            ),
            (
                json!({ "path": "apps/x", "id": "xyz", "name": "X", "template": "nope" }),
                "unknown-template:",
            ),
        ] {
            let err = dispatch(&api, &ws(), None, "scaffold", &args)
                .await
                .unwrap_err();
            assert!(err.starts_with(want), "{args}: {err}");
        }
    }

    /// A folder that cannot be listed is not treated as empty-and-safe: the
    /// first existing file stops the scaffold with nothing overwritten.
    #[tokio::test]
    async fn scaffold_never_overwrites_when_the_folder_cannot_be_listed() {
        let fake = Arc::new(FilesApi {
            existing: vec!["apps/x/index.html".to_owned()],
            ..FilesApi::default()
        });
        let api: Arc<dyn WorkspaceApi> = fake.clone();
        let args = json!({ "path": "apps/x", "id": "xyz", "name": "X" });
        let err = dispatch(&api, &ws(), None, "scaffold", &args)
            .await
            .unwrap_err();
        assert!(
            err.starts_with("path-not-empty: apps/x/index.html already exists"),
            "{err}"
        );
        assert!(fake
            .written
            .lock()
            .unwrap()
            .iter()
            .all(|(path, _, _)| path != "apps/x/index.html"));
    }
}
