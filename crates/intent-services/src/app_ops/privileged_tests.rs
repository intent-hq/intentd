//! M3 privileged capability service tests (PROTOCOL §5.60 "Privileged
//! capabilities (M3)"): level 3 install and approval, risk
//! acknowledgement, the reset on a new bundle hash, the user-only M3
//! methods, feature checks, the prompt flow, secret redaction and the
//! audit log.

use std::time::Duration;

use intent_core::{with_caller, Caller};
use serde_json::{json, Value};

use super::tests::{agent, code, fx, owner, write_bundle, Fx};

#[expect(
    clippy::needless_pass_by_value,
    reason = "call sites pass json! literals"
)]
fn level3(id: &str, features: &[&str], scopes: Value) -> Value {
    json!({
        "manifestVersion": 1,
        "id": id,
        "name": format!("App {id}"),
        "version": "1.0.0",
        "permissions": { "level": 3, "features": features, "scopes": scopes },
    })
}

async fn install_level3(f: &Fx, rel: &str, features: &[&str], scopes: Value) -> Value {
    write_bundle(&f.root, rel, &level3(rel, features, scopes), &[]);
    f.install(rel, false).await["app"].clone()
}

impl Fx {
    async fn approve_with(
        &self,
        app: &Value,
        features: &[&str],
        extra: Value,
    ) -> intent_core::Result<Value> {
        let mut p = json!({
            "appId": app["id"],
            "bundleHash": app["bundleHash"],
            "level": app["permissions"]["level"],
            "features": features,
        });
        if let (Some(t), Value::Object(e)) = (p.as_object_mut(), extra) {
            t.extend(e);
        }
        self.call_as(owner(), "app.approve", p).await
    }
}

async fn app_call(app: &Caller, f: &Fx, method: &str, p: Value) -> intent_core::Result<Value> {
    with_caller(
        app.clone(),
        f.svc.app_call_op(method, &super::tests::params(&p)),
    )
    .await
}

#[intent_test_macros::daemon_test]
async fn reserved_and_misplaced_features_are_invalid_manifests() {
    let f = fx().await;
    for (i, (level, features)) in [
        (3, vec!["mcp"]),
        (1, vec!["workspaceRead"]),
        (3, vec!["agentTasks"]),
        (2, vec!["network"]),
        (2, vec!["clipboardRead"]),
    ]
    .into_iter()
    .enumerate()
    {
        let rel = format!("bad{i}");
        let mut m = level3(&format!("bad-app-{i}"), &features, json!({}));
        m["permissions"]["level"] = json!(level);
        write_bundle(&f.root, &rel, &m, &[]);
        let e = f
            .call_as(
                owner(),
                "app.install",
                json!({ "workspaceId": f.ws.0, "path": rel }),
            )
            .await
            .unwrap_err();
        assert_eq!(code(&e), "invalid-manifest", "case {i}");
    }
}

#[intent_test_macros::daemon_test]
async fn level_three_installs_and_critical_scopes_need_a_risk_acknowledgement() {
    let f = fx().await;
    let app = install_level3(
        &f,
        "ops-app",
        &["exec", "network"],
        json!({
            "network": { "origins": ["https://api.github.com"] },
            "exec": { "commands": ["*"], "allowShell": true }
        }),
    )
    .await;
    assert_eq!(app["permissions"]["level"], 3);
    assert_eq!(
        app["permissions"]["scopes"]["network"]["methods"],
        json!(["GET", "HEAD"])
    );
    assert_eq!(
        app["risk"],
        json!({ "tier": "critical", "flags": ["exec-any-command", "exec-shell"] })
    );
    assert_eq!(app["approval"]["grantedScopes"], Value::Null);

    let grant = json!({ "grantedScopes": {
        "network": { "origins": ["https://api.github.com"], "methods": ["GET"] },
        "exec": { "commands": ["*"], "allowShell": true }
    } });
    let e = f
        .approve_with(&app, &["exec", "network"], grant.clone())
        .await
        .unwrap_err();
    assert_eq!(code(&e), "risk-not-acknowledged");
    let Error::App(a) = &e else { unreachable!() };
    assert_eq!(a.data["flags"], json!(["exec-any-command", "exec-shell"]));

    let mut acked = grant.clone();
    acked["riskAcknowledged"] = json!(true);
    let approved = f
        .approve_with(&app, &["exec", "network"], acked)
        .await
        .unwrap()["app"]
        .clone();
    assert_eq!(approved["approval"]["status"], "approved");
    assert_eq!(approved["approval"]["level"], 3);
    assert_eq!(
        approved["approval"]["executionPolicy"],
        json!({ "exec": "prompt-each-time" })
    );

    // Narrowed to no shell, the grant has no critical flag left: no
    // acknowledgement needed, and the default policy is auto... unless the
    // grant still has any-command.
    let narrow = json!({ "grantedScopes": {
        "network": { "origins": ["https://api.github.com"], "methods": ["GET"] },
        "exec": { "commands": ["*"] }
    } });
    assert_eq!(
        code(
            &f.approve_with(&app, &["exec", "network"], narrow)
                .await
                .unwrap_err()
        ),
        "risk-not-acknowledged"
    );
    // Declining exec drops its scope too; a leftover scope is invalid.
    let only_net = json!({ "grantedScopes": { "network": { "origins": ["https://api.github.com"], "methods": ["GET"] } } });
    let ok = f.approve_with(&app, &["network"], only_net).await.unwrap()["app"].clone();
    assert_eq!(ok["approval"]["executionPolicy"], Value::Null);
    let e = f.approve_with(&app, &["network"], grant).await.unwrap_err();
    assert_eq!(code(&e), "invalid-params");
    // A granted feature without its scope.
    assert_eq!(
        code(
            &f.approve_with(&app, &["network"], json!({}))
                .await
                .unwrap_err()
        ),
        "invalid-params"
    );
}

use intent_core::Error;

fn secrets_manifest() -> Value {
    json!({
        "network": { "origins": ["https://api.github.com"] },
        "exec": { "commands": ["sh"] },
        "fs": { "read": ["$USER_PICK"] },
        "secrets": { "names": ["TOKEN", "OTHER"] }
    })
}

fn secrets_grant() -> Value {
    json!({ "grantedScopes": {
        "network": { "origins": ["https://api.github.com"], "methods": ["GET"] },
        "exec": { "commands": ["sh"] },
        "secrets": { "names": ["TOKEN", "OTHER"] }
    } })
}

const ALL: &[&str] = &["exec", "network", "secrets"];

#[intent_test_macros::daemon_test]
async fn a_new_bundle_hash_clears_grants_secrets_and_path_grants() {
    let f = fx().await;
    let app = install_level3(&f, "sec-app", &["exec", "network", "secrets"], {
        let mut m = secrets_manifest();
        m.as_object_mut().unwrap().remove("fs");
        m
    })
    .await;
    f.approve_with(&app, ALL, secrets_grant()).await.unwrap();
    f.call(
        "app.secrets.provide",
        json!({ "appId": "sec-app", "name": "TOKEN", "value": "hunter2" }),
    )
    .await;
    let got = f.call("app.get", json!({ "appId": "sec-app" })).await["app"].clone();
    assert_eq!(
        got["secrets"],
        json!([
            { "name": "TOKEN", "provided": true, "persisted": false, "requestId": null },
            { "name": "OTHER", "provided": false, "persisted": false, "requestId": null }
        ])
    );
    assert!(
        !got.to_string().contains("hunter2"),
        "a value never appears in a result"
    );
    let (_caller, mut ended) = f.open_app("sec-app").await;

    // Edit a hashed file and replace.
    std::fs::write(f.root.join("sec-app/index.html"), "<h1>v2</h1>").unwrap();
    let r = f.install("sec-app", true).await;
    assert_eq!(r["approvalReset"], true);
    assert_eq!(r["app"]["approval"]["status"], "pending");
    assert_eq!(r["app"]["approval"]["grantedScopes"], Value::Null);
    assert_eq!(r["app"]["approval"]["executionPolicy"], Value::Null);
    assert_eq!(r["app"]["secrets"], json!([]));
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        ended.wait_for(|e| *e),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(f
        .svc
        .app_secret_state("sec-app")
        .await
        .unwrap()
        .0
        .is_empty());
    let audit = f
        .call("app.audit.list", json!({ "appId": "sec-app" }))
        .await;
    let actions: Vec<&str> = audit["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["action"].as_str().unwrap())
        .collect();
    assert_eq!(actions, ["approval-reset", "secret-provide", "approve"]);
    assert!(!audit.to_string().contains("hunter2"));
}

#[intent_test_macros::daemon_test]
async fn agents_are_refused_the_user_only_m3_methods() {
    let f = fx().await;
    let app = install_level3(
        &f,
        "agent-app",
        &["exec", "fsRead", "network", "secrets"],
        secrets_manifest(),
    )
    .await;
    for (method, p) in [
        (
            "app.session.grantPath",
            json!({ "sessionId": "as_x", "path": "/tmp", "access": "read" }),
        ),
        (
            "app.secrets.provide",
            json!({ "appId": "agent-app", "name": "TOKEN", "value": "v" }),
        ),
        (
            "app.respondPermission",
            json!({ "requestId": "aperm_1", "outcome": { "outcome": "cancelled" } }),
        ),
        (
            "app.approve",
            json!({ "appId": "agent-app", "bundleHash": app["bundleHash"], "level": 3, "features": [] }),
        ),
    ] {
        let e = f.call_as(agent(), method, p).await.unwrap_err();
        assert_eq!(code(&e), "forbidden: user-only", "{method}");
    }
    // Agents may read the audit log and the pending prompts.
    assert!(f
        .call_as(agent(), "app.audit.list", json!({ "appId": "agent-app" }))
        .await
        .is_ok());
    assert!(f
        .call_as(agent(), "app.pendingPermissions", json!({}))
        .await
        .is_ok());
}

#[intent_test_macros::daemon_test]
async fn privileged_methods_check_the_feature_then_the_scope() {
    let f = fx().await;
    let app = install_level3(
        &f,
        "feat-app",
        &["exec", "fsRead", "network", "secrets"],
        secrets_manifest(),
    )
    .await;
    let mut grant = secrets_grant();
    grant["grantedScopes"]
        .as_object_mut()
        .unwrap()
        .remove("network");
    f.approve_with(&app, &["exec", "secrets"], grant)
        .await
        .unwrap();
    let (caller, _ended) = f.open_app("feat-app").await;
    let e = app_call(
        &caller,
        &f,
        "app.network.fetch",
        json!({ "url": "https://api.github.com/" }),
    )
    .await
    .unwrap_err();
    assert_eq!(code(&e), "forbidden: feature network not approved");
    let e = app_call(&caller, &f, "app.fs.read", json!({ "path": "/etc/hosts" }))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "forbidden: feature fsRead not approved");
    let e = app_call(
        &caller,
        &f,
        "app.fs.write",
        json!({ "path": "/tmp/x", "contentBase64": "" }),
    )
    .await
    .unwrap_err();
    assert_eq!(code(&e), "forbidden: feature fsWrite not approved");
    let e = app_call(&caller, &f, "app.exec.run", json!({ "command": "ls" }))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "scope-denied");
    let e = app_call(
        &caller,
        &f,
        "app.exec.run",
        json!({ "command": "sh", "cwd": "/tmp" }),
    )
    .await
    .unwrap_err();
    assert_eq!(code(&e), "scope-denied", "a cwd under cwdMode temp");
    let e = app_call(
        &caller,
        &f,
        "app.secrets.request",
        json!({ "name": "NOPE" }),
    )
    .await
    .unwrap_err();
    assert_eq!(code(&e), "secret-not-bound");
    let r = app_call(
        &caller,
        &f,
        "app.secrets.request",
        json!({ "name": "TOKEN", "reason": "to call GitHub" }),
    )
    .await
    .unwrap();
    assert_eq!(r["provided"], false);
    let again = app_call(
        &caller,
        &f,
        "app.secrets.request",
        json!({ "name": "TOKEN" }),
    )
    .await
    .unwrap();
    assert_eq!(
        again["requestId"], r["requestId"],
        "a pending request is reused per name"
    );
    // A user path grant needs $USER_PICK and the feature granted.
    let sid = match &caller {
        Caller::App(a) => a.session_id.clone(),
        _ => unreachable!(),
    };
    let e = f
        .call_as(
            owner(),
            "app.session.grantPath",
            json!({ "sessionId": sid, "path": f.root, "access": "read" }),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "scope-denied");
    let e = f
        .call_as(
            owner(),
            "app.session.grantPath",
            json!({ "sessionId": "as_gone", "path": f.root, "access": "read" }),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "session-invalid");
    // Every privileged call is audited, refused ones included.
    let audit = f
        .call("app.audit.list", json!({ "appId": "feat-app", "limit": 3 }))
        .await;
    assert_eq!(audit["entries"].as_array().unwrap().len(), 3);
    assert!(audit["nextCursor"].is_string());
    let first = &audit["entries"][0];
    assert_eq!(first["action"], "grant-path");
    assert_eq!(first["outcome"], "denied");
    assert_eq!(audit["entries"][1]["action"], "app.secrets.request");
    assert_eq!(audit["entries"][1]["outcome"], "ok");
    assert_eq!(audit["entries"][1]["summary"], "TOKEN");
    let all = f
        .call(
            "app.audit.list",
            json!({ "appId": "feat-app", "limit": 500 }),
        )
        .await;
    let denied = all["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["outcome"] == "denied")
        .count();
    assert!(denied >= 6, "{all}");
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn exec_redacts_secret_values_and_binds_secret_env() {
    let f = fx().await;
    let app = install_level3(
        &f,
        "red-app",
        &["exec", "secrets"],
        json!({
            "exec": { "commands": ["sh"] },
            "secrets": { "names": ["TOKEN"] }
        }),
    )
    .await;
    f.approve_with(
        &app,
        &["exec", "secrets"],
        json!({ "grantedScopes": {
        "exec": { "commands": ["sh"] }, "secrets": { "names": ["TOKEN"] }
    } }),
    )
    .await
    .unwrap();
    let (caller, _ended) = f.open_app("red-app").await;
    let run = json!({ "command": "sh", "args": ["-c", "echo \"t=$TOKEN\"; echo $HOME >/dev/null"], "secretEnv": { "TOKEN": "TOKEN" } });
    let e = app_call(&caller, &f, "app.exec.run", run.clone())
        .await
        .unwrap_err();
    assert_eq!(code(&e), "secret-missing");
    f.call(
        "app.secrets.provide",
        json!({ "appId": "red-app", "name": "TOKEN", "value": "s3cr3t-value" }),
    )
    .await;
    let out = app_call(&caller, &f, "app.exec.run", run).await.unwrap();
    assert_eq!(out["stdout"], "t=[REDACTED:TOKEN]\n");
    assert_eq!(out["exitCode"], 0);
    // The daemon environment is not inherited.
    let out = app_call(
        &caller,
        &f,
        "app.exec.run",
        json!({ "command": "sh", "args": ["-c", "env"] }),
    )
    .await
    .unwrap();
    let env = out["stdout"].as_str().unwrap();
    assert!(env.contains("TERM=dumb"), "{env}");
    assert!(
        !env.lines()
            .any(|l| l.starts_with("CARGO") || l.starts_with("RUST")),
        "{env}"
    );
    let audit = f
        .call("app.audit.list", json!({ "appId": "red-app" }))
        .await;
    assert!(!audit.to_string().contains("s3cr3t-value"));
}

#[cfg(unix)]
async fn prompt_app(f: &Fx) -> Caller {
    let app = install_level3(
        f,
        "ask-app",
        &["exec"],
        json!({ "exec": { "commands": ["sh"] } }),
    )
    .await;
    f.approve_with(
        &app,
        &["exec"],
        json!({
            "grantedScopes": { "exec": { "commands": ["sh"] } },
            "executionPolicy": { "exec": "prompt-each-time" }
        }),
    )
    .await
    .unwrap();
    f.open_app("ask-app").await.0
}

#[cfg(unix)]
async fn wait_prompt(f: &Fx) -> String {
    for _ in 0..200 {
        let pending = f
            .call("app.pendingPermissions", json!({ "appId": "ask-app" }))
            .await;
        if let Some(id) = pending["requests"][0]["requestId"].as_str() {
            assert_eq!(pending["requests"][0]["title"], "Run command");
            assert!(pending["requests"][0]["description"]
                .as_str()
                .unwrap()
                .contains("echo hi"));
            return id.to_owned();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("no prompt");
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn prompt_each_time_allows_rejects_and_times_out() {
    let f = fx().await;
    let caller = prompt_app(&f).await;
    let run = json!({ "command": "sh", "args": ["-c", "echo hi"] });

    // Allow.
    let call = tokio::spawn({
        let (caller, svc, run) = (caller.clone(), f.svc.clone(), run.clone());
        async move {
            with_caller(
                caller,
                svc.app_call_op("app.exec.run", &super::tests::params(&run)),
            )
            .await
        }
    });
    let id = wait_prompt(&f).await;
    let r = f.call("app.respondPermission", json!({ "requestId": id, "outcome": { "outcome": "selected", "optionId": "allow_once" } })).await;
    assert_eq!(r["resolved"], true);
    let out = call.await.unwrap().unwrap();
    assert_eq!(out["stdout"], "hi\n");
    let late = f
        .call(
            "app.respondPermission",
            json!({ "requestId": id, "outcome": { "outcome": "cancelled" } }),
        )
        .await;
    assert_eq!(late["resolved"], false, "a repeated answer");

    // Reject.
    let call = tokio::spawn({
        let (caller, svc, run) = (caller.clone(), f.svc.clone(), run.clone());
        async move {
            with_caller(
                caller,
                svc.app_call_op("app.exec.run", &super::tests::params(&run)),
            )
            .await
        }
    });
    let id = wait_prompt(&f).await;
    f.call(
        "app.respondPermission",
        json!({ "requestId": id, "outcome": { "outcome": "selected", "optionId": "reject_once" } }),
    )
    .await;
    assert_eq!(code(&call.await.unwrap().unwrap_err()), "user-denied");

    // A malformed outcome.
    let e = f
        .call_as(
            owner(),
            "app.respondPermission",
            json!({ "requestId": "x", "outcome": { "outcome": "maybe" } }),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "invalid-params");

    // Timeout.
    f.svc.apps.set_prompt_timeout(Duration::from_millis(200));
    let e = app_call(&caller, &f, "app.exec.run", run)
        .await
        .unwrap_err();
    assert_eq!(code(&e), "user-denied");
    let pending = f.call("app.pendingPermissions", json!({})).await;
    assert_eq!(pending["requests"], json!([]));
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn user_picked_paths_reach_fs_and_symlinks_out_are_refused() {
    let f = fx().await;
    let app = install_level3(
        &f,
        "pick-app",
        &["fsRead"],
        json!({ "fs": { "read": ["$USER_PICK"] } }),
    )
    .await;
    let picked = f.root.join("picked");
    std::fs::create_dir_all(&picked).unwrap();
    std::fs::write(picked.join("a.txt"), "A").unwrap();
    let outside = f.root.join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(outside.join("s.txt"), "S").unwrap();
    std::os::unix::fs::symlink(&outside, picked.join("esc")).unwrap();
    f.approve_with(
        &app,
        &["fsRead"],
        json!({ "grantedScopes": { "fs": { "read": [picked] } } }),
    )
    .await
    .unwrap();
    let (caller, _ended) = f.open_app("pick-app").await;
    let r = app_call(
        &caller,
        &f,
        "app.fs.read",
        json!({ "path": picked.join("a.txt") }),
    )
    .await
    .unwrap();
    assert_eq!(r["contentBase64"], "QQ==");
    let e = app_call(
        &caller,
        &f,
        "app.fs.read",
        json!({ "path": picked.join("esc/s.txt") }),
    )
    .await
    .unwrap_err();
    assert_eq!(code(&e), "path-outside-root");
    // A session grant reaches the outside file until the session ends.
    let sid = match &caller {
        Caller::App(a) => a.session_id.clone(),
        _ => unreachable!(),
    };
    let g = f
        .call(
            "app.session.grantPath",
            json!({ "sessionId": sid, "path": outside.join("s.txt"), "access": "read" }),
        )
        .await;
    assert!(g["path"].as_str().unwrap().ends_with("s.txt"));
    let r = app_call(
        &caller,
        &f,
        "app.fs.read",
        json!({ "path": outside.join("s.txt") }),
    )
    .await
    .unwrap();
    assert_eq!(r["contentBase64"], "Uw==");
    // The daemon's own data dir is always blocked.
    let e = f
        .call_as(
            owner(),
            "app.session.grantPath",
            json!({ "sessionId": sid, "path": f.dir.path().join("data"), "access": "read" }),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "path-outside-root");
}

#[intent_test_macros::daemon_test]
async fn approve_dry_run_previews_the_grant_and_stores_nothing() {
    let f = fx().await;
    let app = install_level3(
        &f,
        "dry-app",
        &["exec"],
        json!({ "exec": { "commands": ["*"] } }),
    )
    .await;
    let grant = json!({ "grantedScopes": { "exec": { "commands": ["*"] } }, "dryRun": true });
    let r = f.approve_with(&app, &["exec"], grant).await.unwrap();
    assert_eq!(r["dryRun"], true);
    assert_eq!(
        r["risk"],
        json!({ "tier": "critical", "flags": ["exec-any-command"] })
    );
    assert_eq!(r["app"]["approval"]["status"], "approved");
    assert_eq!(
        r["app"]["approval"]["executionPolicy"],
        json!({ "exec": "prompt-each-time" })
    );
    let stored = f.call("app.get", json!({ "appId": "dry-app" })).await;
    assert_eq!(stored["app"]["approval"]["status"], "pending");
    // Declining every feature previews the standard tier.
    let r = f
        .approve_with(&app, &[], json!({ "dryRun": true }))
        .await
        .unwrap();
    assert_eq!(r["risk"], json!({ "tier": "standard", "flags": [] }));
    let e = f.call_as(agent(), "app.approve", json!({ "appId": "dry-app", "bundleHash": app["bundleHash"], "level": 3, "features": [], "dryRun": true })).await.unwrap_err();
    assert_eq!(code(&e), "forbidden: user-only");
}

#[intent_test_macros::daemon_test]
async fn a_secret_request_shows_on_the_app_and_can_be_dismissed() {
    let f = fx().await;
    let app = install_level3(
        &f,
        "ask-sec",
        &["secrets"],
        json!({ "secrets": { "names": ["TOKEN"] } }),
    )
    .await;
    f.approve_with(
        &app,
        &["secrets"],
        json!({ "grantedScopes": { "secrets": { "names": ["TOKEN"] } } }),
    )
    .await
    .unwrap();
    let (caller, _ended) = f.open_app("ask-sec").await;
    let r = app_call(
        &caller,
        &f,
        "app.secrets.request",
        json!({ "name": "TOKEN" }),
    )
    .await
    .unwrap();
    let id = r["requestId"].as_str().unwrap().to_owned();
    let got = f.call("app.get", json!({ "appId": "ask-sec" })).await;
    assert_eq!(
        got["app"]["secrets"],
        json!([{ "name": "TOKEN", "provided": false, "persisted": false, "requestId": id }])
    );
    let d = f
        .call(
            "app.secrets.dismiss",
            json!({ "appId": "ask-sec", "requestId": id }),
        )
        .await;
    assert_eq!(d["dismissed"], true);
    let d = f
        .call(
            "app.secrets.dismiss",
            json!({ "appId": "ask-sec", "requestId": id }),
        )
        .await;
    assert_eq!(d["dismissed"], false);
    let list = app_call(&caller, &f, "app.secrets.list", json!({}))
        .await
        .unwrap();
    assert_eq!(list["secrets"][0]["persisted"], false);
    let p = f
        .call(
            "app.secrets.provide",
            json!({ "appId": "ask-sec", "name": "TOKEN", "value": "v" }),
        )
        .await;
    assert_eq!(p, json!({ "provided": true, "persisted": false }));
    let r = app_call(
        &caller,
        &f,
        "app.secrets.request",
        json!({ "name": "TOKEN" }),
    )
    .await
    .unwrap();
    assert_eq!(r, json!({ "provided": true, "requestId": null }));
    let n = f
        .call("app.secrets.forget", json!({ "appId": "ask-sec" }))
        .await;
    assert_eq!(n["forgotten"], 1);
}

#[intent_test_macros::daemon_test]
async fn secrets_persist_in_the_credential_store_and_fall_back_to_memory() {
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    use super::secret_store::{AppSecretStore as _, FakeStore};

    let f = fx().await;
    let fake = Arc::new(FakeStore::default());
    // A stale item of an app that is not installed: the first sweep deletes it.
    fake.put("gone-app", "T", "old").unwrap();
    f.svc.apps.set_secret_store(fake.clone());
    let app = install_level3(
        &f,
        "keep-app",
        &["secrets"],
        json!({ "secrets": { "names": ["TOKEN", "OTHER"] } }),
    )
    .await;
    assert!(
        fake.get("gone-app", "T").unwrap().is_none(),
        "the sweep removes items of uninstalled apps"
    );
    f.approve_with(
        &app,
        &["secrets"],
        json!({ "grantedScopes": { "secrets": { "names": ["TOKEN", "OTHER"] } } }),
    )
    .await
    .unwrap();

    let p = f
        .call(
            "app.secrets.provide",
            json!({ "appId": "keep-app", "name": "TOKEN", "value": "kv" }),
        )
        .await;
    assert_eq!(p, json!({ "provided": true, "persisted": true }));
    assert_eq!(
        fake.get("keep-app", "TOKEN")
            .unwrap()
            .as_deref()
            .map(String::as_str),
        Some("kv")
    );
    // A locked store: the value stays in memory only.
    fake.unavailable.store(true, Ordering::SeqCst);
    let p = f
        .call(
            "app.secrets.provide",
            json!({ "appId": "keep-app", "name": "OTHER", "value": "mv" }),
        )
        .await;
    assert_eq!(p, json!({ "provided": true, "persisted": false }));
    fake.unavailable.store(false, Ordering::SeqCst);
    let got = f.call("app.get", json!({ "appId": "keep-app" })).await;
    assert_eq!(
        got["app"]["secrets"],
        json!([
            { "name": "TOKEN", "provided": true, "persisted": true, "requestId": null },
            { "name": "OTHER", "provided": true, "persisted": false, "requestId": null }
        ])
    );

    // A restart drops the memory copy: the persisted value is read back.
    f.svc.apps.secrets().clear();
    let values = f.svc.app_secret_values("keep-app").await.unwrap();
    assert_eq!(values.get("TOKEN").map(|v| v.as_str()), Some("kv"));
    assert!(
        !values.contains_key("OTHER"),
        "a memory-only value is lost on restart"
    );

    // An item deleted outside Intent is no longer provided.
    f.svc.apps.secrets().clear();
    fake.delete("keep-app", "TOKEN").unwrap();
    assert!(f
        .svc
        .app_secret_values("keep-app")
        .await
        .unwrap()
        .is_empty());
    let got = f.call("app.get", json!({ "appId": "keep-app" })).await;
    assert_eq!(got["app"]["secrets"][0]["provided"], false);

    // Revoke deletes the stored values.
    f.call(
        "app.secrets.provide",
        json!({ "appId": "keep-app", "name": "TOKEN", "value": "kv2" }),
    )
    .await;
    f.call("app.revoke", json!({ "appId": "keep-app" })).await;
    assert!(fake.get("keep-app", "TOKEN").unwrap().is_none());
    assert!(f
        .svc
        .store
        .app_secret_index_list()
        .await
        .unwrap()
        .is_empty());
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn host_blocked_paths_are_blocked_for_that_session() {
    let f = fx().await;
    let app = install_level3(
        &f,
        "host-app",
        &["fsRead"],
        json!({ "fs": { "read": ["$USER_PICK"] } }),
    )
    .await;
    let root = f.root.join("root");
    std::fs::create_dir_all(root.join("profile")).unwrap();
    std::fs::write(root.join("profile/cookies"), "c").unwrap();
    std::fs::write(root.join("a.txt"), "a").unwrap();
    f.approve_with(
        &app,
        &["fsRead"],
        json!({ "grantedScopes": { "fs": { "read": [root] } } }),
    )
    .await
    .unwrap();
    let e = f
        .call_as(
            owner(),
            "app.session.open",
            json!({ "appId": "host-app", "hostBlockedPaths": ["relative"] }),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "invalid-params");
    let session = f
        .call(
            "app.session.open",
            json!({ "appId": "host-app", "hostBlockedPaths": [root.join("profile")] }),
        )
        .await;
    let token = session["token"].as_str().unwrap().to_owned();
    let attached = with_caller(owner(), async { f.svc.app_session_attach_op(&token) })
        .await
        .unwrap();
    let caller = Caller::App(attached.principal);
    assert!(app_call(
        &caller,
        &f,
        "app.fs.read",
        json!({ "path": root.join("a.txt") })
    )
    .await
    .is_ok());
    let e = app_call(
        &caller,
        &f,
        "app.fs.read",
        json!({ "path": root.join("profile/cookies") }),
    )
    .await
    .unwrap_err();
    assert_eq!(code(&e), "path-outside-root");
    let Error::App(a) = &e else { unreachable!() };
    assert_eq!(a.data["reason"], "blocked");
    let l = app_call(&caller, &f, "app.fs.list", json!({ "path": root }))
        .await
        .unwrap();
    let names: Vec<&str> = l["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["a.txt"], "the blocked subtree is cut out");
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn a_sensitive_or_broad_session_grant_needs_a_risk_acknowledgement() {
    let f = fx().await;
    let home = f.root.join("home");
    std::fs::create_dir_all(home.join(".ssh")).unwrap();
    std::fs::create_dir_all(home.join("docs")).unwrap();
    let home = intent_core::canonicalize(&home).unwrap();
    f.svc.apps.set_policy(super::paths::PathPolicy::new(
        &[f.dir.path().join("data")],
        Some(home.clone()),
    ));
    let app = install_level3(
        &f,
        "pick-risk",
        &["fsRead", "fsWrite"],
        json!({ "fs": { "read": ["$USER_PICK"], "write": ["$USER_PICK"] } }),
    )
    .await;
    f.approve_with(
        &app,
        &["fsRead", "fsWrite"],
        json!({ "grantedScopes": { "fs": { "read": [], "write": [] } } }),
    )
    .await
    .unwrap();
    let (caller, _ended) = f.open_app("pick-risk").await;
    let sid = match &caller {
        Caller::App(a) => a.session_id.clone(),
        _ => unreachable!(),
    };
    let grant = |path: &std::path::Path, access: &str, ack: bool| json!({ "sessionId": sid, "path": path, "access": access, "riskAcknowledged": ack });
    for (path, access, flags) in [
        (home.join(".ssh"), "read", json!(["fs-sensitive"])),
        (home.clone(), "write", json!(["fs-write-broad"])),
    ] {
        let e = f
            .call_as(
                owner(),
                "app.session.grantPath",
                grant(&path, access, false),
            )
            .await
            .unwrap_err();
        assert_eq!(code(&e), "risk-not-acknowledged", "{path:?}");
        let Error::App(a) = &e else { unreachable!() };
        assert_eq!(a.data["flags"], flags);
        // Nothing was granted.
        let r = app_call(&caller, &f, "app.fs.list", json!({ "path": path })).await;
        assert!(
            r.is_err(),
            "{path:?} must not be reachable before the acknowledgement"
        );
        f.call("app.session.grantPath", grant(&path, access, true))
            .await;
    }
    assert!(app_call(
        &caller,
        &f,
        "app.fs.list",
        json!({ "path": home.join(".ssh") })
    )
    .await
    .is_ok());
    // A plain folder needs no acknowledgement; a read grant of home is not broad.
    f.call(
        "app.session.grantPath",
        grant(&home.join("docs"), "write", false),
    )
    .await;
    f.call("app.session.grantPath", grant(&home, "read", false))
        .await;
}

#[intent_test_macros::daemon_test]
async fn a_delete_the_store_cannot_finish_leaves_a_pending_marker() {
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    use super::secret_store::{AppSecretStore as _, FakeStore};

    let f = fx().await;
    let fake = Arc::new(FakeStore::default());
    f.svc.apps.set_secret_store(fake.clone());
    let app = install_level3(
        &f,
        "mark-app",
        &["secrets"],
        json!({ "secrets": { "names": ["TOKEN"] } }),
    )
    .await;
    f.approve_with(
        &app,
        &["secrets"],
        json!({ "grantedScopes": { "secrets": { "names": ["TOKEN"] } } }),
    )
    .await
    .unwrap();
    let p = f
        .call(
            "app.secrets.provide",
            json!({ "appId": "mark-app", "name": "TOKEN", "value": "old" }),
        )
        .await;
    assert_eq!(p["persisted"], true);

    // The store locks; forget drops the memory copy and leaves a marker.
    fake.unavailable.store(true, Ordering::SeqCst);
    let n = f
        .call("app.secrets.forget", json!({ "appId": "mark-app" }))
        .await;
    assert_eq!(n["forgotten"], 1);
    assert_eq!(
        f.svc.store.app_secret_index_pending().await.unwrap(),
        [("mark-app".to_owned(), "TOKEN".to_owned())]
    );
    let (provided, persisted) = f.svc.app_secret_state("mark-app").await.unwrap();
    assert!(
        provided.is_empty() && persisted.is_empty(),
        "a marked name is not provided"
    );
    // No read or injection returns the marked item.
    assert!(f
        .svc
        .app_secret_values("mark-app")
        .await
        .unwrap()
        .is_empty());
    // A marked name still counts as forgotten.
    let n = f
        .call(
            "app.secrets.forget",
            json!({ "appId": "mark-app", "name": "TOKEN" }),
        )
        .await;
    assert_eq!(n["forgotten"], 1);

    // A provide while the store is locked: memory only, the marker stays.
    let p = f
        .call(
            "app.secrets.provide",
            json!({ "appId": "mark-app", "name": "TOKEN", "value": "mem" }),
        )
        .await;
    assert_eq!(p, json!({ "provided": true, "persisted": false }));
    assert_eq!(
        f.svc.store.app_secret_index_pending().await.unwrap().len(),
        1
    );
    assert_eq!(
        fake.items
            .lock()
            .unwrap()
            .get(&("mark-app".to_owned(), "TOKEN".to_owned()))
            .map(String::as_str),
        Some("old")
    );

    // Unlocked: the next store call retries the delete, then writes the new item.
    fake.unavailable.store(false, Ordering::SeqCst);
    let p = f
        .call(
            "app.secrets.provide",
            json!({ "appId": "mark-app", "name": "TOKEN", "value": "new" }),
        )
        .await;
    assert_eq!(p["persisted"], true);
    assert!(f
        .svc
        .store
        .app_secret_index_pending()
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        fake.get("mark-app", "TOKEN")
            .unwrap()
            .as_deref()
            .map(String::as_str),
        Some("new")
    );

    // Uninstall with a locked store keeps the marker; the retry finishes it.
    fake.unavailable.store(true, Ordering::SeqCst);
    f.call("app.uninstall", json!({ "appId": "mark-app" }))
        .await;
    assert_eq!(
        f.svc.store.app_secret_index_pending().await.unwrap().len(),
        1
    );
    fake.unavailable.store(false, Ordering::SeqCst);
    f.svc.app_drop_secrets("other-app", None).await.unwrap();
    assert!(f
        .svc
        .store
        .app_secret_index_pending()
        .await
        .unwrap()
        .is_empty());
    assert!(fake.get("mark-app", "TOKEN").unwrap().is_none());
}

#[intent_test_macros::daemon_test]
async fn install_preview_grant_checks_the_grant_before_install() {
    let f = fx().await;
    write_bundle(
        &f.root,
        "prev-app",
        &level3(
            "prev-app",
            &["exec"],
            json!({ "exec": { "commands": ["*"] } }),
        ),
        &[],
    );
    let p = |extra: Value| {
        let mut v = json!({ "workspaceId": f.ws.0, "path": "prev-app", "dryRun": true });
        if let (Some(t), Value::Object(e)) = (v.as_object_mut(), extra) {
            t.extend(e);
        }
        v
    };
    let r = f
        .call(
            "app.install",
            p(json!({ "previewGrant": { "level": 3, "features": ["exec"], "grantedScopes": { "exec": { "commands": ["*"] } } } })),
        )
        .await;
    assert_eq!(r["dryRun"], true);
    assert_eq!(
        r["risk"],
        json!({ "tier": "critical", "flags": ["exec-any-command"] })
    );
    assert_eq!(r["app"]["approval"]["status"], "approved");
    assert_eq!(
        r["app"]["approval"]["executionPolicy"],
        json!({ "exec": "prompt-each-time" })
    );
    assert_eq!(
        r["app"]["approval"]["grantedScopes"]["exec"]["commands"],
        json!(["*"])
    );
    // Stored nothing.
    let e = f
        .call_as(owner(), "app.get", json!({ "appId": "prev-app" }))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "app-not-found");
    // The app.approve rules apply.
    let e = f
        .call_as(
            owner(),
            "app.install",
            p(json!({ "previewGrant": { "level": 2, "features": [] } })),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "invalid-params");
    let e = f
        .call_as(
            owner(),
            "app.install",
            p(json!({ "previewGrant": { "level": 3, "features": ["exec"] } })),
        )
        .await
        .unwrap_err();
    assert_eq!(
        code(&e),
        "invalid-params",
        "a granted feature needs its scope"
    );
    let e = f
        .call_as(
            owner(),
            "app.install",
            p(json!({ "previewGrant": { "level": 3, "features": [], "bundleHash": "x" } })),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "invalid-params");
    // Only with dryRun, and user-only.
    let e = f
        .call_as(owner(), "app.install", json!({ "workspaceId": f.ws.0, "path": "prev-app", "previewGrant": { "level": 3, "features": [] } }))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "invalid-params");
    let e = f
        .call_as(
            agent(),
            "app.install",
            p(json!({ "previewGrant": { "level": 3, "features": [] } })),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "forbidden: user-only");
    // An agent's plain dry run still works.
    assert!(f
        .call_as(agent(), "app.install", p(json!({})))
        .await
        .is_ok());
}

/// A0 §6.8: an Intent cloud tenant runs no app process and touches no file on
/// the shared server, whatever the app's grant says; a self-hosted tenant with
/// the same grant still runs it.
#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn a_cloud_tenant_refuses_app_exec_and_fs_on_the_server() {
    for kind in [
        intent_core::TenantKind::SelfHosted,
        intent_core::TenantKind::Cloud,
    ] {
        let Fx { dir, svc, ws, root } = fx().await;
        // Workspace-path `app.install` is refused on cloud tenants (A7 §10 Q5),
        // so seed the installed bundle before switching `svc` to `kind`.
        let seed_fx = Fx {
            dir,
            svc: svc.clone(),
            ws: ws.clone(),
            root: root.clone(),
        };
        let app = install_level3(
            &seed_fx,
            "cloud-app",
            &["exec"],
            json!({ "exec": { "commands": ["sh"] } }),
        )
        .await;
        let f = Fx {
            dir: seed_fx.dir,
            svc: svc.with_tenant_kind(kind),
            ws,
            root,
        };
        // The cloud refusal comes before the feature check, so the fs calls
        // need no fs grant: self-hosted refuses them for the missing feature.
        f.approve_with(
            &app,
            &["exec"],
            json!({ "grantedScopes": { "exec": { "commands": ["sh"] } } }),
        )
        .await
        .unwrap();
        let (caller, _ended) = f.open_app("cloud-app").await;
        let ran = app_call(
            &caller,
            &f,
            "app.exec.run",
            json!({ "command": "sh", "args": ["-c", "true"] }),
        )
        .await;
        let read = app_call(&caller, &f, "app.fs.read", json!({ "path": "/etc/hosts" })).await;
        let write = app_call(
            &caller,
            &f,
            "app.fs.write",
            json!({ "path": "/tmp/x", "contentBase64": "" }),
        )
        .await;
        if kind.is_cloud() {
            for r in [ran, read, write] {
                let e = r.unwrap_err();
                assert!(
                    matches!(e, intent_core::Error::CloudManaged(_)),
                    "a cloud tenant refuses it as cloud-managed: {e:?}"
                );
            }
        } else {
            assert_eq!(ran.unwrap()["exitCode"], 0, "self-hosted still runs it");
            for r in [read, write] {
                if let Err(e) = r {
                    assert!(
                        !matches!(e, intent_core::Error::CloudManaged(_)),
                        "self-hosted is not cloud-managed: {e:?}"
                    );
                }
            }
        }
    }
}

/// A0 §6.8: an Intent cloud tenant's fetch never reaches the shared server's
/// private network, so `allowPrivateNet` is dropped; self-hosted keeps it.
#[test]
fn a_cloud_tenant_ignores_allow_private_net() {
    use std::sync::Arc;

    use super::scopes::{NetworkScope, Scopes};

    let grant = Arc::new(Scopes {
        network: Some(NetworkScope {
            origins: vec!["*".into()],
            methods: vec!["GET".into()],
            allow_private_net: true,
        }),
        ..Scopes::default()
    });
    let private = |kind| {
        super::privileged::cloud_network_grant(kind, &grant)
            .network
            .as_ref()
            .is_some_and(|n| n.allow_private_net)
    };
    assert!(private(intent_core::TenantKind::SelfHosted));
    assert!(!private(intent_core::TenantKind::Cloud));
}
