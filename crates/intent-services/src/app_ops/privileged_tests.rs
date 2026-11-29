//! M3 privileged capability service tests (PROTOCOL §5.60 "Privileged
//! capabilities (M3)"): level 3 install and approval, risk
//! acknowledgement, the reset on a new bundle hash, the user-only M3
//! methods, feature checks, the prompt flow, secret redaction and the
//! audit log.

use std::time::Duration;

use intent_core::{with_caller, Caller};
use serde_json::{json, Value};

use super::tests::{agent, code, fx, owner, write_bundle, Fx};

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
    async fn approve_with(&self, app: &Value, features: &[&str], extra: Value) -> intent_core::Result<Value> {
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
    with_caller(app.clone(), f.svc.app_call_op(method, &super::tests::params(&p))).await
}

#[intent_test_macros::daemon_test]
async fn reserved_and_misplaced_features_are_invalid_manifests() {
    let f = fx().await;
    for (i, (level, features)) in [(3, vec!["mcp"]), (3, vec!["workspaceRead"]), (3, vec!["agentTasks"]), (2, vec!["network"]), (2, vec!["clipboardRead"])]
        .into_iter()
        .enumerate()
    {
        let rel = format!("bad{i}");
        let mut m = level3(&format!("bad-app-{i}"), &features, json!({}));
        m["permissions"]["level"] = json!(level);
        write_bundle(&f.root, &rel, &m, &[]);
        let e = f
            .call_as(owner(), "app.install", json!({ "workspaceId": f.ws.0, "path": rel }))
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
    assert_eq!(app["permissions"]["scopes"]["network"]["methods"], json!(["GET", "HEAD"]));
    assert_eq!(app["risk"], json!({ "tier": "critical", "flags": ["exec-any-command", "exec-shell"] }));
    assert_eq!(app["approval"]["grantedScopes"], Value::Null);

    let grant = json!({ "grantedScopes": {
        "network": { "origins": ["https://api.github.com"], "methods": ["GET"] },
        "exec": { "commands": ["*"], "allowShell": true }
    } });
    let e = f.approve_with(&app, &["exec", "network"], grant.clone()).await.unwrap_err();
    assert_eq!(code(&e), "risk-not-acknowledged");
    let Error::App(a) = &e else { unreachable!() };
    assert_eq!(a.data["flags"], json!(["exec-any-command", "exec-shell"]));

    let mut acked = grant.clone();
    acked["riskAcknowledged"] = json!(true);
    let approved = f.approve_with(&app, &["exec", "network"], acked).await.unwrap()["app"].clone();
    assert_eq!(approved["approval"]["status"], "approved");
    assert_eq!(approved["approval"]["level"], 3);
    assert_eq!(approved["approval"]["executionPolicy"], json!({ "exec": "prompt-each-time" }));

    // Narrowed to no shell, the grant has no critical flag left: no
    // acknowledgement needed, and the default policy is auto... unless the
    // grant still has any-command.
    let narrow = json!({ "grantedScopes": {
        "network": { "origins": ["https://api.github.com"], "methods": ["GET"] },
        "exec": { "commands": ["*"] }
    } });
    assert_eq!(code(&f.approve_with(&app, &["exec", "network"], narrow).await.unwrap_err()), "risk-not-acknowledged");
    // Declining exec drops its scope too; a leftover scope is invalid.
    let only_net = json!({ "grantedScopes": { "network": { "origins": ["https://api.github.com"], "methods": ["GET"] } } });
    let ok = f.approve_with(&app, &["network"], only_net).await.unwrap()["app"].clone();
    assert_eq!(ok["approval"]["executionPolicy"], Value::Null);
    let e = f.approve_with(&app, &["network"], grant).await.unwrap_err();
    assert_eq!(code(&e), "invalid-params");
    // A granted feature without its scope.
    assert_eq!(code(&f.approve_with(&app, &["network"], json!({})).await.unwrap_err()), "invalid-params");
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
    f.call("app.secrets.provide", json!({ "appId": "sec-app", "name": "TOKEN", "value": "hunter2" })).await;
    let got = f.call("app.get", json!({ "appId": "sec-app" })).await["app"].clone();
    assert_eq!(got["secrets"], json!([{ "name": "TOKEN", "provided": true }, { "name": "OTHER", "provided": false }]));
    assert!(!got.to_string().contains("hunter2"), "a value never appears in a result");
    let (_caller, mut ended) = f.open_app("sec-app").await;

    // Edit a hashed file and replace.
    std::fs::write(f.root.join("sec-app/index.html"), "<h1>v2</h1>").unwrap();
    let r = f.install("sec-app", true).await;
    assert_eq!(r["approvalReset"], true);
    assert_eq!(r["app"]["approval"]["status"], "pending");
    assert_eq!(r["app"]["approval"]["grantedScopes"], Value::Null);
    assert_eq!(r["app"]["approval"]["executionPolicy"], Value::Null);
    assert_eq!(r["app"]["secrets"], json!([]));
    tokio::time::timeout(Duration::from_secs(5), ended.wait_for(|e| *e)).await.unwrap().unwrap();
    assert!(f.svc.app_provided_names("sec-app").is_empty());
    let audit = f.call("app.audit.list", json!({ "appId": "sec-app" })).await;
    let actions: Vec<&str> = audit["entries"].as_array().unwrap().iter().map(|e| e["action"].as_str().unwrap()).collect();
    assert_eq!(actions, ["approval-reset", "secret-provide", "approve"]);
    assert!(!audit.to_string().contains("hunter2"));
}

#[intent_test_macros::daemon_test]
async fn agents_are_refused_the_user_only_m3_methods() {
    let f = fx().await;
    let app = install_level3(&f, "agent-app", &["exec", "fsRead", "network", "secrets"], secrets_manifest()).await;
    for (method, p) in [
        ("app.session.grantPath", json!({ "sessionId": "as_x", "path": "/tmp", "access": "read" })),
        ("app.secrets.provide", json!({ "appId": "agent-app", "name": "TOKEN", "value": "v" })),
        ("app.respondPermission", json!({ "requestId": "aperm_1", "outcome": { "outcome": "cancelled" } })),
        ("app.approve", json!({ "appId": "agent-app", "bundleHash": app["bundleHash"], "level": 3, "features": [] })),
    ] {
        let e = f.call_as(agent(), method, p).await.unwrap_err();
        assert_eq!(code(&e), "forbidden: user-only", "{method}");
    }
    // Agents may read the audit log and the pending prompts.
    assert!(f.call_as(agent(), "app.audit.list", json!({ "appId": "agent-app" })).await.is_ok());
    assert!(f.call_as(agent(), "app.pendingPermissions", json!({})).await.is_ok());
}

#[intent_test_macros::daemon_test]
async fn privileged_methods_check_the_feature_then_the_scope() {
    let f = fx().await;
    let app = install_level3(&f, "feat-app", &["exec", "fsRead", "network", "secrets"], secrets_manifest()).await;
    let mut grant = secrets_grant();
    grant["grantedScopes"].as_object_mut().unwrap().remove("network");
    f.approve_with(&app, &["exec", "secrets"], grant).await.unwrap();
    let (caller, _ended) = f.open_app("feat-app").await;
    let e = app_call(&caller, &f, "app.network.fetch", json!({ "url": "https://api.github.com/" })).await.unwrap_err();
    assert_eq!(code(&e), "forbidden: feature network not approved");
    let e = app_call(&caller, &f, "app.fs.read", json!({ "path": "/etc/hosts" })).await.unwrap_err();
    assert_eq!(code(&e), "forbidden: feature fsRead not approved");
    let e = app_call(&caller, &f, "app.fs.write", json!({ "path": "/tmp/x", "contentBase64": "" })).await.unwrap_err();
    assert_eq!(code(&e), "forbidden: feature fsWrite not approved");
    let e = app_call(&caller, &f, "app.exec.run", json!({ "command": "ls" })).await.unwrap_err();
    assert_eq!(code(&e), "scope-denied");
    let e = app_call(&caller, &f, "app.exec.run", json!({ "command": "sh", "cwd": "/tmp" })).await.unwrap_err();
    assert_eq!(code(&e), "scope-denied", "a cwd under cwdMode temp");
    let e = app_call(&caller, &f, "app.secrets.request", json!({ "name": "NOPE" })).await.unwrap_err();
    assert_eq!(code(&e), "secret-not-bound");
    let r = app_call(&caller, &f, "app.secrets.request", json!({ "name": "TOKEN", "reason": "to call GitHub" })).await.unwrap();
    assert_eq!(r["provided"], false);
    let again = app_call(&caller, &f, "app.secrets.request", json!({ "name": "TOKEN" })).await.unwrap();
    assert_eq!(again["requestId"], r["requestId"], "a pending request is reused per name");
    // A user path grant needs $USER_PICK and the feature granted.
    let sid = match &caller {
        Caller::App(a) => a.session_id.clone(),
        _ => unreachable!(),
    };
    let e = f
        .call_as(owner(), "app.session.grantPath", json!({ "sessionId": sid, "path": f.root, "access": "read" }))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "scope-denied");
    let e = f
        .call_as(owner(), "app.session.grantPath", json!({ "sessionId": "as_gone", "path": f.root, "access": "read" }))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "session-invalid");
    // Every privileged call is audited, refused ones included.
    let audit = f.call("app.audit.list", json!({ "appId": "feat-app", "limit": 3 })).await;
    assert_eq!(audit["entries"].as_array().unwrap().len(), 3);
    assert!(audit["nextCursor"].is_string());
    let first = &audit["entries"][0];
    assert_eq!(first["action"], "grant-path");
    assert_eq!(first["outcome"], "denied");
    assert_eq!(audit["entries"][1]["action"], "app.secrets.request");
    assert_eq!(audit["entries"][1]["outcome"], "ok");
    assert_eq!(audit["entries"][1]["summary"], "TOKEN");
    let all = f.call("app.audit.list", json!({ "appId": "feat-app", "limit": 500 })).await;
    let denied = all["entries"].as_array().unwrap().iter().filter(|e| e["outcome"] == "denied").count();
    assert!(denied >= 6, "{all}");
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn exec_redacts_secret_values_and_binds_secret_env() {
    let f = fx().await;
    let app = install_level3(&f, "red-app", &["exec", "secrets"], json!({
        "exec": { "commands": ["sh"] },
        "secrets": { "names": ["TOKEN"] }
    }))
    .await;
    f.approve_with(&app, &["exec", "secrets"], json!({ "grantedScopes": {
        "exec": { "commands": ["sh"] }, "secrets": { "names": ["TOKEN"] }
    } }))
    .await
    .unwrap();
    let (caller, _ended) = f.open_app("red-app").await;
    let run = json!({ "command": "sh", "args": ["-c", "echo \"t=$TOKEN\"; echo $HOME >/dev/null"], "secretEnv": { "TOKEN": "TOKEN" } });
    let e = app_call(&caller, &f, "app.exec.run", run.clone()).await.unwrap_err();
    assert_eq!(code(&e), "secret-missing");
    f.call("app.secrets.provide", json!({ "appId": "red-app", "name": "TOKEN", "value": "s3cr3t-value" })).await;
    let out = app_call(&caller, &f, "app.exec.run", run).await.unwrap();
    assert_eq!(out["stdout"], "t=[REDACTED:TOKEN]\n");
    assert_eq!(out["exitCode"], 0);
    // The daemon environment is not inherited.
    let out = app_call(&caller, &f, "app.exec.run", json!({ "command": "sh", "args": ["-c", "env"] })).await.unwrap();
    let env = out["stdout"].as_str().unwrap();
    assert!(env.contains("TERM=dumb"), "{env}");
    assert!(!env.lines().any(|l| l.starts_with("CARGO") || l.starts_with("RUST")), "{env}");
    let audit = f.call("app.audit.list", json!({ "appId": "red-app" })).await;
    assert!(!audit.to_string().contains("s3cr3t-value"));
}

async fn prompt_app(f: &Fx) -> Caller {
    let app = install_level3(&f, "ask-app", &["exec"], json!({ "exec": { "commands": ["sh"] } })).await;
    f.approve_with(&app, &["exec"], json!({
        "grantedScopes": { "exec": { "commands": ["sh"] } },
        "executionPolicy": { "exec": "prompt-each-time" }
    }))
    .await
    .unwrap();
    f.open_app("ask-app").await.0
}

async fn wait_prompt(f: &Fx) -> String {
    for _ in 0..200 {
        let pending = f.call("app.pendingPermissions", json!({ "appId": "ask-app" })).await;
        if let Some(id) = pending["requests"][0]["requestId"].as_str() {
            assert_eq!(pending["requests"][0]["title"], "Run command");
            assert!(pending["requests"][0]["description"].as_str().unwrap().contains("echo hi"));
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
        async move { with_caller(caller, svc.app_call_op("app.exec.run", &super::tests::params(&run))).await }
    });
    let id = wait_prompt(&f).await;
    let r = f.call("app.respondPermission", json!({ "requestId": id, "outcome": { "outcome": "selected", "optionId": "allow_once" } })).await;
    assert_eq!(r["resolved"], true);
    let out = call.await.unwrap().unwrap();
    assert_eq!(out["stdout"], "hi\n");
    let late = f.call("app.respondPermission", json!({ "requestId": id, "outcome": { "outcome": "cancelled" } })).await;
    assert_eq!(late["resolved"], false, "a repeated answer");

    // Reject.
    let call = tokio::spawn({
        let (caller, svc, run) = (caller.clone(), f.svc.clone(), run.clone());
        async move { with_caller(caller, svc.app_call_op("app.exec.run", &super::tests::params(&run))).await }
    });
    let id = wait_prompt(&f).await;
    f.call("app.respondPermission", json!({ "requestId": id, "outcome": { "outcome": "selected", "optionId": "reject_once" } })).await;
    assert_eq!(code(&call.await.unwrap().unwrap_err()), "user-denied");

    // A malformed outcome.
    let e = f.call_as(owner(), "app.respondPermission", json!({ "requestId": "x", "outcome": { "outcome": "maybe" } })).await.unwrap_err();
    assert_eq!(code(&e), "invalid-params");

    // Timeout.
    f.svc.apps.set_prompt_timeout(Duration::from_millis(200));
    let e = app_call(&caller, &f, "app.exec.run", run).await.unwrap_err();
    assert_eq!(code(&e), "user-denied");
    let pending = f.call("app.pendingPermissions", json!({})).await;
    assert_eq!(pending["requests"], json!([]));
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn user_picked_paths_reach_fs_and_symlinks_out_are_refused() {
    let f = fx().await;
    let app = install_level3(&f, "pick-app", &["fsRead"], json!({ "fs": { "read": ["$USER_PICK"] } })).await;
    let picked = f.root.join("picked");
    std::fs::create_dir_all(&picked).unwrap();
    std::fs::write(picked.join("a.txt"), "A").unwrap();
    let outside = f.root.join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(outside.join("s.txt"), "S").unwrap();
    std::os::unix::fs::symlink(&outside, picked.join("esc")).unwrap();
    f.approve_with(&app, &["fsRead"], json!({ "grantedScopes": { "fs": { "read": [picked] } } }))
        .await
        .unwrap();
    let (caller, _ended) = f.open_app("pick-app").await;
    let r = app_call(&caller, &f, "app.fs.read", json!({ "path": picked.join("a.txt") })).await.unwrap();
    assert_eq!(r["contentBase64"], "QQ==");
    let e = app_call(&caller, &f, "app.fs.read", json!({ "path": picked.join("esc/s.txt") })).await.unwrap_err();
    assert_eq!(code(&e), "path-outside-root");
    // A session grant reaches the outside file until the session ends.
    let sid = match &caller {
        Caller::App(a) => a.session_id.clone(),
        _ => unreachable!(),
    };
    let g = f.call("app.session.grantPath", json!({ "sessionId": sid, "path": outside.join("s.txt"), "access": "read" })).await;
    assert!(g["path"].as_str().unwrap().ends_with("s.txt"));
    let r = app_call(&caller, &f, "app.fs.read", json!({ "path": outside.join("s.txt") })).await.unwrap();
    assert_eq!(r["contentBase64"], "Uw==");
    // The daemon's own data dir is always blocked.
    let e = f
        .call_as(owner(), "app.session.grantPath", json!({ "sessionId": sid, "path": f.dir.path().join("data"), "access": "read" }))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "path-outside-root");
}
