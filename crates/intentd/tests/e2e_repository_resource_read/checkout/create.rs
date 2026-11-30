//! `sourceControl.checkout.namespaces` / `checkout.createProject`
//! (repository-checkout.md "Creating a project") over pinned TLS WSS.
use super::*;

const NEW_PATH: &str = "Team/Sub/new-app";
const NEW_ROUTE: &str = "/api/v4/projects/Team%2FSub%2Fnew-app";
/// 1,020 bytes: with "/abcd" the project path is 1,025 bytes, over the limit.
static NAMESPACE_1020: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| format!("{}/{}", "a".repeat(510), "b".repeat(509)));

fn created() -> Value {
    json!({"id":77,"path_with_namespace":NEW_PATH,"web_url":format!("{INSTANCE}/{NEW_PATH}"),"default_branch":"main"})
}
fn create_query(capture: &Value, namespace: &str, name: &str) -> Value {
    let mut q = bound(capture);
    q["namespacePath"] = json!(namespace);
    q["name"] = json!(name);
    q
}
fn routes(server: &Server) -> Vec<(String, String)> {
    server.state.routes.lock().unwrap().clone()
}

#[intent_test_macros::daemon_test]
async fn checkout_namespaces_list_personal_first_with_opt_in_avatars() {
    let h = Harness::with_workspace(false).await;
    let server = h.server.as_ref().unwrap();
    set(
        server,
        "/api/v4/namespaces",
        json!([
            {"id":5,"kind":"group","full_path":"Team/Sub","name":"Sub","avatar_url":"uploads/sub.png"},
            {"id":2,"kind":"user","full_path":"fixture","name":"Fixture"}
        ]),
        None,
    );
    let mut client = h.wss(TOKEN).await;
    let hello = client.rpc("client.hello", json!({})).await;
    assert_eq!(success(&hello)["server"]["capabilities"]["repoCreate"], 1);

    let plain = capture(&mut client).await;
    let mut query = bound(&plain);
    query["query"] = json!("Su");
    let page = client.rpc("sourceControl.checkout.namespaces", query).await;
    // The personal namespace (GET /user: "fixture") does not match "Su"; the
    // user row GET /namespaces also returns is never repeated.
    assert_eq!(
        ready(&page),
        &json!({"items":[{"fullPath":"Team/Sub","name":"Sub","kind":"group"}]})
    );
    let (method, path) = routes(server)
        .into_iter()
        .rev()
        .find(|(_, p)| p.starts_with("/api/v4/namespaces"))
        .unwrap();
    assert_eq!(method, "GET");
    assert!(path.starts_with("/api/v4/namespaces?"), "{path}");
    assert!(path.contains("search=Su"), "{path}");

    let opted = ready(
        &client
            .rpc(
                "sourceControl.checkout.capture",
                json!({"provider":"gitlab","instanceBaseUrl":INSTANCE,"includeOwnerAvatar":true}),
            )
            .await,
    )
    .clone();
    let page = client
        .rpc("sourceControl.checkout.namespaces", bound(&opted))
        .await;
    assert_eq!(
        ready(&page)["items"][1]["avatarUrl"],
        format!("{INSTANCE}/uploads/sub.png")
    );

    // A namespaces cursor is bound to its own capture and kind.
    let mut foreign = bound(&plain);
    foreign["cursor"] = json!("not-a-cursor");
    let invalid = client
        .rpc("sourceControl.checkout.namespaces", foreign)
        .await;
    assert_eq!(invalid["error"]["code"], -32602, "{invalid}");
    client.close().await;

    // Host Owner only: a Member's capture works but creation methods do not.
    let mut member = h.wss(MEMBER).await;
    let checkout = capture(&mut member).await;
    let before = server.count();
    for method in [
        "sourceControl.checkout.namespaces",
        "sourceControl.checkout.createProject",
    ] {
        let mut params = bound(&checkout);
        if method.ends_with("createProject") {
            params["namespacePath"] = json!("Team/Sub");
            params["name"] = json!("app");
        }
        let refused = member.rpc(method, params).await;
        assert_eq!(refused["error"]["code"], -32003, "{method}: {refused}");
        assert_eq!(
            refused["error"]["data"],
            json!({"code":"forbidden","detail":"repo-create-owner-only"}),
            "{method}"
        );
    }
    assert_eq!(server.count(), before, "no forge request for a Member");
    member.close().await;
    h.finish().await;
}

#[intent_test_macros::daemon_test]
async fn checkout_create_project_creates_once_and_the_project_is_observed() {
    let h = Harness::with_workspace(false).await;
    let server = h.server.as_ref().unwrap();
    set(
        server,
        "/api/v4/namespaces/Team%2FSub",
        json!({"id":5,"kind":"group","full_path":"Team/Sub"}),
        None,
    );
    set(server, "/api/v4/projects", created(), None);
    set(
        server,
        &format!("{NEW_ROUTE}/repository/branches"),
        json!([{"name":"main","commit":{"id":"0123456789012345678901234567890123456789"},"protected":true}]),
        None,
    );
    let mut client = h.wss(TOKEN).await;
    let checkout = capture(&mut client).await;

    // Invalid params are -32602 before any forge request.
    let before = server.count();
    for (namespace, name) in [
        ("Team/Sub", "new-app.git"),
        ("Team/Sub", "bad/name"),
        ("Team/Sub", ".."),
        ("Team//Sub", "ok"),
        ("", "ok"),
        ("Team/Sub", "-app"),
        (NAMESPACE_1020.as_str(), "abcd"),
    ] {
        let response = client
            .rpc(
                "sourceControl.checkout.createProject",
                create_query(&checkout, namespace, name),
            )
            .await;
        assert_eq!(
            response["error"]["code"], -32602,
            "{namespace}/{name}: {response}"
        );
    }
    let mut bad_visibility = create_query(&checkout, "Team/Sub", "new-app");
    bad_visibility["visibility"] = json!("internal");
    let response = client
        .rpc("sourceControl.checkout.createProject", bad_visibility)
        .await;
    assert_eq!(response["error"]["code"], -32602, "{response}");
    assert_eq!(
        server.count(),
        before,
        "no forge request for invalid params"
    );

    // The documented name check: a 404 for the unused path is `not-found`
    // ("available"), and it does not stop creating and selecting that name.
    server.set(NEW_ROUTE, 404);
    let mut check = bound(&checkout);
    check["projectPath"] = json!(NEW_PATH);
    // Checking the same unused name again (the user retypes it) is still
    // `not-found`, answered without another forge request.
    for attempt in 0..2 {
        let available = client
            .rpc("sourceControl.checkout.project", check.clone())
            .await;
        assert_eq!(
            success(&available),
            &json!({"status":"unavailable","reason":"not-found"}),
            "check {attempt}: {available}"
        );
    }
    let before = server.count();

    let response = client
        .rpc(
            "sourceControl.checkout.createProject",
            create_query(&checkout, "Team/Sub", "new-app"),
        )
        .await;
    assert_eq!(
        response,
        json!({"jsonrpc":"2.0","id":response["id"],"result":{"status":"ready","value":{"project":{
            "projectPath":NEW_PATH,"name":"new-app","namespace":"Team/Sub",
            "webUrl":format!("{INSTANCE}/{NEW_PATH}"),
            "cloneUrl":format!("{INSTANCE}/{NEW_PATH}.git"),"defaultBranch":"main"
        }}}})
    );
    let calls = routes(server);
    assert_eq!(
        calls[before..],
        [
            (
                "GET".to_string(),
                "/api/v4/namespaces/Team%2FSub".to_string()
            ),
            ("POST".to_string(), "/api/v4/projects".to_string()),
        ]
    );

    // The created project is observed on this capture: branches reuse it
    // without another project lookup.
    let mut branches = bound(&checkout);
    branches["projectPath"] = json!(NEW_PATH);
    let page = client
        .rpc("sourceControl.checkout.branches", branches)
        .await;
    assert_eq!(ready(&page)["items"][0]["name"], "main");
    assert_eq!(ready(&page)["defaultBranch"], "main");
    assert_eq!(
        routes(server)
            .iter()
            .filter(|(_, p)| p == NEW_ROUTE)
            .count(),
        1,
        "only the name check read the project; branches reuse the created one"
    );
    assert!(h
        .store
        .list_workspaces(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
        .await
        .unwrap()
        .is_empty());
    client.close().await;
    h.finish().await;
}

#[intent_test_macros::daemon_test]
async fn checkout_create_project_maps_taken_names_and_denied_namespaces() {
    let h = Harness::with_workspace(false).await;
    let server = h.server.as_ref().unwrap();
    set(
        server,
        "/api/v4/namespaces/Team%2FSub",
        json!({"id":5,"kind":"group","full_path":"Team/Sub"}),
        None,
    );
    server.state.replies.lock().unwrap().insert(
        "/api/v4/projects".into(),
        (
            400,
            json!({"message":{"path":["has already been taken"],"name":["has already been taken"]}}),
        ),
    );
    server.set("/api/v4/namespaces/Locked", 403);
    set(
        server,
        "/api/v4/namespaces",
        json!([{"id":5,"kind":"group","full_path":"Team/Sub","name":"Sub"}]),
        None,
    );
    let mut client = h.wss(TOKEN).await;
    let checkout = capture(&mut client).await;

    let taken = client
        .rpc(
            "sourceControl.checkout.createProject",
            create_query(&checkout, "Team/Sub", "new-app"),
        )
        .await;
    assert_eq!(
        success(&taken),
        &json!({"status":"unavailable","reason":"name-taken"})
    );
    let denied = client
        .rpc(
            "sourceControl.checkout.createProject",
            create_query(&checkout, "Locked", "new-app"),
        )
        .await;
    assert_eq!(
        success(&denied),
        &json!({"status":"unavailable","reason":"invalid-target"})
    );
    // The capture survives both refusals.
    let page = client
        .rpc("sourceControl.checkout.namespaces", bound(&checkout))
        .await;
    assert_eq!(success(&page)["status"], "ready", "{page}");
    client.close().await;
    h.finish().await;
}
