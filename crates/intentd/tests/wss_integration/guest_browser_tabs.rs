//! Guest browser tabs (`guestBrowserTabs: 1`) over the real WSS wire: a
//! workspace guest lists a member workspace's tabs (the owner's included),
//! reports only its own client's tabs and only in member workspaces, acts
//! (`navigateTab` / `closeTab`) only on tabs its own client hosts, never
//! calls `browser.exec`, and a guest `syncTabs` never drops another client's
//! rows. Removing the guest from the workspace revokes the read.
use super::*;
use intent_core::WorkspaceRole;
use serde_json::json;

const FORBIDDEN: i64 = -32003;

async fn owner(srv: &Server, method: &str, params: Value) -> Value {
    let reply = wss_call(
        srv.port,
        srv.cfg.clone(),
        &json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}).to_string(),
    )
    .await;
    assert!(reply.get("error").is_none(), "{method}: {reply}");
    reply
}

/// A persistent owner connection (the administrator token), so its
/// `client.hello` identity hosts the tabs it reports.
async fn owner_connection(srv: &Server) -> Guest {
    let url = format!("wss://localhost:{}/ws?token={TOKEN}", srv.port);
    Guest {
        principal: intent_core::Principal {
            id: intent_core::PrincipalId::new(),
            identity: None,
            github_user_id: None,
            login: None,
            display_name: None,
            avatar_url: None,
            is_primary: true,
            created_at: now_iso(),
            updated_at: now_iso(),
        },
        ws: common::wss_connect_with_retry(srv.port, srv.cfg.clone(), &url).await,
        next_id: 100,
    }
}

fn tab_ids(reply: &Value) -> Vec<String> {
    reply["result"]["tabs"]
        .as_array()
        .unwrap_or_else(|| panic!("tabs: {reply}"))
        .iter()
        .map(|tab| tab["tabId"].as_str().unwrap().to_string())
        .collect()
}

fn tab(tab_id: &str, workspace: &WorkspaceId, url: &str) -> Value {
    json!({"tabId":tab_id,"workspaceId":workspace,"url":url})
}

/// The guest's `browser.navigateTab` to `url` while the owner's connection
/// answers the routed reverse `browser.exec`, asserting it carries
/// `dispatched` (a loopback URL is rewritten to daemon.localhost).
async fn navigate_answered(
    guest: &mut Guest,
    host: &mut Guest,
    workspace: &WorkspaceId,
    tab_id: &str,
    url: &str,
    dispatched: &str,
) -> Value {
    let call = guest.call("browser.navigateTab", json!({"tabId":tab_id,"url":url}));
    let answer = async {
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(15)),
            async {
                loop {
                    match host.ws.next().await {
                        Some(Ok(Message::Text(text))) => {
                            let request: Value = serde_json::from_str(&text).unwrap();
                            if request["method"] != "browser.exec" {
                                continue;
                            }
                            let action = &request["params"]["actions"][0];
                            assert_eq!(action["action"], "navigate", "{request}");
                            assert_eq!(action["url"], dispatched, "{request}");
                            assert_eq!(request["params"]["workspaceId"], workspace.0, "{request}");
                            let reply = json!({"jsonrpc":"2.0","id":request["id"],"result":{
                                "success":true,
                                "results":[{"action":"navigate","success":true,"result":{"tabId":tab_id}}]
                            }});
                            host.ws
                                .send(Message::Text(reply.to_string().into()))
                                .await
                                .unwrap();
                            return;
                        }
                        Some(Ok(Message::Ping(p))) => {
                            let _ = host.ws.send(Message::Pong(p)).await;
                        }
                        Some(Ok(_)) => {}
                        other => panic!("owner connection: {other:?}"),
                    }
                }
            },
        )
        .await
    };
    tokio::pin!(call);
    tokio::pin!(answer);
    tokio::select! {
        reply = &mut call => panic!("navigateTab {url} answered before reaching the owner: {reply}"),
        answered = &mut answer => answered.expect("routed navigate reaches the owner"),
    }
    call.await
}

#[track_caller]
fn assert_error(reply: &Value, what: &str) {
    assert!(reply.get("error").is_some(), "{what}: {reply}");
}

#[track_caller]
fn assert_forbidden(reply: &Value, what: &str) {
    assert_eq!(reply["error"]["code"], FORBIDDEN, "{what}: {reply}");
}

#[intent_test_macros::daemon_test]
async fn guest_browser_tabs_list_shared_and_write_only_their_own() {
    let srv = start_with_browser_routing().await;
    let created = owner(&srv, "workspace.create", json!({"title":"Shared tabs"})).await;
    let ws = WorkspaceId::from(created["result"]["workspace"]["id"].as_str().unwrap());
    let other = owner(&srv, "workspace.create", json!({"title":"Private tabs"})).await;
    let other = WorkspaceId::from(other["result"]["workspace"]["id"].as_str().unwrap());
    let mut guest = Guest::connect(&srv, &"e3".repeat(32)).await;
    srv.store
        .add_workspace_member(&ws, &guest.principal.id, WorkspaceRole::Collaborator)
        .await
        .unwrap();

    // Support discovery: `client.hello` and `system.capabilities`.
    let hello = guest.call("client.hello", json!({"name":"Guest"})).await;
    assert_eq!(
        hello["result"]["server"]["capabilities"]["guestBrowserTabs"], 1,
        "{hello}"
    );
    let guest_client = hello["result"]["clientId"].as_str().unwrap().to_string();
    let caps = owner(&srv, "system.capabilities", json!({})).await;
    assert_eq!(caps["result"]["guestBrowserTabs"], 1, "{caps}");

    // The owner hosts a tab in each workspace.
    let mut host = owner_connection(&srv).await;
    let hello = host
        .call(
            "client.hello",
            json!({"name":"Owner","capabilities":{"browserExec":true}}),
        )
        .await;
    assert!(hello.get("error").is_none(), "{hello}");
    for (id, workspace) in [("owner-tab", &ws), ("owner-private", &other)] {
        let reply = host
            .call(
                "browser.upsertTab",
                json!({"workspaceId":workspace,"tab":tab(id, workspace, "http://localhost:5173/")}),
            )
            .await;
        assert!(reply.get("error").is_none(), "{reply}");
    }

    // List: the member workspace shows the owner's tab; another is refused.
    let listed = guest
        .call("browser.listTabs", json!({"workspaceId":ws}))
        .await;
    assert_eq!(tab_ids(&listed), vec!["owner-tab"], "{listed}");
    assert_eq!(
        listed["result"]["tabs"][0]["hostConnected"], true,
        "{listed}"
    );
    let refused = guest
        .call("browser.listTabs", json!({"workspaceId":other}))
        .await;
    assert_error(&refused, "listTabs in a non-member workspace");

    // Events: browser:tab-* reach the guest for its member workspace only.
    // The non-member update is published first, so the first tab event the
    // guest sees must be the member workspace's.
    let subscribed = guest
        .call("events.subscribe", json!({"eventTypes":["browser:*"]}))
        .await;
    assert!(subscribed.get("error").is_none(), "{subscribed}");
    for (id, workspace, url) in [
        ("owner-private", &other, "http://localhost:5173/private"),
        ("owner-tab", &ws, "http://localhost:5173/v2"),
    ] {
        let reply = host
            .call(
                "browser.upsertTab",
                json!({"workspaceId":workspace,"tab":tab(id, workspace, url)}),
            )
            .await;
        assert!(reply.get("error").is_none(), "{reply}");
    }
    let event = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(15)),
        async {
            loop {
                match guest.ws.next().await {
                    Some(Ok(Message::Text(text))) => {
                        let frame: Value = serde_json::from_str(&text).unwrap();
                        if frame["method"] == "events.event" {
                            return frame["params"]["event"].clone();
                        }
                    }
                    Some(Ok(Message::Ping(p))) => {
                        let _ = guest.ws.send(Message::Pong(p)).await;
                    }
                    Some(Ok(_)) => {}
                    other => panic!("guest connection: {other:?}"),
                }
            }
        },
    )
    .await
    .expect("the guest sees the member workspace's tab event");
    assert_eq!(event["type"], "browser:tab-updated", "{event}");
    assert_eq!(event["workspaceId"], ws.0, "{event}");
    assert_eq!(event["data"]["tab"]["tabId"], "owner-tab", "{event}");
    assert_eq!(
        event["data"]["tab"]["url"], "http://localhost:5173/v2",
        "{event}"
    );

    // Upsert: its own tab in the member workspace, as its own client, never
    // agent-claimed; not another client's row, not a non-member workspace.
    let opened = guest
        .call(
            "browser.upsertTab",
            json!({"workspaceId":ws,"tab":{
                "tabId":"guest-tab","url":"https://example.com/",
                "ownerAgentId":"agent-x","ownerAgentName":"X"
            }}),
        )
        .await;
    assert!(opened.get("error").is_none(), "{opened}");
    assert_eq!(
        opened["result"]["tab"]["hostClientId"], guest_client,
        "{opened}"
    );
    assert!(
        opened["result"]["tab"]["ownerAgentId"].is_null(),
        "{opened}"
    );
    let takeover = guest
        .call(
            "browser.upsertTab",
            json!({"workspaceId":ws,"tab":tab("owner-tab", &ws, "https://evil.example/")}),
        )
        .await;
    assert_error(&takeover, "upsert over the owner's row");
    let outside = guest
        .call(
            "browser.upsertTab",
            json!({"workspaceId":other,"tab":tab("guest-outside", &other, "https://example.com/")}),
        )
        .await;
    assert_error(&outside, "upsert into a non-member workspace");
    let hosted = guest.call("browser.listTabs", json!({"hosted":true})).await;
    assert_eq!(tab_ids(&hosted), vec!["guest-tab"], "{hosted}");

    // Navigation of the owner's tab: an external page is routed to the
    // owner's client; file:, javascript:, an unparseable URL and a loopback
    // port no service of the workspace serves are refused before routing.
    let navigated = navigate_answered(
        &mut guest,
        &mut host,
        &ws,
        "owner-tab",
        "https://example.com/docs",
        "https://example.com/docs",
    )
    .await;
    assert!(navigated.get("error").is_none(), "{navigated}");
    let unserved = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    for url in [
        format!("http://localhost:{unserved}/"),
        format!("http://127.0.0.1:{unserved}/"),
        format!("http://app.localhost:{unserved}/"),
        format!("http://[::1]:{unserved}/"),
        "http://localhost/".to_string(),
        "http://192.168.1.10/admin".to_string(),
        "http://printer.local/".to_string(),
        "file:///etc/passwd".to_string(),
        "javascript:alert(1)".to_string(),
        "intent://local/note/spec".to_string(),
        "not a url".to_string(),
    ] {
        let reply = guest
            .call(
                "browser.navigateTab",
                json!({"tabId":"owner-tab","url":url}),
            )
            .await;
        assert_forbidden(&reply, &url);
    }

    // Close and exec: never on the owner's tab; exec is refused outright.
    for (method, params) in [
        (
            "browser.closeTab",
            json!({"tabId":"owner-tab","force":true}),
        ),
        (
            "browser.exec",
            json!({"workspaceId":ws,"actions":[{"action":"listTabs"}]}),
        ),
    ] {
        let reply = guest.call(method, params).await;
        assert_forbidden(&reply, method);
    }
    let removed = guest
        .call("browser.removeTab", json!({"tabId":"owner-tab"}))
        .await;
    assert_error(&removed, "removeTab of the owner's row");

    // Guest-hosted tabs are never routed (§5.45): a guest's hello is never a
    // browser client, so the owner's navigate or unforced close of the
    // guest's tab is the offline-host -32603; a forced close tombstones the
    // row, and the guest's next syncTabs gets it in `drop`.
    for (method, params) in [
        (
            "browser.navigateTab",
            json!({"tabId":"guest-tab","url":"https://example.com/other"}),
        ),
        ("browser.closeTab", json!({"tabId":"guest-tab"})),
    ] {
        let reply = wss_call(
            srv.port,
            srv.cfg.clone(),
            &json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}).to_string(),
        )
        .await;
        assert_eq!(reply["error"]["code"], -32603, "{method}: {reply}");
        assert!(
            reply["error"]["message"]
                .as_str()
                .is_some_and(|m| m.contains("is not connected")),
            "{method}: {reply}"
        );
    }
    owner(
        &srv,
        "browser.closeTab",
        json!({"tabId":"guest-tab","force":true}),
    )
    .await;

    // Sync: the snapshot reconciles only the guest's own rows. The owner's
    // id, the guest's force-closed tab and a non-member workspace's row come
    // back as `drop`; the owner's rows stay.
    let synced = guest
        .call(
            "browser.syncTabs",
            json!({"tabs":[
                tab("guest-tab", &ws, "https://example.com/"),
                tab("guest-tab-2", &ws, "https://example.com/2"),
                tab("owner-tab", &ws, "https://evil.example/"),
                tab("guest-outside", &other, "https://example.com/"),
            ]}),
        )
        .await;
    assert!(synced.get("error").is_none(), "{synced}");
    let mut dropped: Vec<&str> = synced["result"]["drop"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    dropped.sort_unstable();
    assert_eq!(
        dropped,
        vec!["guest-outside", "guest-tab", "owner-tab"],
        "{synced}"
    );
    let listed = owner(&srv, "browser.listTabs", json!({"workspaceId":ws})).await;
    assert_eq!(
        tab_ids(&listed),
        vec!["owner-tab", "guest-tab-2"],
        "{listed}"
    );
    assert_eq!(
        listed["result"]["tabs"][0]["url"], "http://localhost:5173/v2",
        "{listed}"
    );
    let listed = owner(&srv, "browser.listTabs", json!({"workspaceId":other})).await;
    assert_eq!(tab_ids(&listed), vec!["owner-private"], "{listed}");

    // Its own tab passes the ownership gate: a forced close tombstones it
    // (the guest is never a reverse target, so nothing is routed to it).
    let closed = guest
        .call(
            "browser.closeTab",
            json!({"tabId":"guest-tab-2","force":true}),
        )
        .await;
    assert!(closed.get("error").is_none(), "{closed}");
    let removed = guest
        .call("browser.removeTab", json!({"tabId":"guest-tab-2"}))
        .await;
    assert!(removed.get("error").is_none(), "{removed}");

    // Removal from the workspace revokes the read at once.
    srv.store
        .remove_workspace_member(&ws, &guest.principal.id)
        .await
        .unwrap();
    let revoked = guest
        .call("browser.listTabs", json!({"workspaceId":ws}))
        .await;
    assert_error(&revoked, "listTabs after removal");
}

/// A guest may send the owner's tab to a loopback port a running service
/// script of the workspace serves (the guest preview rule), under any
/// loopback spelling. Linux only, like the preview test it reuses.
#[cfg(target_os = "linux")]
#[intent_test_macros::daemon_test]
async fn guest_navigates_a_shared_tab_to_a_served_service_port() {
    let Some(node) = intent_providers::resolve_on_path("node") else {
        eprintln!("skipping: node is not on PATH");
        return;
    };
    let srv = start_with_browser_routing().await;
    let created = owner(&srv, "workspace.create", json!({"title":"Served"})).await;
    let ws = WorkspaceId::from(created["result"]["workspace"]["id"].as_str().unwrap());
    let mut guest = Guest::connect(&srv, &"e4".repeat(32)).await;
    srv.store
        .add_workspace_member(&ws, &guest.principal.id, WorkspaceRole::Collaborator)
        .await
        .unwrap();
    let hello = guest.call("client.hello", json!({"name":"Guest"})).await;
    assert!(hello.get("error").is_none(), "{hello}");
    let mut host = owner_connection(&srv).await;
    let hello = host
        .call(
            "client.hello",
            json!({"name":"Owner","capabilities":{"browserExec":true}}),
        )
        .await;
    assert!(hello.get("error").is_none(), "{hello}");
    let reply = host
        .call(
            "browser.upsertTab",
            json!({"workspaceId":ws,"tab":tab("owner-tab", &ws, "https://example.com/")}),
        )
        .await;
    assert!(reply.get("error").is_none(), "{reply}");

    let port = super::guest_service_preview::free_port();
    let script = format!("require('net').createServer((s) => s.end()).listen({port}, '127.0.0.1')");
    let command = format!("'{}' -e \"{script}\"", node.display());
    let created = owner(
        &srv,
        "script.create",
        json!({"workspaceId":ws,"name":"preview","command":command,"mode":"service"}),
    )
    .await;
    let script_id = created["result"]["id"].as_str().unwrap().to_string();
    owner(
        &srv,
        "script.start",
        json!({"workspaceId":ws,"scriptId":script_id}),
    )
    .await;
    super::guest_service_preview::await_served_ports(&srv, &ws, &script_id, Some(vec![port])).await;

    // The spellings the owner's app maps to the daemon are dispatched as
    // daemon.localhost; every other loopback spelling would load on the
    // owner's own machine, so it is refused even on a served port.
    for (url, dispatched) in [
        (
            format!("http://localhost:{port}/"),
            format!("http://daemon.localhost:{port}/"),
        ),
        (
            format!("http://127.0.0.1:{port}/app?x=1#top"),
            format!("http://daemon.localhost:{port}/app?x=1#top"),
        ),
        (
            format!("http://[::1]:{port}/"),
            format!("http://daemon.localhost:{port}/"),
        ),
        (
            format!("http://daemon.localhost:{port}/"),
            format!("http://daemon.localhost:{port}/"),
        ),
    ] {
        let navigated =
            navigate_answered(&mut guest, &mut host, &ws, "owner-tab", &url, &dispatched).await;
        assert!(navigated.get("error").is_none(), "{url}: {navigated}");
    }
    for url in [
        format!("http://client.localhost:{port}/"),
        format!("http://preview.localhost:{port}/"),
        format!("http://localhost.:{port}/"),
        format!("http://127.0.0.2:{port}/"),
        format!("http://0x7f.0.0.1:{port}/"),
        format!("http://[::ffff:127.0.0.1]:{port}/"),
    ] {
        let reply = guest
            .call(
                "browser.navigateTab",
                json!({"tabId":"owner-tab","url":url}),
            )
            .await;
        assert_forbidden(&reply, &url);
    }

    owner(
        &srv,
        "script.stop",
        json!({"workspaceId":ws,"scriptId":script_id}),
    )
    .await;
    super::guest_service_preview::await_served_ports(&srv, &ws, &script_id, None).await;
    let reply = guest
        .call(
            "browser.navigateTab",
            json!({"tabId":"owner-tab","url":format!("http://localhost:{port}/")}),
        )
        .await;
    assert_forbidden(&reply, "a port no longer served");
}
