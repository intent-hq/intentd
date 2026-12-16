use std::time::Duration;

use intent_core::events::{BROWSER_TAB_CLOSED, BROWSER_TAB_OPENED, BROWSER_TAB_UPDATED};
use intent_core::{
    BrowserTabInput, BrowserTabVisibility, ClientHostInfo, ClientId, Event, WorkspaceId,
};
use intent_store::Store;
use serde_json::json;

use crate::browser_tabs::BrowserTabOpsExt;
use crate::browser_tabs::BrowserTabRoutingExt;
use intent_services::feature_api::tests::{workspace, TempDb};
use intent_services::feature_api::{EventBus, Services, Subscription, SubscriptionFilter};

fn input(ws: &WorkspaceId, tab_id: &str) -> BrowserTabInput {
    BrowserTabInput {
        navigation_only: false,
        tab_id: tab_id.to_string(),
        workspace_id: ws.clone(),
        url: format!("https://example.test/{tab_id}"),
        requested_url: None,
        title: None,
        owner_agent_id: None,
        owner_agent_name: None,
        visibility: BrowserTabVisibility::default(),
        emulated_size: None,
        displayed: None,
    }
}

fn tab_id_of(ev: &Event) -> &str {
    ev.data["tab"]["tabId"].as_str().expect("tab id")
}

async fn recv_one(sub: &mut Subscription) -> Vec<Event> {
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        sub.recv(),
    )
    .await
    .expect("batch in time")
    .expect("subscription open")
}

/// A `tabId` is bound to the workspace that created it. Events are
/// workspace-scoped, so letting a report move the row would strand the old
/// workspace's subscribers with a ghost tab; instead a report naming another
/// `workspaceId` is rejected with `InvalidParams` (-32602) on both the
/// `upsertTab` and the `syncTabs` path, publishes nothing to either
/// workspace, and leaves the row where it was. A same-workspace update
/// afterwards still flows, so the rejection is side-effect free.
#[tokio::test]
async fn workspace_change_is_rejected_without_events_or_row_changes() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_a = WorkspaceId::new();
    let ws_b = WorkspaceId::new();
    store
        .insert_workspace(&workspace(&ws_a))
        .await
        .expect("ws a");
    store
        .insert_workspace(&workspace(&ws_b))
        .await
        .expect("ws b");
    let host = ClientId::from_string("desktop-a");
    store
        .upsert_client(
            &host,
            Some("Desktop A"),
            Some(&json!({ "browserExec": true })),
            &ClientHostInfo::default(),
        )
        .await
        .expect("client");
    let bus = EventBus::new(store.clone());
    let services = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()))
        .with_event_bus(bus.clone());
    let subscribe = |ws: &WorkspaceId| {
        bus.subscribe(SubscriptionFilter {
            workspace_id: Some(ws.0.clone()),
            event_types: vec!["browser:*".to_string()],
            ..Default::default()
        })
    };
    let mut sub_a = subscribe(&ws_a);
    let mut sub_b = subscribe(&ws_b);

    services
        .browser_tab_upsert(host.clone(), input(&ws_a, "t-1"))
        .await
        .expect("open in a");
    let opened = recv_one(&mut sub_a).await;
    assert_eq!(opened.len(), 1);
    assert_eq!(opened[0].event_type, BROWSER_TAB_OPENED);

    let before = store.list_browser_tabs(&ws_a).await.expect("list a");
    assert_eq!(before.len(), 1);

    // upsertTab naming workspace b for a's tab.
    let err = services
        .browser_tab_upsert(host.clone(), input(&ws_b, "t-1"))
        .await
        .expect_err("workspace change rejected");
    assert!(
        matches!(err, intent_core::Error::InvalidParams(_)),
        "{err:?}"
    );

    // syncTabs naming workspace b for a's tab: the whole snapshot is
    // rejected — the new row written ahead of the offending one in the same
    // transaction is rolled back, not partially applied.
    let err = services
        .browser_tabs_sync(
            host.clone(),
            vec![input(&ws_b, "t-new"), input(&ws_b, "t-1")],
        )
        .await
        .expect_err("workspace change rejected in sync");
    assert!(
        matches!(err, intent_core::Error::InvalidParams(_)),
        "{err:?}"
    );

    assert_eq!(
        store.list_browser_tabs(&ws_a).await.expect("list a"),
        before,
        "row untouched"
    );
    assert!(store
        .list_browser_tabs(&ws_b)
        .await
        .expect("list b")
        .is_empty());

    // Nothing was published to either workspace: the next event on a is the
    // legitimate same-workspace update, and b's stream stays silent.
    let mut changed = input(&ws_a, "t-1");
    changed.title = Some("after".to_string());
    services
        .browser_tab_upsert(host.clone(), changed)
        .await
        .expect("same-workspace update");
    let updated = recv_one(&mut sub_a).await;
    assert_eq!(updated.len(), 1, "{updated:?}");
    assert_eq!(updated[0].event_type, BROWSER_TAB_UPDATED);
    assert_eq!(tab_id_of(&updated[0]), "t-1");
    assert_eq!(updated[0].data["changes"], json!({ "title": "after" }));
    assert!(
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(200)),
            sub_b.recv()
        )
        .await
        .is_err(),
        "workspace b received an event for a rejected report"
    );
}

/// A `removeTab` racing a large `syncTabs` must not publish `tab-closed` for
/// an id before that snapshot's stale `tab-opened` for the same id: the
/// database ends without the row, so the subscriber's last word on the id
/// has to be `closed`. Each mutation holds `browser_tab_gate` across its
/// store transaction and its complete event publication, which orders the
/// stream as [opened, closed] for the removed id.
#[tokio::test]
async fn remove_racing_sync_never_publishes_a_stale_opened_after_closed() {
    const TABS: usize = 150;
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store.insert_workspace(&workspace(&ws)).await.expect("ws");
    let host = ClientId::from_string("desktop-a");
    store
        .upsert_client(
            &host,
            Some("Desktop A"),
            Some(&json!({ "browserExec": true })),
            &ClientHostInfo::default(),
        )
        .await
        .expect("client");
    let bus = EventBus::new(store.clone());
    let services = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()))
        .with_event_bus(bus.clone());
    let mut sub = bus.subscribe(SubscriptionFilter {
        workspace_id: Some(ws.0.clone()),
        event_types: vec!["browser:*".to_string()],
        ..Default::default()
    });

    let last = format!("t-{}", TABS - 1);
    let snapshot: Vec<BrowserTabInput> = (0..TABS).map(|i| input(&ws, &format!("t-{i}"))).collect();
    let sync = tokio::spawn({
        let services = services.clone();
        let host = host.clone();
        async move { services.browser_tabs_sync(host, snapshot).await }
    });

    // Once the first `tab-opened` is out, the snapshot is committed and sync
    // is mid-publication; a remove issued now is the reviewer's race.
    let mut seen: Vec<Event> = Vec::new();
    let first = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        sub.recv(),
    )
    .await
    .expect("first batch in time")
    .expect("subscription open");
    assert!(first.iter().any(|e| e.event_type == BROWSER_TAB_OPENED));
    seen.extend(first);
    services
        .browser_tab_remove(host.clone(), last.clone())
        .await
        .expect("remove");
    let drop = sync.await.expect("sync task").expect("sync");
    assert!(drop.is_empty(), "nothing to drop: {drop:?}");

    // Drain until every opened and the one closed have been delivered.
    let deadline =
        tokio::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
    while seen
        .iter()
        .filter(|e| e.event_type == BROWSER_TAB_OPENED)
        .count()
        < TABS
        || !seen.iter().any(|e| e.event_type == BROWSER_TAB_CLOSED)
    {
        let batch = tokio::time::timeout_at(deadline, sub.recv())
            .await
            .unwrap_or_else(|_| panic!("events still missing after deadline: {}", seen.len()))
            .expect("subscription open");
        seen.extend(batch);
    }

    let last_events: Vec<&str> = seen
        .iter()
        .filter(|e| tab_id_of(e) == last)
        .map(|e| e.event_type.as_str())
        .collect();
    assert_eq!(
        last_events,
        vec![BROWSER_TAB_OPENED, BROWSER_TAB_CLOSED],
        "removed id must never be re-opened by a stale snapshot event"
    );
    assert!(
        store.get_browser_tab(&last).await.expect("get").is_none(),
        "the removed row is gone"
    );
    // Every id's final event agrees with the database: open rows end on
    // `opened`, the removed one on `closed`.
    let open: std::collections::HashSet<String> = store
        .list_browser_tabs(&ws)
        .await
        .expect("list")
        .into_iter()
        .map(|t| t.tab_id)
        .collect();
    assert_eq!(open.len(), TABS - 1);
    for i in 0..TABS {
        let id = format!("t-{i}");
        let final_event = seen
            .iter()
            .rev()
            .find(|e| tab_id_of(e) == id)
            .map(|e| e.event_type.as_str())
            .expect("every id has an event");
        let expected = if open.contains(&id) {
            BROWSER_TAB_OPENED
        } else {
            BROWSER_TAB_CLOSED
        };
        assert_eq!(final_event, expected, "{id}");
    }
}

/// Identity changes do not migrate persistent pins, tab hosts or old drafts on
/// their own: routing, pins and drafts never resolve an id by a common suffix,
/// which is not ownership proof. The one implicit move is the guarded
/// `client.hello` rehome of open tabs from superseded ids
/// (`hello_rehome_moves_stranded_tabs_but_not_live_or_widened_hosts`), which
/// leaves pins and drafts alone.
#[tokio::test]
async fn identity_drift_preserves_legacy_pins_tab_hosts_and_client_scoped_drafts() {
    use intent_core::{AgentId, ReverseTarget};

    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.unwrap();
    let ws = WorkspaceId::new();
    store.insert_workspace(&workspace(&ws)).await.unwrap();
    let agent = AgentId::from_string("draft-agent");
    let services = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()));
    for (index, old) in ["desktop", "alice:desktop"].into_iter().enumerate() {
        let old = ClientId::from_string(old);
        let drifted = ClientId::from_string(format!("bob:{}", old.as_str()));
        for id in [&old, &drifted] {
            store
                .upsert_client(
                    id,
                    Some("Desktop"),
                    Some(&json!({"browserExec": true})),
                    &ClientHostInfo::default(),
                )
                .await
                .unwrap();
        }
        store
            .set_workspace_browser_client(&ws, Some(&old))
            .await
            .unwrap();
        let tab = services
            .browser_tab_upsert(old.clone(), input(&ws, &format!("tab-{index}")))
            .await
            .unwrap();
        store
            .upsert_draft(&ws, &agent, &old, "legacy draft", None)
            .await
            .unwrap();
        assert_eq!(
            services.driving_client_target(&ws).await.unwrap(),
            ReverseTarget::Pinned(old.clone())
        );
        assert_eq!(
            services.browser_tab_route_target(&tab).await.unwrap(),
            ReverseTarget::Client(old.clone())
        );
        assert!(store
            .get_draft(&ws, &agent, &drifted)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            store
                .get_draft(&ws, &agent, &old)
                .await
                .unwrap()
                .unwrap()
                .text,
            "legacy draft"
        );
        assert_eq!(
            store
                .get_browser_tab(&tab.tab_id)
                .await
                .unwrap()
                .unwrap()
                .host_client_id,
            old
        );
        store.set_workspace_browser_client(&ws, None).await.unwrap();
        let mut claimed = input(&ws, &tab.tab_id);
        claimed.owner_agent_id = Some(agent.clone());
        let tab = services
            .browser_tab_upsert(old.clone(), claimed)
            .await
            .unwrap();
        assert_eq!(
            services.driving_client_target(&ws).await.unwrap(),
            ReverseTarget::Client(old.clone())
        );
        assert_eq!(
            services.browser_tab_route_target(&tab).await.unwrap(),
            ReverseTarget::Client(old.clone())
        );
        services.browser_tab_remove(old, tab.tab_id).await.unwrap();
    }
}

/// Superseded-id rehome on `client.hello` (intent-hq/intent#8045): a tab
/// stranded under an earlier id of the hello'd device moves to its current
/// id with one `browser:tab-updated { changes: { hostClientId } }`; a
/// superseded id that is live right now keeps its tabs; and an
/// administrator-only id never moves under an id whose head is a principal of
/// this daemon (a collaborator could hello as it).
#[tokio::test]
async fn hello_rehome_moves_stranded_tabs_but_not_live_or_widened_hosts() {
    use intent_core::{AgentId, Principal, PrincipalId, WorkspaceApi};

    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store.insert_workspace(&workspace(&ws)).await.expect("ws");
    let collaborator = Principal {
        id: PrincipalId::from_string("p-bob"),
        identity: None,
        github_user_id: None,
        login: None,
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: intent_core::now_iso(),
        updated_at: intent_core::now_iso(),
    };
    store
        .upsert_principal(&collaborator)
        .await
        .expect("principal");
    for id in [
        "60420340",
        "4d61d017:60420340",
        "aaccc21a:4d61d017:60420340",
        "live-old",
        "x:live-old",
        "desktop",
        "p-bob:desktop",
        "p-bob:bobs-device",
        "zzz:p-bob:bobs-device",
        "user-old",
        "x:user-old",
    ] {
        store
            .upsert_client(
                &ClientId::from_string(id),
                Some("Desktop"),
                Some(&json!({ "browserExec": true })),
                &ClientHostInfo::default(),
            )
            .await
            .expect("client");
    }
    let bus = EventBus::new(store.clone());
    let services = crate::test_runtime::with_runtime(Services::new(store.clone()))
        .with_event_bus(bus.clone())
        .with_reverse_dispatch(super::browser_client_pin_tests::FakeRegistry::new(&[(
            "live-old",
            Some("Still here"),
            true,
        )]));
    let mut stranded = input(&ws, "stranded");
    stranded.owner_agent_id = Some(AgentId::from_string("agent-1"));
    stranded.visibility = BrowserTabVisibility::Hidden;
    store
        .set_workspace_browser_client(&ws, Some(&ClientId::from_string("60420340")))
        .await
        .expect("pin");
    for (host, tab) in [
        ("60420340", stranded),
        ("live-old", input(&ws, "live-tab")),
        ("desktop", input(&ws, "admin-tab")),
        ("p-bob:bobs-device", input(&ws, "bob-tab")),
        ("user-old", input(&ws, "user-tab")),
    ] {
        services
            .browser_tab_upsert(ClientId::from_string(host), tab)
            .await
            .expect("seed tab");
    }
    let mut sub = bus.subscribe(SubscriptionFilter {
        workspace_id: Some(ws.0.clone()),
        event_types: vec!["browser:*".to_string()],
        ..Default::default()
    });

    let current = ClientId::from_string("aaccc21a:4d61d017:60420340");
    let moved = services
        .rehome_superseded_browser_tabs(
            current.clone(),
            vec![
                ClientId::from_string("4d61d017:60420340"),
                ClientId::from_string("60420340"),
            ],
        )
        .await
        .expect("rehome");
    assert_eq!(moved, 1);
    let events = recv_one(&mut sub).await;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event_type, BROWSER_TAB_UPDATED);
    assert_eq!(tab_id_of(&events[0]), "stranded");
    assert_eq!(
        events[0].data["changes"],
        json!({ "hostClientId": "aaccc21a:4d61d017:60420340" })
    );
    let row = store.get_browser_tab("stranded").await.unwrap().unwrap();
    assert_eq!(row.host_client_id, current);
    assert_eq!(row.owner_agent_id, Some(AgentId::from_string("agent-1")));
    assert_eq!(
        store.workspace_browser_client(&ws).await.unwrap(),
        Some(ClientId::from_string("60420340")),
        "pins are never migrated implicitly"
    );

    let live = services
        .rehome_superseded_browser_tabs(
            ClientId::from_string("x:live-old"),
            vec![ClientId::from_string("live-old")],
        )
        .await
        .expect("live rehome");
    assert_eq!(live, 0, "a live superseded host keeps its tabs");
    assert_eq!(
        store
            .get_browser_tab("live-tab")
            .await
            .unwrap()
            .unwrap()
            .host_client_id
            .as_str(),
        "live-old"
    );

    let widened = services
        .rehome_superseded_browser_tabs(
            ClientId::from_string("p-bob:desktop"),
            vec![ClientId::from_string("desktop")],
        )
        .await
        .expect("widened rehome");
    assert_eq!(widened, 0, "p-bob could hello as the new id");
    assert_eq!(
        store
            .get_browser_tab("admin-tab")
            .await
            .unwrap()
            .unwrap()
            .host_client_id
            .as_str(),
        "desktop"
    );

    let narrowed = services
        .rehome_superseded_browser_tabs(
            ClientId::from_string("zzz:p-bob:bobs-device"),
            vec![ClientId::from_string("p-bob:bobs-device")],
        )
        .await
        .expect("narrowed rehome");
    assert_eq!(narrowed, 0, "p-bob could not hello as the new id");
    assert_eq!(
        store
            .get_browser_tab("bob-tab")
            .await
            .unwrap()
            .unwrap()
            .host_client_id
            .as_str(),
        "p-bob:bobs-device"
    );

    let unclaimed = services
        .rehome_superseded_browser_tabs(
            ClientId::from_string("x:user-old"),
            vec![ClientId::from_string("user-old")],
        )
        .await
        .expect("unclaimed rehome");
    assert_eq!(unclaimed, 1, "unclaimed tabs move too");

    let blind = crate::test_runtime::with_runtime(Services::new(store.clone()));
    let mut seed = input(&ws, "blind-tab");
    seed.owner_agent_id = None;
    services
        .browser_tab_upsert(ClientId::from_string("user-old"), seed)
        .await
        .expect("seed blind tab");
    assert_eq!(
        blind
            .rehome_superseded_browser_tabs(
                ClientId::from_string("x:user-old"),
                vec![ClientId::from_string("user-old")],
            )
            .await
            .expect("blind rehome"),
        0,
        "without a reverse registry liveness is unknown: nothing moves"
    );
}

/// A reverse registry whose live set the test flips at will; `bind_on_read`
/// joins the live set right after the first `live_clients` read, as a host
/// binding between a rehome's liveness snapshot and its commit would.
#[derive(Default)]
struct LiveSet(
    std::sync::Mutex<Vec<ClientId>>,
    std::sync::Mutex<Option<ClientId>>,
);

impl intent_core::AgentReverseDispatch for LiveSet {
    fn is_connected(&self) -> bool {
        !self.0.lock().unwrap().is_empty()
    }
    fn live_clients(&self) -> Vec<intent_core::ReverseLiveClient> {
        let snapshot = self.0.lock().unwrap().clone();
        let late = self.1.lock().unwrap().take();
        if let Some(late) = late {
            self.0.lock().unwrap().push(late);
        }
        snapshot
            .iter()
            .map(|id| intent_core::ReverseLiveClient {
                principal_id: None,
                host_role: None,
                login: None,
                display_name: None,
                avatar_url: None,
                identity: None,
                client_id: id.clone(),
                name: None,
                capabilities: json!({ "browserExec": true }),
                host: ClientHostInfo::default(),
                connections: 1,
                transports: vec!["wss".to_string()],
                connected_at: "2026-10-29T00:00:00Z".to_string(),
            })
            .collect()
    }
    fn dispatch<'a>(
        &'a self,
        _method: &'a str,
        _params: serde_json::Value,
        _target: intent_core::ReverseTarget,
    ) -> intent_core::BoxFuture<
        'a,
        std::result::Result<serde_json::Value, intent_core::ReverseDispatchError>,
    > {
        Box::pin(async { Err(intent_core::ReverseDispatchError::NoClient) })
    }
}

async fn rehome_fixture(
    hosts: &[&str],
) -> (
    TempDb,
    Store,
    Services,
    std::sync::Arc<LiveSet>,
    WorkspaceId,
) {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store.insert_workspace(&workspace(&ws)).await.expect("ws");
    for id in hosts {
        store
            .upsert_client(
                &ClientId::from_string(*id),
                Some("Desktop"),
                Some(&json!({ "browserExec": true })),
                &ClientHostInfo::default(),
            )
            .await
            .expect("client");
    }
    let live = std::sync::Arc::new(LiveSet::default());
    let services = crate::test_runtime::with_runtime(Services::new(store.clone()))
        .with_reverse_dispatch(live.clone());
    (tmp, store, services, live, ws)
}

/// The liveness decision is made under the tab gate: an old host that binds
/// while a rehome waits on the gate keeps its tabs, and nothing is published.
#[tokio::test]
async fn hello_rehome_rechecks_liveness_after_waiting_on_the_tab_gate() {
    use intent_core::WorkspaceApi;

    let (_tmp, store, services, live, ws) = rehome_fixture(&["dev-1", "x:dev-1"]).await;
    let bus = EventBus::new(store.clone());
    let services = services.with_event_bus(bus.clone());
    let mut sub = bus.subscribe(SubscriptionFilter {
        workspace_id: Some(ws.0.clone()),
        event_types: vec!["browser:*".to_string()],
        ..Default::default()
    });
    services
        .browser_tab_upsert(ClientId::from_string("dev-1"), input(&ws, "racy"))
        .await
        .expect("seed");
    let opened = recv_one(&mut sub).await;
    assert_eq!(opened[0].event_type, BROWSER_TAB_OPENED);

    let gate = services.feature_browser_tab_gate().lock().await;
    let rehome = {
        let services = services.clone();
        tokio::spawn(async move {
            services
                .rehome_superseded_browser_tabs(
                    ClientId::from_string("x:dev-1"),
                    vec![ClientId::from_string("dev-1")],
                )
                .await
        })
    };
    tokio::task::yield_now().await;
    live.0.lock().unwrap().push(ClientId::from_string("dev-1"));
    drop(gate);
    let moved = rehome.await.expect("join").expect("rehome");
    assert_eq!(moved, 0, "the reconnected old host keeps its tabs");
    assert_eq!(
        store
            .get_browser_tab("racy")
            .await
            .unwrap()
            .unwrap()
            .host_client_id
            .as_str(),
        "dev-1"
    );
    assert!(
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(300)),
            sub.recv()
        )
        .await
        .is_err(),
        "no rehome event"
    );
}

/// A collaborator moves a superseded host only when it may manage the browser
/// in every workspace that host has open tabs in: a host member manages every
/// workspace but Chief, so a host with a Chief tab stays put.
#[tokio::test]
async fn collaborator_rehome_skips_hosts_with_tabs_in_unmanaged_workspaces() {
    use intent_core::{Caller, Principal, PrincipalId, WorkspaceApi};

    let (_tmp, store, services, _live, ws) =
        rehome_fixture(&["p-mem:dev", "p-mem:x:p-mem:dev"]).await;
    let member = Principal {
        id: PrincipalId::from_string("p-mem"),
        identity: None,
        github_user_id: None,
        login: None,
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: intent_core::now_iso(),
        updated_at: intent_core::now_iso(),
    };
    store.upsert_principal(&member).await.expect("principal");
    sqlx::query("INSERT INTO host_member (principal_id, added_at) VALUES (?, ?)")
        .bind(&member.id.0)
        .bind(intent_core::now_iso())
        .execute(store.write_pool())
        .await
        .expect("host member");
    let chief = WorkspaceId::from(intent_core::CHIEF_WORKSPACE_ID);
    if store.get_workspace(&chief).await.is_err() {
        store
            .insert_workspace(&workspace(&chief))
            .await
            .expect("chief");
    }
    services
        .browser_tab_upsert(ClientId::from_string("p-mem:dev"), input(&ws, "managed"))
        .await
        .expect("seed managed");
    services
        .browser_tab_upsert(
            ClientId::from_string("p-mem:dev"),
            input(&chief, "chief-tab"),
        )
        .await
        .expect("seed chief");

    let moved = intent_core::with_caller(
        Caller::Wire {
            principal_id: member.id.clone(),
            host_role: intent_core::HostRole::Member,
        },
        services.rehome_superseded_browser_tabs(
            ClientId::from_string("p-mem:x:p-mem:dev"),
            vec![ClientId::from_string("p-mem:dev")],
        ),
    )
    .await
    .expect("rehome");
    assert_eq!(moved, 0, "a host member does not manage Chief");
    assert_eq!(
        store
            .get_browser_tab("managed")
            .await
            .unwrap()
            .unwrap()
            .host_client_id
            .as_str(),
        "p-mem:dev",
        "the whole host stays put, managed workspaces included"
    );
    assert_eq!(
        store
            .get_browser_tab("chief-tab")
            .await
            .unwrap()
            .unwrap()
            .host_client_id
            .as_str(),
        "p-mem:dev"
    );
}

/// An old host that binds after the rehome's first liveness snapshot is
/// rejected by the final in-transaction check: its row is never written
/// (host, `displayed` and `updatedAt` unchanged) and no event goes out.
#[tokio::test]
async fn hello_rehome_never_writes_rows_of_an_old_host_that_binds_mid_rehome() {
    use intent_core::WorkspaceApi;

    let (_tmp, store, services, live, ws) = rehome_fixture(&["dev-1", "x:dev-1"]).await;
    let bus = EventBus::new(store.clone());
    let services = services.with_event_bus(bus.clone());
    let mut sub = bus.subscribe(SubscriptionFilter {
        workspace_id: Some(ws.0.clone()),
        event_types: vec!["browser:*".to_string()],
        ..Default::default()
    });
    let mut seeded = input(&ws, "bound-late");
    seeded.displayed = Some(true);
    services
        .browser_tab_upsert(ClientId::from_string("dev-1"), seeded)
        .await
        .expect("seed");
    let opened = recv_one(&mut sub).await;
    assert_eq!(opened[0].event_type, BROWSER_TAB_OPENED);
    let before = store.get_browser_tab("bound-late").await.unwrap().unwrap();
    assert_eq!(before.displayed, Some(true));

    *live.1.lock().unwrap() = Some(ClientId::from_string("dev-1"));
    let moved = services
        .rehome_superseded_browser_tabs(
            ClientId::from_string("x:dev-1"),
            vec![ClientId::from_string("dev-1")],
        )
        .await
        .expect("rehome");
    assert_eq!(moved, 0, "the late-bound old host keeps its tabs");
    let after = store.get_browser_tab("bound-late").await.unwrap().unwrap();
    assert_eq!(
        after, before,
        "the row is never written: host, displayed, updatedAt kept"
    );
    assert!(
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(300)),
            sub.recv()
        )
        .await
        .is_err(),
        "no rehome event"
    );
}

async fn add_host_member(store: &Store, id: &str) -> intent_core::PrincipalId {
    let member = intent_core::Principal {
        id: intent_core::PrincipalId::from_string(id),
        identity: None,
        github_user_id: None,
        login: None,
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: intent_core::now_iso(),
        updated_at: intent_core::now_iso(),
    };
    store.upsert_principal(&member).await.expect("principal");
    sqlx::query("INSERT INTO host_member (principal_id, added_at) VALUES (?, ?)")
        .bind(&member.id.0)
        .bind(intent_core::now_iso())
        .execute(store.write_pool())
        .await
        .expect("host member");
    member.id
}

async fn ensure_chief(store: &Store) -> WorkspaceId {
    let chief = WorkspaceId::from(intent_core::CHIEF_WORKSPACE_ID);
    if store.get_workspace(&chief).await.is_err() {
        store
            .insert_workspace(&workspace(&chief))
            .await
            .expect("chief");
    }
    chief
}

/// `browser.listTabs { hosted: true }`: every open row of the host across
/// workspaces, oldest first; other hosts' rows and closed rows are absent.
#[tokio::test]
async fn hosted_list_returns_the_hosts_open_rows_across_workspaces() {
    use intent_core::WorkspaceApi;

    let (_tmp, store, services, _live, ws) = rehome_fixture(&["dev-1", "dev-2"]).await;
    let ws2 = WorkspaceId::new();
    store.insert_workspace(&workspace(&ws2)).await.expect("ws2");
    let dev1 = ClientId::from_string("dev-1");
    let dev2 = ClientId::from_string("dev-2");
    for (host, ws, tab) in [
        (&dev1, &ws, "first"),
        (&dev2, &ws, "foreign"),
        (&dev1, &ws2, "second"),
        (&dev1, &ws2, "closed"),
    ] {
        services
            .browser_tab_upsert(host.clone(), input(ws, tab))
            .await
            .expect("seed");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    services
        .browser_tab_remove(dev1.clone(), "closed".to_string())
        .await
        .expect("close");

    let tabs = intent_core::with_caller(
        intent_core::Caller::Daemon,
        services.browser_list_hosted_tabs(dev1.clone()),
    )
    .await
    .expect("hosted list");
    let rows: Vec<(&str, &WorkspaceId)> = tabs
        .iter()
        .map(|t| (t.tab_id.as_str(), &t.workspace_id))
        .collect();
    assert_eq!(rows, [("first", &ws), ("second", &ws2)]);
    assert!(tabs.iter().all(|t| t.host_client_id == dev1));

    let none = intent_core::with_caller(
        intent_core::Caller::Daemon,
        services.browser_list_hosted_tabs(ClientId::from_string("nobody")),
    )
    .await
    .expect("empty host");
    assert!(none.is_empty());
}

/// Rows in a workspace the caller may not read are omitted from the hosted
/// list (the per-workspace form's `require_member` gate), not an error: a
/// host member never sees the host's Chief tab, while the per-workspace form
/// still refuses Chief outright.
#[tokio::test]
async fn hosted_list_omits_rows_in_workspaces_the_caller_cannot_read() {
    use intent_core::{Caller, HostRole, WorkspaceApi};

    let (_tmp, store, services, _live, ws) = rehome_fixture(&["p-mem:dev"]).await;
    let member = add_host_member(&store, "p-mem").await;
    let chief = ensure_chief(&store).await;
    let host = ClientId::from_string("p-mem:dev");
    services
        .browser_tab_upsert(host.clone(), input(&ws, "managed"))
        .await
        .expect("seed managed");
    services
        .browser_tab_upsert(host.clone(), input(&chief, "chief-tab"))
        .await
        .expect("seed chief");

    let as_member = || Caller::Wire {
        principal_id: member.clone(),
        host_role: HostRole::Member,
    };
    let tabs =
        intent_core::with_caller(as_member(), services.browser_list_hosted_tabs(host.clone()))
            .await
            .expect("hosted list");
    let ids: Vec<&str> = tabs.iter().map(|t| t.tab_id.as_str()).collect();
    assert_eq!(ids, ["managed"], "the Chief row is omitted");

    let err = intent_core::with_caller(as_member(), services.browser_list_tabs(chief.clone()))
        .await
        .expect_err("per-workspace Chief read is refused");
    assert!(matches!(err, intent_core::Error::NotFound(_)), "{err:?}");

    let all = intent_core::with_caller(
        Caller::Daemon,
        services.browser_list_hosted_tabs(host.clone()),
    )
    .await
    .expect("unconstrained hosted list");
    assert_eq!(all.len(), 2, "an unconstrained caller sees every row");
}
