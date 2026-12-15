//! Write-then-publish gates on a Postgres tenant shared by two processes
//! (docs/ARCHITECTURE.md, "Owner work vs request writes", gate table family
//! "Write, then publish in order"): each `Services` runs on its own store of
//! the tenant, with its own event bus, as two daemons would. The in-process
//! gates order a write and its event only inside one process. A test seam
//! (`Services::park_write_step`) holds process A between its write and its
//! event; process B writes the same entity in that window. The event log's
//! seq order must still end on the state the row holds.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(feature = "postgres")]

use std::sync::Arc;

use intent_core::events::{AGENT_QUEUE_UPDATED, AGENT_UPDATED, BROWSER_TAB_UPDATED};
use intent_core::{
    with_caller, AgentId, AgentSession, AgentStatus, BrowserTabInput, Caller, ClientHostInfo,
    ClientId, MessageOrigin, Workspace, WorkspaceApi, WorkspaceId,
};
use intent_services::feature_api::EventBus;
use intent_services::Services;
use intent_store::postgres::{self, PgPool, PostgresOptions, TenantId};
use intent_store::{OrchestratorOnly, Store};
use intentd_test_support::PausePoint;
use serde_json::{json, Value};

async fn pool() -> Option<PgPool> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    let pool = postgres::connect(&url, 8).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    Some(pool)
}

/// An unclaimed store of `tenant` with its own process-local state, as if
/// opened by the daemon `process`.
async fn open(pool: &PgPool, tenant: &str, process: &str) -> Store {
    Store::open_postgres_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        process,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant store")
}

fn tenant(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    )
}

/// Two stores of one fresh tenant, as processes A and B.
async fn two_processes(pool: &PgPool, prefix: &str) -> (Store, Store) {
    let tenant = tenant(prefix);
    (
        open(pool, &tenant, "process-a").await,
        open(pool, &tenant, "process-b").await,
    )
}

/// A process's `Services` over `store`, with its own bus and the feature
/// ports a daemon registers (browser tabs live in the runtime feature).
fn process(store: Store) -> Services {
    intent_app::compose(Services::new_isolated(store.clone()).with_event_bus(EventBus::new(store)))
}

const WS: &str = "ws-gates";

async fn seed_workspace(store: &Store) -> WorkspaceId {
    let ws = WorkspaceId(WS.into());
    let now = intent_core::now_iso();
    store
        .insert_workspace(&Workspace {
            id: ws.clone(),
            title: "gates".into(),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now,
            ..Workspace::default()
        })
        .await
        .expect("seed the workspace");
    ws
}

async fn seed_agent(store: &Store, ws: &WorkspaceId, agent: &str) -> AgentId {
    let agent = AgentId(agent.into());
    let now = intent_core::now_iso();
    store
        .insert_agent_session(&AgentSession {
            id: agent.clone(),
            workspace_id: ws.clone(),
            name: agent.0.clone(),
            status: AgentStatus::Idle,
            created_at: now.clone(),
            updated_at: now,
            ..AgentSession::default()
        })
        .await
        .expect("seed the agent");
    agent
}

async fn seed_client(store: &Store, id: &str) -> ClientId {
    let client = ClientId::from_string(id);
    store
        .upsert_client(&client, Some(id), None, &ClientHostInfo::default())
        .await
        .expect("seed a hello'd client");
    client
}

/// The durable events of `event_type`, in seq order, as wire JSON.
async fn events_of(store: &Store, event_type: &str) -> Vec<Value> {
    store
        .events_after(0, -1)
        .await
        .expect("read the event log")
        .into_iter()
        .map(|(event, _)| serde_json::to_value(event).unwrap())
        .filter(|event| event["type"] == event_type)
        .collect()
}

fn tab_input(tab_id: &str, url: &str, owner: Option<&AgentId>) -> BrowserTabInput {
    serde_json::from_value(json!({
        "tabId": tab_id,
        "workspaceId": WS,
        "url": url,
        "ownerAgentId": owner.map(|a| a.0.clone()),
        "visibility": "visible",
    }))
    .expect("a tab report")
}

/// Run `op` on a task, wait until it is held at `park`, run `other`, then
/// release `op` and return both results.
async fn interleave<A, B>(
    park: &Arc<PausePoint>,
    op: impl std::future::Future<Output = A> + Send + 'static,
    other: impl std::future::Future<Output = B>,
) -> (A, B)
where
    A: Send + std::fmt::Debug + 'static,
{
    let mut op = tokio::spawn(with_caller(Caller::Daemon, op));
    assert!(
        park.reached(&mut op).await.is_none(),
        "A must still be held at {}",
        park.name()
    );
    let other = with_caller(Caller::Daemon, other).await;
    park.release();
    (op.await.expect("A's task"), other)
}

/// T1: A opens tab t at `u1` and is held after its row write; B reports t
/// at `u2`. The row ends on `u2`, so the last `browser:tab-*` event for t
/// in seq order must carry `u2`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_tab_event_in_seq_order_is_the_committed_tab() {
    let Some(pool) = pool().await else { return };
    let (store_a, store_b) = two_processes(&pool, "tab-events").await;
    let ws = seed_workspace(&store_a).await;
    let host = seed_client(&store_a, "desktop-host").await;
    let park = PausePoint::new("browser_tab_upsert");
    let a =
        process(store_a.clone()).with_write_step_park_for_test("browser_tab_upsert", park.clone());
    let b = process(store_b.clone());

    let (opened, updated) = interleave(
        &park,
        {
            let host = host.clone();
            async move {
                a.browser_upsert_tab(host, tab_input("t1", "https://u1", None))
                    .await
            }
        },
        b.browser_upsert_tab(host.clone(), tab_input("t1", "https://u2", None)),
    )
    .await;
    opened.expect("A opens the tab");
    updated.expect("B updates the tab");

    let row = store_b
        .get_browser_tab("t1")
        .await
        .unwrap()
        .expect("the tab row");
    assert_eq!(row.url, "https://u2", "B's report committed last");
    let seqs: Vec<(u64, Value)> = store_b
        .events_after(0, -1)
        .await
        .unwrap()
        .into_iter()
        .map(|(event, seq)| (seq, serde_json::to_value(event).unwrap()))
        .filter(|(_, e)| {
            e["type"]
                .as_str()
                .is_some_and(|t| t.starts_with("browser:tab-"))
                && e["workspaceId"] == ws.as_str()
                && e["data"]["tab"]["tabId"] == "t1"
        })
        .collect();
    let last = seqs.last().expect("tab events");
    assert_eq!(
        last.1["data"]["tab"]["url"], "https://u2",
        "the last tab event in seq order carries the committed url: {seqs:#?}"
    );
}

/// P1: A pins X and is held after reading its pin back, before migrating
/// claimed tabs; B pins Y and migrates them to Y. The claimed tab must end
/// on the committed pin, and the last `browser:tab-updated` must name it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn claimed_tabs_follow_the_committed_pin_across_processes() {
    let Some(pool) = pool().await else { return };
    let (store_a, store_b) = two_processes(&pool, "pin-migrate").await;
    let ws = seed_workspace(&store_a).await;
    let agent = seed_agent(&store_a, &ws, "agent-browser").await;
    let first = seed_client(&store_a, "desktop-first").await;
    let x = seed_client(&store_a, "desktop-x").await;
    let y = seed_client(&store_a, "desktop-y").await;
    let park = PausePoint::new("browser_pin_migrate");
    let a =
        process(store_a.clone()).with_write_step_park_for_test("browser_pin_migrate", park.clone());
    let b = process(store_b.clone());
    with_caller(
        Caller::Daemon,
        b.browser_upsert_tab(
            first,
            tab_input("t-claimed", "https://claimed", Some(&agent)),
        ),
    )
    .await
    .expect("a claimed tab on the first host");

    let (pinned_a, pinned_b) = interleave(
        &park,
        {
            let ws = ws.clone();
            async move { a.set_workspace_browser_client(ws, Some(x)).await }
        },
        b.set_workspace_browser_client(ws.clone(), Some(y.clone())),
    )
    .await;
    pinned_b.expect("B's pin");
    pinned_a.expect("A's pin");

    let pin = store_b.workspace_browser_client(&ws).await.unwrap();
    assert_eq!(pin.as_ref(), Some(&y), "B's pin committed last");
    let tab = store_b.get_browser_tab("t-claimed").await.unwrap().unwrap();
    assert_eq!(tab.host_client_id, y, "the claimed tab follows the pin");
    let moves = events_of(&store_b, BROWSER_TAB_UPDATED).await;
    let last = moves.last().expect("tab moves");
    assert_eq!(
        last["data"]["tab"]["hostClientId"],
        y.as_str(),
        "the last move names the pin: {moves:#?}"
    );
}

/// The `agent:updated` events of `agent` that carry `key`, in seq order.
async fn agent_updates(store: &Store, agent: &AgentId, key: &str) -> Vec<Value> {
    events_of(store, AGENT_UPDATED)
        .await
        .into_iter()
        .filter(|e| e["data"]["agentId"] == agent.as_str() && e["data"].get(key).is_some())
        .collect()
}

/// Q1: A records the pending-questions marker and is held before its
/// `agent:updated`; B clears the marker. The row ends cleared, so the last
/// marker event in seq order must be the clear.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_marker_event_in_seq_order_is_the_committed_marker() {
    let Some(pool) = pool().await else { return };
    let (store_a, store_b) = two_processes(&pool, "question-marker").await;
    let ws = seed_workspace(&store_a).await;
    let agent = seed_agent(&store_a, &ws, "agent-questions").await;
    let question = store_a
        .append_agent_message(
            &agent,
            "assistant",
            &json!([{ "type": "text", "text": "which one?" }]),
            &intent_core::now_iso(),
        )
        .await
        .expect("a question-bearing message");
    let park = PausePoint::new("pending_questions_marker");
    let a = process(store_a.clone())
        .with_write_step_park_for_test("pending_questions_marker", park.clone());
    let b = process(store_b.clone());

    let (recorded, cleared) = interleave(
        &park,
        {
            let (ws, agent, id) = (ws.clone(), agent.clone(), question.id.clone());
            async move {
                a.record_pending_questions_marker_for_test(&ws, &agent, &id)
                    .await
            }
        },
        b.clear_pending_questions_marker_for_test(&ws, &agent, None),
    )
    .await;
    assert!(recorded, "A recorded the marker");
    assert!(cleared, "B cleared it");

    let session = store_b.get_agent_session_summary(&agent).await.unwrap();
    assert_eq!(
        session.pending_questions_message_id(),
        None,
        "B's clear committed last"
    );
    let updates = agent_updates(&store_b, &agent, "pendingQuestionsMessageId").await;
    assert_eq!(
        updates
            .last()
            .map(|e| &e["data"]["pendingQuestionsMessageId"]),
        Some(&json!("")),
        "the last marker event is the clear: {updates:#?}"
    );
}

/// Q2: A and B each record a proposal of a different message; A is held
/// between its read of the list and its write. Both proposals must stay
/// pending, and the last list event must list both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn proposals_recorded_by_two_processes_are_both_kept() {
    let Some(pool) = pool().await else { return };
    let (store_a, store_b) = two_processes(&pool, "proposals").await;
    let ws = seed_workspace(&store_a).await;
    let agent = seed_agent(&store_a, &ws, "agent-proposals").await;
    let park = PausePoint::new("pending_proposals");
    let a =
        process(store_a.clone()).with_write_step_park_for_test("pending_proposals", park.clone());
    let b = process(store_b.clone());

    let (recorded_a, recorded_b) = interleave(
        &park,
        {
            let (ws, agent) = (ws.clone(), agent.clone());
            async move {
                a.record_pending_proposals_for_test(&ws, &agent, "msg-a", &["p-a".into()])
                    .await
            }
        },
        b.record_pending_proposals_for_test(&ws, &agent, "msg-b", &["p-b".into()]),
    )
    .await;
    assert!(recorded_a && recorded_b, "both recorded a proposal");

    let session = store_b.get_agent_session_summary(&agent).await.unwrap();
    let mut pending: Vec<String> = session
        .pending_proposals_raw()
        .into_iter()
        .map(|p| p.proposal_id)
        .collect();
    pending.sort();
    assert_eq!(pending, ["p-a", "p-b"], "no proposal was lost");
    let updates = agent_updates(&store_b, &agent, "pendingProposals").await;
    let last = updates.last().expect("proposal events");
    let mut listed: Vec<&str> = last["data"]["pendingProposals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["proposalId"].as_str().unwrap())
        .collect();
    listed.sort_unstable();
    assert_eq!(
        listed,
        ["p-a", "p-b"],
        "the last list event lists both: {updates:#?}"
    );
}

/// A1: A raises a blocker and is held after its write, before surfacing it;
/// B resolves the blocker. The request ends cleared, so the last attention
/// `agent:updated` in seq order must be the clear.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_attention_event_in_seq_order_is_the_committed_request() {
    let Some(pool) = pool().await else { return };
    let (store_a, store_b) = two_processes(&pool, "attention").await;
    let ws = seed_workspace(&store_a).await;
    let agent = seed_agent(&store_a, &ws, "agent-attention").await;
    let park = PausePoint::new("attention_raise");
    let a = process(store_a.clone()).with_write_step_park_for_test("attention_raise", park.clone());
    let b = process(store_b.clone());

    let (raised, resolved) = interleave(
        &park,
        {
            let (ws, agent) = (ws.clone(), agent.clone());
            async move {
                a.agent_request_attention_op_for_test(ws, "blocker", "stuck", agent)
                    .await
            }
        },
        b.agent_resolve_blocker_op_for_test(ws.clone(), "unstuck", agent.clone()),
    )
    .await;
    raised.expect("A raised the blocker");
    assert_eq!(
        resolved.expect("B resolved")["resolved"],
        true,
        "B cleared it"
    );

    let session = store_b.get_agent_session_summary(&agent).await.unwrap();
    assert_eq!(
        session.attention_request_kind, None,
        "B's clear committed last"
    );
    let updates: Vec<Value> = events_of(&store_b, AGENT_UPDATED)
        .await
        .into_iter()
        .filter(|e| {
            e["data"]["agentId"] == agent.as_str()
                && (e["data"].get("attentionRequestKind").is_some()
                    || e["data"].get("attentionRequestCleared").is_some())
        })
        .collect();
    assert_eq!(
        updates
            .last()
            .map(|e| &e["data"]["attentionRequestCleared"]),
        Some(&json!(true)),
        "the last attention event is the clear: {updates:#?}"
    );
}

/// U1: A persists its queue and is held before publishing it; B enqueues
/// and publishes. A's snapshot is older than B's but lands last, so each
/// `agent:queue:updated` must carry the queue version it shows, and the
/// highest version must show the stored queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_queue_snapshot_carries_its_queue_version() {
    let Some(pool) = pool().await else { return };
    let (store_a, store_b) = two_processes(&pool, "queue-version").await;
    let ws = seed_workspace(&store_a).await;
    let agent = seed_agent(&store_a, &ws, "agent-queue").await;
    let park = PausePoint::new("queue_publish");
    let a = process(store_a.clone()).with_write_step_park_for_test("queue_publish", park.clone());
    let b = process(store_b.clone());
    let _ = a.enqueue_message_for_test(
        &agent,
        "from-a".into(),
        None,
        None,
        None,
        false,
        MessageOrigin::User,
    );
    let _ = b.enqueue_message_for_test(
        &agent,
        "from-b".into(),
        None,
        None,
        None,
        false,
        MessageOrigin::User,
    );

    let ((), ()) = interleave(
        &park,
        {
            let agent = agent.clone();
            async move { a.publish_queue_updated_for_test(&agent).await }
        },
        b.publish_queue_updated_for_test(&agent),
    )
    .await;

    let snapshots = events_of(&store_b, AGENT_QUEUE_UPDATED).await;
    assert_eq!(
        snapshots.len(),
        2,
        "one snapshot per publish: {snapshots:#?}"
    );
    let versions: Vec<Option<u64>> = snapshots
        .iter()
        .map(|e| e["data"]["queueVersion"].as_u64())
        .collect();
    assert!(
        versions.iter().all(Option::is_some),
        "every snapshot carries its queue version: {snapshots:#?}"
    );
    let newest = snapshots
        .iter()
        .max_by_key(|e| e["data"]["queueVersion"].as_u64())
        .unwrap();
    let mut shown: Vec<&str> = newest["data"]["queue"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["content"].as_str().unwrap())
        .collect();
    shown.sort_unstable();
    assert_eq!(
        shown,
        ["from-a", "from-b"],
        "the newest version shows the stored queue"
    );
}

/// U1, refresh window: A's queue refresh has recorded the stored version B
/// wrote and is held before adopting B's rows; A publishes its snapshot in
/// that window. The snapshot must not carry the new version with the old
/// rows: a client keeping the highest version would keep the stale queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_snapshot_never_labels_old_rows_with_a_newer_version() {
    let Some(pool) = pool().await else { return };
    let (store_a, store_b) = two_processes(&pool, "queue-adopt").await;
    let ws = seed_workspace(&store_a).await;
    let agent = seed_agent(&store_a, &ws, "agent-queue-adopt").await;
    let park = PausePoint::new("queue_adopt");
    let a = process(store_a.clone()).with_write_step_park_for_test("queue_adopt", park.clone());
    let b = process(store_b.clone());
    let _ = a.enqueue_message_for_test(
        &agent,
        "from-a".into(),
        None,
        None,
        None,
        false,
        MessageOrigin::User,
    );
    a.persist_queue_snapshot_for_test(&agent).await;
    let _ = b.enqueue_message_for_test(
        &agent,
        "from-b".into(),
        None,
        None,
        None,
        false,
        MessageOrigin::User,
    );
    b.persist_queue_snapshot_for_test(&agent).await;

    let mut refresh = tokio::spawn({
        let (a, agent) = (a.clone(), agent.clone());
        async move { a.refresh_queue_from_store_for_test(&agent).await }
    });
    assert!(
        park.reached(&mut refresh).await.is_none(),
        "A's refresh is held before adopting"
    );
    // A publishes inside the window: its memory still holds only its own row.
    with_caller(
        Caller::Daemon,
        a.publish_queue_snapshot_for_test(&agent, &ws),
    )
    .await;
    park.release();
    refresh.await.unwrap();
    with_caller(
        Caller::Daemon,
        a.publish_queue_snapshot_for_test(&agent, &ws),
    )
    .await;

    // Each snapshot shows at least the rows of the version it names: the
    // versions A and B wrote are 1 (A's row) and 2 (both rows).
    let snapshots = events_of(&store_a, AGENT_QUEUE_UPDATED).await;
    let published: Vec<(u64, Vec<String>)> = snapshots
        .iter()
        .filter_map(|e| {
            let version = e["data"]["queueVersion"].as_u64()?;
            let mut shown: Vec<String> = e["data"]["queue"]
                .as_array()?
                .iter()
                .filter_map(|entry| entry["content"].as_str().map(str::to_owned))
                .collect();
            shown.sort();
            Some((version, shown))
        })
        .collect();
    let (stale, adopted) = (
        &published[published.len() - 2],
        &published[published.len() - 1],
    );
    assert_eq!(
        stale.1,
        ["from-a"],
        "the window's snapshot holds A's row only: {published:?}"
    );
    assert!(
        stale.0 < adopted.0,
        "the window's snapshot names an older version than the adopted one: {published:?}"
    );
    assert_eq!(adopted.1, ["from-a", "from-b"], "{published:?}");
}
