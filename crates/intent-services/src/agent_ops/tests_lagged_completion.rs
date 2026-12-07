//! Regression: a lagged event bus must not drop a child-completion wake.
//!
//! The completion delivery loop reads the in-process broadcast ring. When the
//! loop falls behind and the ring overflows, the dropped `agent:idle` /
//! `agent:failed` / `agent:deleted` / `agent:retired` events used to be
//! skipped with no recovery, so a watching parent was not woken until the
//! next restart's reconcile.

use std::sync::Arc;
use std::time::Duration;

use intent_core::events::{AGENT_FAILED, AGENT_IDLE};
use intent_core::{now_iso, ActorType, AgentDelegateInput, AgentId, EventActor, WorkspaceId};
use intent_store::{NewEvent, Store};
use serde_json::json;
use tokio::time::timeout;

use super::tests::{create_agent, test_registry_with_default_provider, workspace, TempDb};
use crate::{CompletionClassifyPark, EventBus, Services};

/// Matching events published while the loop is parked, BEFORE the target
/// completion. More than the subscriber queue (256) plus the one event the
/// forwarder holds while blocked on the full queue, so the forwarder cannot
/// reach the target while the loop stays parked.
const FILL_BEFORE: usize = 300;
/// Raw ring size for the test bus. Larger than everything published before
/// the target, so the ring never laps during the first fill: no filler is
/// dropped, and the subscriber queue is certainly full when the target lands.
const RING: usize = 512;
/// Matching events published after the target completion: enough that the
/// parked forwarder falls more than a ring behind, so the ring overwrites the
/// target before the forwarder reaches it.
const FILL_AFTER: usize = RING * 2;

fn completion(
    ws: &WorkspaceId,
    event_type: &str,
    agent: &str,
    data: serde_json::Value,
) -> NewEvent {
    NewEvent {
        workspace_id: ws.clone(),
        timestamp: now_iso(),
        event_type: event_type.to_string(),
        actor: EventActor {
            actor_type: ActorType::Agent,
            id: Some(agent.to_string()),
            ..Default::default()
        },
        session_id: Some(agent.to_string()),
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data,
    }
}

/// Transient matching filler: fills the subscriber queue and the ring without
/// a log row, for an agent nobody watches.
fn fill(bus: &EventBus, ws: &WorkspaceId, n: usize) {
    for _ in 0..n {
        let _ = bus.publish_transient(&completion(
            ws,
            AGENT_FAILED,
            "agent-filler",
            json!({ "agentId": "agent-filler", "error": "filler" }),
        ));
    }
}

async fn parent_text(svc: &Services, parent: &AgentId) -> String {
    let session = svc
        .store()
        .get_agent_session_with_transcript(parent)
        .await
        .expect("parent session");
    let blocks: Vec<_> = session.messages.iter().map(|m| &m.content).collect();
    serde_json::to_string(&blocks).expect("serialize content blocks")
}

async fn delegate(svc: &Services, ws: &WorkspaceId, parent: &AgentId) -> AgentId {
    let resp = svc
        .agent_delegate_op(
            ws.clone(),
            AgentDelegateInput::default(),
            Some(parent.clone()),
        )
        .await
        .expect("delegate");
    AgentId::from(resp["agentId"].as_str().expect("agentId"))
}

#[intent_test_macros::daemon_test]
async fn a_lagged_bus_does_not_drop_a_completion() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store.insert_workspace(&workspace(&ws)).await.expect("ws");
    let registry = test_registry_with_default_provider(&tmp);
    let park: Arc<CompletionClassifyPark> = CompletionClassifyPark::new("completion classify");
    let svc = Services::new_isolated(store)
        .with_settings_registry(registry)
        .with_completion_classify_park(park.clone());
    let bus = EventBus::with_broadcast_capacity(svc.store().clone(), RING);
    let svc = svc.with_event_bus(bus.clone());

    let parent = create_agent(&svc, &ws, "Parent").await;
    let blocker = delegate(&svc, &ws, &parent).await;
    let target = delegate(&svc, &ws, &parent).await;
    assert_eq!(svc.find_watches_for_child(&target).len(), 1);

    let _worker = svc.spawn_completion_delivery_loop();
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        async {
            while bus.subscriber_count() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        },
    )
    .await
    .expect("delivery loop subscribed");

    // Park the loop inside the blocker's delivery.
    bus.publish(&completion(
        &ws,
        AGENT_IDLE,
        &blocker.0,
        json!({ "agentId": blocker.0, "completionReport": "blocker report" }),
    ))
    .await
    .expect("publish blocker idle");
    park.wait_reached().await;

    // While parked: fill the subscriber queue, publish the target's real
    // (logged) completion, then overflow the ring so it is dropped.
    fill(&bus, &ws, FILL_BEFORE);
    bus.publish(&completion(
        &ws,
        AGENT_IDLE,
        &target.0,
        json!({ "agentId": target.0, "completionReport": "target report" }),
    ))
    .await
    .expect("publish target idle");
    fill(&bus, &ws, FILL_AFTER);
    park.open();

    // The parent is still woken for the target, exactly once.
    let woken = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                if parent_text(&svc, &parent).await.contains("target report")
                    && svc.find_watches_for_child(&target).is_empty()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await;
    let text = parent_text(&svc, &parent).await;
    assert!(
        woken.is_ok(),
        "a lagged ring dropped the target's completion wake; parent transcript:\n{text}"
    );
    // Let any duplicate delivery land before counting.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let text = parent_text(&svc, &parent).await;
    assert_eq!(
        text.matches("target report").count(),
        1,
        "the target's wake must be delivered exactly once:\n{text}"
    );
    assert_eq!(
        text.matches("blocker report").count(),
        1,
        "the blocker's wake must not be replayed:\n{text}"
    );
}
