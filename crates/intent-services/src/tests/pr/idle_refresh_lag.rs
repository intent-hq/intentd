//! Regression: a lagged event bus must not drop an `agent:idle` PR refresh.
use super::*;

fn idle_new_event(ws: &WorkspaceId, agent: &str) -> intent_store::NewEvent {
    intent_store::NewEvent {
        workspace_id: ws.clone(),
        timestamp: now_iso(),
        event_type: intent_core::events::AGENT_IDLE.to_string(),
        actor: intent_core::EventActor {
            actor_type: intent_core::ActorType::System,
            id: Some("test".into()),
            name: None,
            email: None,
            model: None,
            metadata: None,
        },
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: json!({ "agentId": agent, "finishReason": "end_turn" }),
    }
}

#[tokio::test]
async fn a_lagged_bus_does_not_drop_an_idle_pr_refresh() {
    const RING: usize = 64;
    const OVERFLOW: usize = RING * 2;

    let forge = Arc::new(StubForge {
        discover: true,
        ..Default::default()
    });
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    let mut ws = workspace(&ws_id);
    ws.branch = "feature".to_string();
    ws.repository_owner = Some("o".into());
    ws.repository_name = Some("r".into());
    ws.updated_at = now_iso();
    store.insert_workspace(&ws).await.expect("ws");

    let bus = crate::EventBus::with_broadcast_capacity(store.clone(), RING);
    let svc = Services::new_isolated(store)
        .with_event_bus(bus.clone())
        .with_source_control(forge.clone());

    let task = svc.spawn_idle_pr_refresh_loop();
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
        async {
            while bus.subscriber_count() == 0 {
                tokio::task::yield_now().await;
            }
        },
    )
    .await
    .expect("idle PR refresh loop subscribed");

    // Persist the target `agent:idle` in the event log (as `EventBus::publish`
    // does before broadcast), then broadcast it and immediately overflow the
    // ring in one non-yielding loop so the forwarder task cannot drain before
    // the ring overwrites the target event.
    let target = idle_new_event(&ws_id, "agent-target");
    svc.store()
        .insert_event(&target)
        .await
        .expect("persist target idle");
    let filler_ws = WorkspaceId::new();
    let filler = idle_new_event(&filler_ws, "agent-filler");
    let _ = bus.publish_transient(&target);
    for _ in 0..OVERFLOW {
        let _ = bus.publish_transient(&filler);
    }

    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        async {
            while svc
                .store()
                .get_workspace(&ws_id)
                .await
                .unwrap()
                .pr_number
                .is_none()
            {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("lagged idle PR refresh must still link the PR");

    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(
        forge.seen_pr_queries.lock().unwrap().len(),
        1,
        "one discovery for the recovered idle"
    );
    assert_eq!(
        svc.store()
            .events_by_type(&ws_id, "pr:linked", 10)
            .await
            .unwrap()
            .len(),
        1
    );
    task.abort();
}
