//! Regression: a lagged event bus must not drop an `agent:idle` PR refresh.
//! The idle loop's nudge makes the workspace's `pr.refresh` job row due (the
//! job runner refreshes it), so the replayed idle must pull that row due.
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

    // A run finished ten minutes ago (past the idle gate) and set the next
    // one an hour out, so only the idle nudge makes the row due now.
    let hour = std::time::Duration::from_secs(3600);
    let lease = svc
        .store()
        .acquire_job_lease(
            crate::pr_refresh_job::PR_REFRESH_JOB,
            ws_id.as_str(),
            hour,
            u32::MAX,
        )
        .await
        .unwrap()
        .expect("the job lease is free");
    svc.store()
        .start_job(&lease, hour)
        .await
        .unwrap()
        .expect("start");
    svc.store()
        .finish_job(&lease, intent_store::JobResult::Done { next: Some(hour) })
        .await
        .unwrap();
    svc.store().release_lease(lease).await.unwrap();
    svc.store()
        .age_job(
            crate::pr_refresh_job::PR_REFRESH_JOB,
            ws_id.as_str(),
            std::time::Duration::from_secs(600),
        )
        .await
        .unwrap();
    let due_in = || async {
        svc.store()
            .job_status(crate::pr_refresh_job::PR_REFRESH_JOB, ws_id.as_str())
            .await
            .unwrap()
            .expect("the workspace's pr.refresh row")
            .due_in
    };
    assert!(!due_in().await.is_zero(), "not due before the idle");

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
    // does before broadcast), then overflow the ring with unrelated filler
    // events so `Delivery::Lagged` replay is the only way the loop can observe
    // `ws_id`.
    let target = idle_new_event(&ws_id, "agent-target");
    svc.store()
        .insert_event(&target)
        .await
        .expect("persist target idle");
    let filler_ws = WorkspaceId::new();
    let filler = idle_new_event(&filler_ws, "agent-filler");
    for _ in 0..OVERFLOW {
        let _ = bus.publish_transient(&filler);
    }

    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        async {
            while !due_in().await.is_zero() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("the lagged idle must still pull the pr.refresh row due");
    assert!(
        forge.seen_pr_queries.lock().unwrap().is_empty(),
        "the nudge itself makes no forge call; the job run does"
    );
    task.abort();
    svc.shutdown_store_writers().await;
}
