//! `agent:idle` PR nudge: the idle worker makes the workspace's
//! `pr.refresh` job due unless it was checked within the shared gate, so it
//! never adds forge calls inside the gate, during a rate-limit pause, or for
//! a burst. The forge calls happen in the job run (`run_due_pr_refresh_jobs`
//! stands in for the runner's pass).
use super::*;

async fn age(svc: &Services, ws: &WorkspaceId, secs: u64) {
    svc.age_pr_refresh_job(ws, secs).await;
}

/// The idle nudge, then one runner pass over the due `pr.refresh` rows.
async fn idle(svc: &Services, ws: &WorkspaceId) {
    svc.refresh_prs_on_agent_idle(ws).await;
    svc.run_due_pr_refresh_jobs().await;
}

fn get_pr_calls(forge: &StubForge) -> usize {
    forge.seen_get_pr.lock().unwrap().len()
}

async fn publish_idle(bus: &crate::EventBus, ws: &WorkspaceId, agent: &str) {
    bus.publish(&intent_store::NewEvent {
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
        data: serde_json::json!({ "agentId": agent, "finishReason": "end_turn" }),
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn idle_refresh_links_a_newly_opened_pr_when_the_last_attempt_is_stale() {
    let forge = Arc::new(StubForge {
        discover: true,
        ..Default::default()
    });
    let (_t, svc, ws) = refresh_setup_shared(forge.clone(), "feature", None).await;
    idle(&svc, &ws).await;
    assert_eq!(
        svc.store().get_workspace(&ws).await.unwrap().pr_number,
        Some(42)
    );
    let linked = svc
        .store()
        .events_by_type(&ws, "pr:linked", 10)
        .await
        .unwrap();
    assert_eq!(linked.len(), 1, "pr:linked without waiting for the sweep");
}

#[tokio::test]
async fn idle_refresh_inside_the_shared_gate_makes_no_forge_call() {
    let forge = Arc::new(StubForge::default());
    let (_t, svc, ws) = refresh_setup_shared(forge.clone(), "feature", Some(42)).await;
    let svc = svc.with_pr_monitor_poll_seconds(60);
    // The job (or any automatic command) just checked this workspace.
    assert_eq!(svc.run_due_pr_refresh_jobs().await, 1);
    assert_eq!(get_pr_calls(&forge), 1);
    idle(&svc, &ws).await;
    assert_eq!(get_pr_calls(&forge), 1, "fresh: no forge call");
    age(&svc, &ws, 59).await;
    idle(&svc, &ws).await;
    assert_eq!(get_pr_calls(&forge), 1, "59 s old: still fresh");
    age(&svc, &ws, 1).await;
    idle(&svc, &ws).await;
    assert_eq!(get_pr_calls(&forge), 2, "60 s old: one refresh");
    // The idle run moved the row's due time too.
    assert_eq!(svc.run_due_pr_refresh_jobs().await, 0);
    assert_eq!(get_pr_calls(&forge), 2);
}

#[tokio::test]
async fn idle_gate_uses_the_configured_active_interval_not_the_idle_tier() {
    let forge = Arc::new(StubForge::default());
    let (_t, svc, ws) = refresh_setup_shared(forge.clone(), "feature", Some(42)).await;
    // A day-old content clock would put the sweep on its 900 s tier; the
    // idle gate stays at max(60 s, active interval).
    sqlx::query("UPDATE workspace SET created_at = ?, last_content_activity = ? WHERE id = ?")
        .bind("2020-01-01T00:00:00Z")
        .bind("2020-01-01T00:00:00Z")
        .bind(&ws.0)
        .execute(svc.store().write_pool())
        .await
        .unwrap();
    let svc = svc.with_pr_monitor_poll_seconds(120);
    idle(&svc, &ws).await;
    assert_eq!(get_pr_calls(&forge), 1);
    age(&svc, &ws, 119).await;
    idle(&svc, &ws).await;
    assert_eq!(get_pr_calls(&forge), 1, "inside the 120 s active interval");
    age(&svc, &ws, 1).await;
    idle(&svc, &ws).await;
    assert_eq!(get_pr_calls(&forge), 2, "not held to the 900 s idle tier");
}

/// A nudge during the pause makes no forge call: the run defers, at most an
/// interval, so once the pause is over the next nudge past the gate
/// refreshes.
#[tokio::test]
async fn idle_refresh_makes_no_forge_call_during_a_rate_limit_pause() {
    let forge = Arc::new(StubForge::default());
    let (_t, svc, ws) = refresh_setup_shared(forge.clone(), "feature", Some(42)).await;
    let svc = svc.with_pr_monitor_poll_seconds(60);
    svc.pause_forge_budget_for(std::time::Duration::from_secs(3600), false)
        .await;
    idle(&svc, &ws).await;
    assert_eq!(get_pr_calls(&forge), 0);
    let deferred = svc
        .store()
        .job_status(crate::pr_refresh_job::PR_REFRESH_JOB, ws.as_str())
        .await
        .unwrap()
        .unwrap();
    assert!(
        deferred.due_in <= std::time::Duration::from_secs(66),
        "deferred at most an interval (plus spread), not the hour: {:?}",
        deferred.due_in
    );
    svc.expire_forge_pause().await;
    age(&svc, &ws, 60).await;
    idle(&svc, &ws).await;
    assert_eq!(get_pr_calls(&forge), 1);
}

#[tokio::test]
async fn idle_refresh_bursts_are_coalesced() {
    let park = Arc::new(GetPrPark::default());
    let forge = Arc::new(StubForge {
        get_pr_park: Some(park.clone()),
        ..Default::default()
    });
    let (_t, svc, ws) = refresh_setup_shared(forge.clone(), "feature", Some(42)).await;
    let first = {
        let svc = svc.clone();
        let ws = ws.clone();
        tokio::spawn(async move { idle(&svc, &ws).await })
    };
    park.pause.wait_reached().await;
    // Several agents in the workspace finish while the refresh is running.
    for _ in 0..4 {
        idle(&svc, &ws).await;
    }
    park.pause.release();
    first.await.unwrap();
    for _ in 0..4 {
        idle(&svc, &ws).await;
    }
    assert_eq!(get_pr_calls(&forge), 1);
    svc.shutdown_store_writers().await;
}

#[tokio::test]
async fn idle_loop_refreshes_once_for_a_burst_of_idle_events() {
    let forge = Arc::new(StubForge {
        discover: true,
        ..Default::default()
    });
    let (_t, svc, ws) = refresh_setup_shared(forge.clone(), "feature", None).await;
    // The row was checked recently (due in an hour), so only the nudge makes
    // the runner refresh it now.
    let job = crate::pr_refresh_job::PR_REFRESH_JOB;
    svc.store()
        .delete_keyed_job(job, ws.as_str())
        .await
        .unwrap();
    svc.store()
        .ensure_keyed_job(
            job,
            ws.as_str(),
            std::time::Duration::from_secs(3600),
            Some(intent_store::PR_REFRESH_JOB_PERIOD),
            None,
        )
        .await
        .unwrap();
    let runner = svc
        .spawn_job_runner(
            vec![Arc::new(crate::pr_refresh_job::PrRefreshJob)],
            crate::jobs::JobLimits {
                poll_min: std::time::Duration::from_millis(10),
                poll_max: std::time::Duration::from_millis(50),
                ..crate::jobs::JobLimits::default()
            },
        )
        .expect("an owner runs jobs");
    let bus = svc.event_bus.clone().expect("bus");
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
    .unwrap();
    for agent in ["agent-a", "agent-b", "agent-c"] {
        publish_idle(&bus, &ws, agent).await;
    }
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        async {
            while svc
                .store()
                .get_workspace(&ws)
                .await
                .unwrap()
                .pr_number
                .is_none()
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("idle refresh linked the PR");
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(
        forge.seen_pr_queries.lock().unwrap().len(),
        1,
        "one discovery for the whole burst"
    );
    assert_eq!(
        svc.store()
            .events_by_type(&ws, "pr:linked", 10)
            .await
            .unwrap()
            .len(),
        1
    );
    task.abort();
    runner.abort();
}

#[tokio::test]
async fn idle_refresh_covers_git_roots_with_the_same_gate() {
    let primary = SweepRepo::init("main", None);
    let sub = SweepRepo::init("feature", Some("https://github.com/o/r.git"));
    sweep_commit(&sub.dir);
    let (_db, svc, ws) = sweep_setup(&primary.dir).await;
    let mut root = sweep_root(&ws.id, &sub.dir, Some(("o", "r")));
    root.pr_number = Some(42);
    svc.store().upsert_workspace_git_root(&root).await.unwrap();
    let forge = Arc::new(StubForge {
        discover: true,
        ..Default::default()
    });
    let svc = svc
        .with_source_control(forge.clone())
        .with_pr_monitor_poll_seconds(60);
    idle(&svc, &ws.id).await;
    assert_eq!(get_pr_calls(&forge), 1, "the root's PR is refreshed");
    idle(&svc, &ws.id).await;
    assert_eq!(get_pr_calls(&forge), 1, "fresh root: no forge call");
    age(&svc, &ws.id, 60).await;
    idle(&svc, &ws.id).await;
    assert_eq!(get_pr_calls(&forge), 2, "stale root refreshed again");
    age(&svc, &ws.id, 60).await;
    svc.pause_forge_budget_for(std::time::Duration::from_secs(3600), false)
        .await;
    idle(&svc, &ws.id).await;
    assert_eq!(get_pr_calls(&forge), 2, "paused: no root forge call");
}

#[tokio::test]
async fn idle_refresh_skips_unconfigured_source_control_and_archived_workspaces() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    let mut ws = workspace(&ws_id);
    ws.branch = "feature".into();
    ws.repository_owner = Some("o".into());
    ws.repository_name = Some("r".into());
    store.insert_workspace(&ws).await.unwrap();
    let unconfigured = Services::new_isolated(store.clone());
    idle(&unconfigured, &ws_id).await;
    assert_eq!(
        unconfigured
            .store()
            .get_workspace(&ws_id)
            .await
            .unwrap()
            .pr_number,
        None
    );

    let forge = Arc::new(StubForge {
        discover: true,
        ..Default::default()
    });
    let svc = Services::new_isolated(store).with_source_control(forge.clone());
    sqlx::query("UPDATE workspace SET archived = 1 WHERE id = ?")
        .bind(&ws_id.0)
        .execute(svc.store().write_pool())
        .await
        .unwrap();
    assert!(svc.store().get_workspace(&ws_id).await.unwrap().archived);
    idle(&svc, &ws_id).await;
    idle(&svc, &WorkspaceId::new()).await;
    assert!(
        svc.store()
            .job_status(crate::pr_refresh_job::PR_REFRESH_JOB, ws_id.as_str())
            .await
            .unwrap()
            .is_none(),
        "archiving removed the row"
    );
    assert_eq!(get_pr_calls(&forge), 0);
    assert_eq!(forge.seen_pr_queries.lock().unwrap().len(), 0);
}

/// Shutdown drains an in-flight `pr.refreshAutomatic` run, including the
/// git-root tail that runs after the workspace refresh: the run is owned by
/// the store writers, not detached with its caller.
#[tokio::test]
async fn shutdown_drains_an_in_flight_automatic_refresh() {
    let primary = SweepRepo::init("main", None);
    let sub = SweepRepo::init("feature", Some("https://github.com/o/r.git"));
    sweep_commit(&sub.dir);
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    let mut ws = workspace(&ws_id);
    ws.worktree_path = Some(primary.dir.to_string_lossy().into_owned());
    ws.branch = "feature".into();
    ws.repository_owner = Some("o".into());
    ws.repository_name = Some("r".into());
    ws.pr_number = Some(42);
    ws.updated_at = now_iso();
    store.insert_workspace(&ws).await.unwrap();
    let mut root = sweep_root(&ws_id, &sub.dir, Some(("o", "r")));
    root.pr_number = Some(43);
    store.upsert_workspace_git_root(&root).await.unwrap();
    let park = Arc::new(GetPrPark::default());
    let forge = Arc::new(StubForge {
        get_pr_park: Some(park.clone()),
        ..Default::default()
    });
    let svc = Services::new_isolated(store).with_source_control(forge.clone());
    let caller = {
        let svc = svc.clone();
        let ws_id = ws_id.clone();
        tokio::spawn(async move { svc.refresh_workspace_pr_automatically(&ws_id).await })
    };
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        park.pause.wait_reached(),
    )
    .await
    .expect("the workspace refresh reached the forge");
    // The caller goes away; the run stays owned.
    caller.abort();
    let shutdown = {
        let svc = svc.clone();
        tokio::spawn(async move { svc.shutdown_store_writers().await })
    };
    assert!(
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_millis(200)),
            async {
                while !shutdown.is_finished() {
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .is_err(),
        "shutdown waits for the parked refresh"
    );
    park.pause.release();
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        shutdown,
    )
    .await
    .expect("shutdown finished")
    .unwrap();
    assert_eq!(
        *forge.seen_get_pr.lock().unwrap(),
        vec![42, 43],
        "the root tail ran before shutdown returned"
    );
}

async fn refresh_setup_shared(
    forge: Arc<StubForge>,
    branch: &str,
    pr_number: Option<u64>,
) -> (TempDb, Services, WorkspaceId) {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    let mut ws = workspace(&ws_id);
    ws.branch = branch.to_string();
    ws.repository_owner = Some("o".into());
    ws.repository_name = Some("r".into());
    ws.pr_number = pr_number;
    ws.updated_at = now_iso();
    store.insert_workspace(&ws).await.expect("ws");
    let bus = crate::EventBus::new(store.clone());
    let svc = Services::new_isolated(store)
        .with_event_bus(bus)
        .with_source_control(forge);
    (tmp, svc, ws_id)
}
