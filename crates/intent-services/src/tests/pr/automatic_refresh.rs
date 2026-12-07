use super::*;
use crate::pr_ops;

pub(super) async fn owner_caller(svc: &Services) -> intent_core::Caller {
    intent_core::Caller::Wire {
        principal_id: svc.store().get_primary_principal().await.unwrap().id,
        host_role: intent_core::HostRole::Owner,
    }
}

async fn setup(forge: Arc<StubForge>, idle_secs: i64) -> (TempDb, Services, WorkspaceId) {
    let (db, svc, id) = setup_with_shared(forge, true).await;
    let mut ws = svc.store().get_workspace(&id).await.unwrap();
    ws.branch = "feature".into();
    svc.store()
        .update_workspace_with_branch(&ws, Some("feature"))
        .await
        .unwrap();
    assert_eq!(
        svc.store().get_workspace(&id).await.unwrap().branch,
        "feature"
    );
    let clock = (time::OffsetDateTime::now_utc() - time::Duration::seconds(idle_secs))
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    sqlx::query("UPDATE workspace SET created_at = ?, last_content_activity = ? WHERE id = ?")
        .bind(&clock)
        .bind(&clock)
        .bind(&id.0)
        .execute(svc.store().write_pool())
        .await
        .unwrap();
    (db, svc.with_pr_monitor_poll_seconds(60), id)
}

#[tokio::test]
async fn automatic_commands_obey_all_tiers_and_keep_cached_linkage() {
    for (idle_secs, interval) in [(0, 60), (900, 120), (3600, 300), (21600, 600), (86400, 900)] {
        let forge = Arc::new(StubForge::default());
        let (_db, svc, ws) = setup(forge.clone(), idle_secs).await;
        let first = intent_core::with_caller(
            owner_caller(&svc).await,
            svc.pr_refresh_automatic(ws.clone()),
        )
        .await
        .unwrap();
        assert_eq!(first["prNumber"], 42);
        assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 1);
        for _ in 0..3 {
            let cached = intent_core::with_caller(
                owner_caller(&svc).await,
                svc.pr_refresh_automatic(ws.clone()),
            )
            .await
            .unwrap();
            assert_eq!(cached["outcome"], "skipped");
            assert_eq!(cached["pullRequests"], first["pullRequests"]);
            assert_eq!(cached["prNumber"], first["prNumber"]);
        }
        svc.age_automatic_pr_refresh(&ws, interval - 1);
        intent_core::with_caller(
            owner_caller(&svc).await,
            svc.pr_refresh_automatic(ws.clone()),
        )
        .await
        .unwrap();
        assert_eq!(
            forge.seen_get_pr.lock().unwrap().len(),
            1,
            "before {interval}s"
        );
        svc.age_automatic_pr_refresh(&ws, 1);
        intent_core::with_caller(owner_caller(&svc).await, svc.pr_refresh_automatic(ws))
            .await
            .unwrap();
        assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 2, "at {interval}s");
    }
}

#[tokio::test]
async fn automatic_failures_do_not_retry_early_but_manual_refresh_bypasses() {
    let forge = Arc::new(StubForge::with_get_pr_error(|| {
        ScError::Api("unavailable".into())
    }));
    let (_db, svc, ws) = setup(forge.clone(), 86400).await;
    assert!(intent_core::with_caller(
        owner_caller(&svc).await,
        svc.pr_refresh_automatic(ws.clone())
    )
    .await
    .is_err());
    let cached = intent_core::with_caller(
        owner_caller(&svc).await,
        svc.pr_refresh_automatic(ws.clone()),
    )
    .await
    .unwrap();
    assert_eq!(cached["outcome"], "skipped");
    assert_eq!(cached["prNumber"], 42);
    svc.refresh_all_workspace_prs().await;
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 1);
    assert!(
        intent_core::with_caller(owner_caller(&svc).await, svc.pr_refresh(ws.clone()))
            .await
            .is_err()
    );
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 2);
    svc.age_automatic_pr_refresh(&ws, 900);
    assert!(
        intent_core::with_caller(owner_caller(&svc).await, svc.pr_refresh_automatic(ws))
            .await
            .is_err()
    );
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn automatic_sweep_and_commands_share_admission_in_both_directions() {
    let forge = Arc::new(StubForge::default());
    let (_db, svc, ws) = setup(forge.clone(), 86400).await;
    intent_core::with_caller(
        owner_caller(&svc).await,
        svc.pr_refresh_automatic(ws.clone()),
    )
    .await
    .unwrap();
    svc.refresh_all_workspace_prs().await;
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 1);
    svc.age_automatic_pr_refresh(&ws, 900);
    svc.refresh_all_workspace_prs().await;
    intent_core::with_caller(owner_caller(&svc).await, svc.pr_refresh_automatic(ws))
        .await
        .unwrap();
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn automatic_activity_resumes_and_idle_workspaces_do_not_slow_active_ones() {
    let forge = Arc::new(StubForge::default());
    let (_db, svc, ws) = setup(forge.clone(), 86400).await;
    intent_core::with_caller(
        owner_caller(&svc).await,
        svc.pr_refresh_automatic(ws.clone()),
    )
    .await
    .unwrap();
    let id2 = WorkspaceId::new();
    let mut other = svc.store().get_workspace(&ws).await.unwrap();
    other.id = id2.clone();
    other.created_at = now_iso();
    other.last_content_activity = Some(now_iso());
    svc.store().insert_workspace(&other).await.unwrap();
    intent_core::with_caller(
        owner_caller(&svc).await,
        svc.pr_refresh_automatic(id2.clone()),
    )
    .await
    .unwrap();
    svc.age_automatic_pr_refresh(&id2, 60);
    intent_core::with_caller(owner_caller(&svc).await, svc.pr_refresh_automatic(id2))
        .await
        .unwrap();
    intent_core::with_caller(
        owner_caller(&svc).await,
        svc.pr_refresh_automatic(ws.clone()),
    )
    .await
    .unwrap();
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 3);
    svc.age_automatic_pr_refresh(&ws, 60);
    sqlx::query("UPDATE workspace SET last_content_activity = ? WHERE id = ?")
        .bind(now_iso())
        .bind(&ws.0)
        .execute(svc.store().write_pool())
        .await
        .unwrap();
    intent_core::with_caller(owner_caller(&svc).await, svc.pr_refresh_automatic(ws))
        .await
        .unwrap();
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn automatic_concurrent_windows_and_reconnect_share_running_attempt() {
    let park = Arc::new(GetPrPark::default());
    let forge = Arc::new(StubForge {
        get_pr_park: Some(park.clone()),
        ..Default::default()
    });
    let (_db, svc, ws) = setup(forge.clone(), 86400).await;
    let first = {
        let svc = svc.clone();
        let ws = ws.clone();
        tokio::spawn(async move {
            intent_core::with_caller(owner_caller(&svc).await, svc.pr_refresh_automatic(ws)).await
        })
    };
    park.pause.wait_reached().await;
    // Even after the interval passes, a slow running attempt owns admission.
    svc.age_automatic_pr_refresh(&ws, 900);
    assert_eq!(
        intent_core::with_caller(
            owner_caller(&svc).await,
            svc.pr_refresh_automatic(ws.clone())
        )
        .await
        .unwrap()["outcome"],
        "skipped"
    );
    first.abort(); // a dropped connection cannot release the retained writer
    assert_eq!(
        intent_core::with_caller(owner_caller(&svc).await, svc.pr_refresh_automatic(ws))
            .await
            .unwrap()["outcome"],
        "skipped"
    );
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 1);
    park.pause.release();
    svc.shutdown_store_writers().await;
}

#[tokio::test]
async fn automatic_calls_honor_global_pause_and_restart_has_no_old_reservations() {
    let forge = Arc::new(StubForge::default());
    let (_db, svc, ws) = setup(forge.clone(), 86400).await;
    svc.pause_forge_budget_for(std::time::Duration::from_secs(3600), false)
        .await;
    assert_eq!(
        intent_core::with_caller(
            owner_caller(&svc).await,
            svc.pr_refresh_automatic(ws.clone())
        )
        .await
        .unwrap()["outcome"],
        "skipped"
    );
    assert!(forge.seen_get_pr.lock().unwrap().is_empty());
    svc.expire_forge_pause().await;
    intent_core::with_caller(
        owner_caller(&svc).await,
        svc.pr_refresh_automatic(ws.clone()),
    )
    .await
    .unwrap();
    let restarted = Services::new_isolated(svc.store().clone()).with_source_control(forge.clone());
    intent_core::with_caller(owner_caller(&svc).await, restarted.pr_refresh_automatic(ws))
        .await
        .unwrap();
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn automatic_root_backoff_keeps_local_maintenance_and_new_roots_available() {
    let primary = SweepRepo::init("main", None);
    let first = SweepRepo::init("feature", Some("https://github.com/o/r.git"));
    let second = SweepRepo::init("feature", Some("https://github.com/o/r.git"));
    sweep_commit(&first.dir);
    let (_db, svc, mut ws) = sweep_setup(&primary.dir).await;
    let now = time::OffsetDateTime::now_utc();
    ws.updated_at = (now - time::Duration::hours(1))
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    ws.last_activity = None;
    let mut root = sweep_root(&ws.id, &first.dir, Some(("o", "r")));
    root.pr_number = Some(42);
    svc.store().upsert_workspace_git_root(&root).await.unwrap();
    let forge = Arc::new(StubForge {
        discover: true,
        ..Default::default()
    });
    let sc: Arc<dyn SourceControl> = forge.clone();
    svc.sweep_workspace_git_roots(&ws, Some(&sc), 900, true)
        .await;
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 1);
    // Local root bookkeeping remains available while its forge read is idle.
    sqlx::query("UPDATE workspace_git_root SET registered_commit_sha = NULL WHERE id = ?")
        .bind(&root.id.0)
        .execute(svc.store().write_pool())
        .await
        .unwrap();
    // The stored workspace is idle too, so plain maintenance runs skip it.
    sqlx::query("UPDATE workspace SET updated_at = ?, last_activity = NULL WHERE id = ?")
        .bind(&ws.updated_at)
        .bind(&ws.id.0)
        .execute(svc.store().write_pool())
        .await
        .unwrap();
    for _ in 1..15 {
        svc.age_automatic_pr_refresh(&ws.id, 60);
        assert_eq!(svc.maintain_git_roots(false, now, None).await.workspaces, 0);
        svc.sweep_workspace_git_roots(&ws, Some(&sc), 900, false)
            .await;
        assert!(svc
            .store()
            .get_workspace_git_root(&root.id)
            .await
            .unwrap()
            .registered_commit_sha
            .is_none());
        assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 1);
    }
    svc.sweep_workspace_git_roots(&ws, Some(&sc), 900, true)
        .await;
    assert!(svc
        .store()
        .get_workspace_git_root(&root.id)
        .await
        .unwrap()
        .registered_commit_sha
        .is_some());
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 1);
    let mut new_root = sweep_root(&ws.id, &second.dir, Some(("o", "r")));
    new_root.pr_number = Some(43);
    svc.store()
        .upsert_workspace_git_root(&new_root)
        .await
        .unwrap();
    svc.sweep_workspace_git_roots(&ws, Some(&sc), 900, false)
        .await;
    assert_eq!(
        forge.seen_get_pr.lock().unwrap().len(),
        2,
        "new root has independent admission"
    );
    svc.age_automatic_pr_refresh(&ws.id, 900);
    svc.sweep_workspace_git_roots(&ws, Some(&sc), 900, true)
        .await;
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 4);
}

/// A plain `git.root-maintenance` run maintains a workspace active in the
/// last 30 minutes (by `updatedAt` or `lastActivity`); a full run
/// maintains every workspace.
#[tokio::test]
async fn automatic_local_maintenance_preserves_scan_cadence_independently_of_forge() {
    let (_db, svc, id) = setup(Arc::new(StubForge::default()), 86400).await;
    let mut ws = svc.store().get_workspace(&id).await.unwrap();
    let now = time::OffsetDateTime::now_utc();
    ws.updated_at = now_iso();
    ws.last_activity = None;
    assert!(pr_ops::local_root_maintenance_due(&ws, false, now));
    assert!(pr_ops::local_root_maintenance_due(&ws, true, now));
    ws.updated_at = (now - time::Duration::hours(1))
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    assert!(!pr_ops::local_root_maintenance_due(&ws, false, now));
    assert!(pr_ops::local_root_maintenance_due(&ws, true, now));
    ws.last_activity = Some(now_iso());
    assert!(pr_ops::local_root_maintenance_due(&ws, false, now));
}

/// Across processes an automatic refresh is single-flight: while another
/// process holds the workspace's refresh lease, this one skips without a
/// forge call (keeping its own interval reservation); once the lease is free
/// and the interval passed, it refreshes and releases the lease again.
#[tokio::test]
async fn a_refresh_another_process_holds_is_skipped_without_a_forge_call() {
    let forge = Arc::new(StubForge::default());
    let (_db, svc, ws) = setup(forge.clone(), 0).await;
    let ttl = std::time::Duration::from_secs(600);
    let held = svc
        .store()
        .acquire_lease("pr-refresh", ws.as_str(), ttl)
        .await
        .unwrap()
        .expect("the other process takes the refresh lease");
    let skipped = intent_core::with_caller(
        owner_caller(&svc).await,
        svc.pr_refresh_automatic(ws.clone()),
    )
    .await
    .unwrap();
    assert_eq!(skipped["outcome"], "skipped");
    assert!(forge.seen_get_pr.lock().unwrap().is_empty());

    svc.store().release_lease(held).await.unwrap();
    svc.age_automatic_pr_refresh(&ws, 60);
    let refreshed = intent_core::with_caller(
        owner_caller(&svc).await,
        svc.pr_refresh_automatic(ws.clone()),
    )
    .await
    .unwrap();
    assert_eq!(refreshed["prNumber"], 42);
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 1);
    assert!(
        svc.store()
            .acquire_lease("pr-refresh", ws.as_str(), ttl)
            .await
            .unwrap()
            .is_some(),
        "the refresh released its lease"
    );
}
