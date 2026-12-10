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
        let clock = intent_store::JobTestClock::start(svc.store().clone());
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
        clock
            .advance(std::time::Duration::from_secs(interval - 15))
            .await
            .unwrap();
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
        clock
            .advance(std::time::Duration::from_secs(15))
            .await
            .unwrap();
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
    let clock = intent_store::JobTestClock::start(svc.store().clone());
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
    svc.run_due_pr_refresh_jobs().await;
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 1);
    assert!(
        intent_core::with_caller(owner_caller(&svc).await, svc.pr_refresh(ws.clone()))
            .await
            .is_err()
    );
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 2);
    clock
        .advance(std::time::Duration::from_secs(900))
        .await
        .unwrap();
    assert!(
        intent_core::with_caller(owner_caller(&svc).await, svc.pr_refresh_automatic(ws))
            .await
            .is_err()
    );
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn the_job_and_automatic_commands_share_the_cadence_in_both_directions() {
    let forge = Arc::new(StubForge::default());
    let (_db, svc, ws) = setup(forge.clone(), 86400).await;
    let clock = intent_store::JobTestClock::start(svc.store().clone());
    intent_core::with_caller(
        owner_caller(&svc).await,
        svc.pr_refresh_automatic(ws.clone()),
    )
    .await
    .unwrap();
    svc.run_due_pr_refresh_jobs().await;
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 1);
    clock
        .advance(std::time::Duration::from_secs(900))
        .await
        .unwrap();
    svc.run_due_pr_refresh_jobs().await;
    intent_core::with_caller(owner_caller(&svc).await, svc.pr_refresh_automatic(ws))
        .await
        .unwrap();
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn automatic_activity_resumes_and_idle_workspaces_do_not_slow_active_ones() {
    let forge = Arc::new(StubForge::default());
    let (_db, svc, ws) = setup(forge.clone(), 86400).await;
    let clock = intent_store::JobTestClock::start(svc.store().clone());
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
    clock
        .advance(std::time::Duration::from_secs(60))
        .await
        .unwrap();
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
    // Even after the interval passes, a run in flight owns the job (only age
    // the job rows, keeping the parked run's lease live).
    svc.store()
        .age_all_jobs(std::time::Duration::from_secs(900))
        .await
        .unwrap();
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

/// The pause defers an automatic call without a forge call or a change to
/// the row's cadence, and the cadence is the store's: a restarted process
/// (fresh in-memory state) does not refresh a workspace checked within its
/// interval.
#[tokio::test]
async fn automatic_calls_honor_global_pause_and_the_cadence_survives_a_restart() {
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
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 1);
    let restarted = Services::new_isolated(svc.store().clone()).with_source_control(forge.clone());
    let clock = intent_store::JobTestClock::start(restarted.store().clone());
    assert_eq!(
        intent_core::with_caller(
            owner_caller(&svc).await,
            restarted.pr_refresh_automatic(ws.clone())
        )
        .await
        .unwrap()["outcome"],
        "skipped"
    );
    assert_eq!(restarted.run_due_pr_refresh_jobs().await, 0);
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 1);
    clock
        .advance(std::time::Duration::from_secs(900))
        .await
        .unwrap();
    intent_core::with_caller(owner_caller(&svc).await, restarted.pr_refresh_automatic(ws))
        .await
        .unwrap();
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 2);
}

/// A workspace's roots refresh in its `pr.refresh` run, on the workspace's
/// cadence: a run that is not due fetches no root, a root registered
/// meanwhile is refreshed by the next due run, and the local root upkeep
/// (the `git.root-maintenance` job) is independent of the forge cadence.
#[tokio::test]
async fn roots_refresh_on_the_workspace_cadence_and_local_maintenance_stays_independent() {
    let primary = SweepRepo::init("main", None);
    let first = SweepRepo::init("feature", Some("https://github.com/o/r.git"));
    let second = SweepRepo::init("feature", Some("https://github.com/o/r.git"));
    sweep_commit(&first.dir);
    let (_db, svc, ws) = sweep_setup(&primary.dir).await;
    let idle = (time::OffsetDateTime::now_utc() - time::Duration::days(2))
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    sqlx::query(
        "UPDATE workspace SET created_at = ?, last_content_activity = ?, updated_at = ?, \
         last_activity = NULL WHERE id = ?",
    )
    .bind(&idle)
    .bind(&idle)
    .bind(&idle)
    .bind(&ws.id.0)
    .execute(svc.store().write_pool())
    .await
    .unwrap();
    let mut root = sweep_root(&ws.id, &first.dir, Some(("o", "r")));
    root.pr_number = Some(42);
    svc.store().upsert_workspace_git_root(&root).await.unwrap();
    let forge = Arc::new(StubForge {
        discover: true,
        ..Default::default()
    });
    let svc = svc.with_source_control(forge.clone());
    // The workspace has no repository, so every PR read is a root's.
    let root_reads = || forge.seen_get_pr.lock().unwrap().len();
    assert_eq!(svc.run_due_pr_refresh_jobs().await, 1);
    assert_eq!(root_reads(), 1);
    sqlx::query("UPDATE workspace_git_root SET registered_commit_sha = NULL WHERE id = ?")
        .bind(&root.id.0)
        .execute(svc.store().write_pool())
        .await
        .unwrap();
    for _ in 0..3 {
        assert_eq!(svc.run_due_pr_refresh_jobs().await, 0, "not due");
        assert_eq!(
            svc.maintain_git_roots(false, time::OffsetDateTime::now_utc(), None)
                .await
                .workspaces,
            0,
            "an idle workspace is left to the full maintenance run"
        );
    }
    assert_eq!(root_reads(), 1);
    svc.maintain_git_roots(true, time::OffsetDateTime::now_utc(), None)
        .await;
    assert!(svc
        .store()
        .get_workspace_git_root(&root.id)
        .await
        .unwrap()
        .registered_commit_sha
        .is_some());
    assert_eq!(root_reads(), 1, "maintenance makes no forge call");
    let mut new_root = sweep_root(&ws.id, &second.dir, Some(("o", "r")));
    new_root.pr_number = Some(43);
    svc.store()
        .upsert_workspace_git_root(&new_root)
        .await
        .unwrap();
    assert_eq!(svc.run_due_pr_refresh_jobs().await, 0);
    assert_eq!(root_reads(), 1);
    let clock = intent_store::JobTestClock::start(svc.store().clone());
    clock
        .advance(std::time::Duration::from_secs(3600))
        .await
        .unwrap();
    assert_eq!(svc.run_due_pr_refresh_jobs().await, 1);
    assert_eq!(root_reads(), 3, "both roots in the next due run");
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
/// process holds the workspace's `pr.refresh` job lease, this one skips
/// without a forge call; once the lease is free it refreshes under the job
/// lease, records the run, and releases the lease again.
#[tokio::test]
async fn a_refresh_another_process_holds_is_skipped_without_a_forge_call() {
    let forge = Arc::new(StubForge::default());
    let (_db, svc, ws) = setup(forge.clone(), 0).await;
    let ttl = std::time::Duration::from_secs(600);
    let job = crate::pr_refresh_job::PR_REFRESH_JOB;
    let held = svc
        .store()
        .acquire_job_lease(job, ws.as_str(), ttl, 8)
        .await
        .unwrap()
        .expect("the other process takes the job lease");
    let skipped = intent_core::with_caller(
        owner_caller(&svc).await,
        svc.pr_refresh_automatic(ws.clone()),
    )
    .await
    .unwrap();
    assert_eq!(skipped["outcome"], "skipped");
    assert!(forge.seen_get_pr.lock().unwrap().is_empty());

    svc.store().release_lease(held).await.unwrap();
    let refreshed = intent_core::with_caller(
        owner_caller(&svc).await,
        svc.pr_refresh_automatic(ws.clone()),
    )
    .await
    .unwrap();
    assert_eq!(refreshed["prNumber"], 42);
    assert_eq!(forge.seen_get_pr.lock().unwrap().len(), 1);
    let status = svc
        .store()
        .job_status(job, ws.as_str())
        .await
        .unwrap()
        .expect("the row");
    assert!(status.finished, "the run was recorded");
    assert!(
        status.due_in > std::time::Duration::from_secs(30),
        "due again after the active interval: {:?}",
        status.due_in
    );
    assert!(
        svc.store()
            .acquire_job_lease(job, ws.as_str(), ttl, 8)
            .await
            .unwrap()
            .is_some(),
        "the refresh released its lease"
    );
}
