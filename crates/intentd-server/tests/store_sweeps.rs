//! A served Postgres tenant sweeps its own store: the tenant runtime's event
//! retention and idempotency reaper jobs remove the tenant's old ephemeral
//! events and expired idempotency keys, keep its recent rows and lifecycle
//! events, never touch another tenant's rows, stop with the tenant's fence,
//! and keep their cadence across a restart.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(feature = "postgres")]

mod lease_timing;

use std::time::Duration;

use intent_app::tenant;
use intent_services::jobs::JobLimits;
use intent_services::retention::TenantSweepTiming;
use intent_store::postgres::{self, PgPool, WriterLimits};
use intent_store::OrchestratorOnly;
use intentd_server::serve::serve_tenant_with;
use lease_timing::lease_timing;

const OLD: &str = "2020-01-01T00:00:00.000Z";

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

fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(30))
}

/// Sweeps every 100 ms, the first retention run at once.
fn fast() -> TenantSweepTiming {
    TenantSweepTiming {
        retention_start_delay: Duration::ZERO,
        retention_interval: Some(Duration::from_millis(100)),
        reap_interval: Duration::from_millis(100),
        token_usage_scan_interval: Duration::from_millis(100),
        attachment_sweep_interval: Duration::from_millis(100),
        attachment_sweep_start_delay: Duration::ZERO,
        auto_archive_interval: Duration::from_millis(100),
        auto_archive_start_delay: Duration::ZERO,
        auto_retire_interval: Duration::from_millis(100),
        auto_retire_start_delay: Duration::ZERO,
        git_root_maintenance_interval: Duration::from_millis(100),
        git_root_maintenance_start_delay: Duration::ZERO,
        tracked_changes_sweep_interval: Duration::from_millis(100),
        tracked_changes_sweep_start_delay: Duration::ZERO,
        limits: JobLimits {
            poll_min: Duration::from_millis(50),
            poll_max: Duration::from_millis(100),
            ..JobLimits::default()
        },
    }
}

/// Insert `tenant`'s rows as another session would, holding the tenant's
/// writer lock (the `row_seq` trigger needs it). The rows bypass the
/// tenant's store, so they land even after its fence.
async fn seed(pool: &PgPool, tenant: &str, prefix: &str) {
    let now = intent_core::now_iso();
    let mut tx = pool.begin().await.expect("begin");
    let long = Duration::from_secs(60);
    let limits = WriterLimits {
        wait_budget: long,
        lock_attempt: long,
        statement_timeout: long,
        idle_in_transaction_timeout: long,
    };
    postgres::lock_tenant_writer(&mut tx, tenant, long, &limits)
        .await
        .expect("take the writer lock");
    let sql = format!(
        "INSERT INTO event (tenant_id, id, workspace_id, timestamp, event_type, actor) VALUES \
           ('{tenant}', '{prefix}-old-stream', 'ws', '{OLD}', 'agent:stream:delta', '{{}}'), \
           ('{tenant}', '{prefix}-new-stream', 'ws', '{now}', 'agent:stream:delta', '{{}}'), \
           ('{tenant}', '{prefix}-old-lifecycle', 'ws', '{OLD}', 'workspace:created', '{{}}'); \
         INSERT INTO idempotency_key (tenant_id, workspace_id, idempotency_key, method, \
           result_json, created_at) VALUES \
           ('{tenant}', '', '{prefix}-old-key', 'm', '1', '{OLD}'), \
           ('{tenant}', '', '{prefix}-new-key', 'm', '1', '{now}');"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&mut *tx)
        .await
        .expect("seed rows");
    tx.commit().await.expect("commit seed");
}

/// `tenant`'s seeded rows that are still there, sorted.
async fn left(pool: &PgPool, tenant: &str) -> Vec<String> {
    let mut rows: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM event WHERE tenant_id = $1 \
         UNION ALL SELECT idempotency_key FROM idempotency_key WHERE tenant_id = $1",
    )
    .bind(tenant)
    .fetch_all(pool)
    .await
    .expect("read rows");
    rows.sort();
    rows
}

fn kept(prefix: &str) -> Vec<String> {
    let mut rows: Vec<String> = ["new-key", "new-stream", "old-lifecycle"]
        .iter()
        .map(|r| format!("{prefix}-{r}"))
        .collect();
    rows.sort();
    rows
}

fn all(prefix: &str) -> Vec<String> {
    let mut rows = kept(prefix);
    rows.extend(
        ["old-key", "old-stream"]
            .iter()
            .map(|r| format!("{prefix}-{r}")),
    );
    rows.sort();
    rows
}

async fn until_swept(pool: &PgPool, tenant: &str, prefix: &str) {
    tokio::time::timeout(wait(), async {
        while left(pool, tenant).await != kept(prefix) {
            // timing-guard: poll until the tenant's sweep jobs have run
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the tenant runtime swept {tenant}'s expired rows"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_served_tenant_sweeps_only_its_own_expired_rows_until_its_fence() {
    let Some(pool) = pool().await else { return };
    let dir = tempfile::tempdir().unwrap();
    let run = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
    let subject = format!("sweep-{run}");
    // Another tenant of the same database that no runtime serves here: its
    // rows use the same keys and must survive the subject's sweeps.
    let other = format!("other-{run}");
    seed(&pool, &other, "r").await;

    let mut served = serve_tenant_with(
        pool.clone(),
        &subject,
        dir.path(),
        &format!("orchestrator-test-{run}"),
        lease_timing(),
        fast(),
        std::sync::Arc::new(postgres::SecretKeyring::new("test", &[0x5a; 32]).unwrap()),
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("serve the tenant");
    assert_eq!(served.runtime().loops_running(), tenant::TENANT_LOOPS);
    seed(&pool, &subject, "r").await;

    until_swept(&pool, &subject, "r").await;
    assert_eq!(
        left(&pool, &other).await,
        all("r"),
        "the other tenant keeps every row"
    );

    assert!(served.fence().fire("test: lease lost"));
    let report = tokio::time::timeout(wait(), served.stopped())
        .await
        .expect("the fence finishes");
    assert!(report.overran.is_empty(), "{:?}", report.overran);
    assert_eq!(
        served.runtime().loops_running(),
        0,
        "the job runner stopped"
    );

    // Expired rows that land after the fence stay: nothing sweeps them.
    seed(&pool, &subject, "late").await;
    // timing-guard: give a still-running runner many intervals to (wrongly) sweep
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut expected = kept("r");
    expected.extend(all("late"));
    expected.sort();
    assert_eq!(left(&pool, &subject).await, expected);
    assert_eq!(left(&pool, &other).await, all("r"));
}

/// The sweeps run as the tenant's jobs: each has its `job` row, and a
/// finished run on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_sweeps_run_as_the_tenants_jobs() {
    let Some(pool) = pool().await else { return };
    let dir = tempfile::tempdir().unwrap();
    let run = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
    let tenant = format!("sweep-jobs-{run}");
    let served = serve(&pool, &tenant, dir.path(), &fast()).await;
    seed(&pool, &tenant, "r").await;
    until_swept(&pool, &tenant, "r").await;

    let store = served.services().store().clone();
    for kind in ["store.event-retention", "store.idempotency-reap"] {
        let finished = tokio::time::timeout(wait(), async {
            loop {
                let status = store.job_status(kind, "").await.expect("read the job");
                if status.as_ref().is_some_and(|s| s.finished) {
                    return status.unwrap();
                }
                // timing-guard: poll until a run of the job recorded its result
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("a run of {kind} finished"));
        assert!(finished.period.is_some(), "{kind} is periodic");
        assert_eq!(finished.last_error, None, "{kind}");
    }
    assert!(served.fence().fire("test over"));
}

/// The token-usage scan runs as the tenant's job, shared with the desktop
/// daemon: its `usage.token-scan` row records finished runs, the workspace
/// gets its tally and its `workspace:tokenUsage-changed` event, and nothing
/// takes the old loop's `token-usage-scan` lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_token_usage_scan_runs_as_the_tenants_job() {
    let Some(pool) = pool().await else { return };
    let dir = tempfile::tempdir().unwrap();
    let run = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
    let tenant = format!("scan-job-{run}");
    let served = serve(&pool, &tenant, dir.path(), &fast()).await;
    let store = served.services().store().clone();
    let ws = intent_core::WorkspaceId::new();
    let mut sub = served
        .bus()
        .subscribe(intent_services::events::SubscriptionFilter {
            workspace_id: Some(ws.0.clone()),
            event_types: vec!["workspace:tokenUsage-changed".into()],
            ..Default::default()
        });
    store
        .insert_workspace(&intent_services::test_support::fixtures::workspace(&ws))
        .await
        .expect("insert a workspace");
    let kind = intent_services::token_usage_scan::TOKEN_USAGE_SCAN_JOB;
    let finished = tokio::time::timeout(wait(), async {
        loop {
            let status = store.job_status(kind, "").await.expect("read the job");
            let tallied = store
                .get_workspace(&ws)
                .await
                .expect("read the workspace")
                .token_usage
                .is_some();
            if tallied && status.as_ref().is_some_and(|s| s.finished) {
                return status.unwrap();
            }
            // timing-guard: poll until a scan run recorded its result
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the scan ran as the tenant's job");
    assert_eq!(finished.period, Some(Duration::from_millis(100)));
    assert_eq!(finished.last_error, None);
    let batch = tokio::time::timeout(wait(), sub.recv())
        .await
        .expect("the scan announced the tally")
        .expect("subscription open");
    assert!(!batch.is_empty());
    assert_eq!(batch[0].event_type, "workspace:tokenUsage-changed");
    let persisted = store
        .query_events(&intent_store::EventQuery {
            workspace_id: Some(ws.clone()),
            event_types: vec!["workspace:tokenUsage-changed".into()],
            ..Default::default()
        })
        .await
        .expect("query the events");
    assert!(
        persisted.is_empty(),
        "workspace:tokenUsage-changed is broadcast-only (never persisted)"
    );
    let loop_leases: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM lease WHERE tenant_id = $1 AND scope = 'token-usage-scan'",
    )
    .bind(&tenant)
    .fetch_one(&pool)
    .await
    .expect("count the old loop's leases");
    assert_eq!(loop_leases, 0, "no process takes the old loop's lease");
    assert!(served.fence().fire("test over"));
}

/// The attachment idempotency sweep runs as the tenant's job, shared with
/// the desktop daemon: its `store.attachment-idempotency-sweep` row records
/// finished runs, and it deletes the tenant's bindings past their 7-day
/// retention, keeping its live ones and another tenant's expired one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_attachment_sweep_runs_as_the_tenants_job() {
    let Some(pool) = pool().await else { return };
    let dir = tempfile::tempdir().unwrap();
    let run = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
    let tenant = format!("attach-sweep-{run}");
    let other = format!("attach-other-{run}");
    seed_attachment_keys(&pool, &tenant).await;
    seed_attachment_keys(&pool, &other).await;
    let served = serve(&pool, &tenant, dir.path(), &fast()).await;
    let store = served.services().store().clone();
    let kind = intent_services::attachment_idempotency_sweep::ATTACHMENT_IDEMPOTENCY_SWEEP_JOB;
    let finished = tokio::time::timeout(wait(), async {
        loop {
            let status = store.job_status(kind, "").await.expect("read the job");
            if status.as_ref().is_some_and(|s| s.finished) {
                return status.unwrap();
            }
            // timing-guard: poll until a sweep run recorded its result
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the attachment sweep ran as the tenant's job");
    assert_eq!(finished.period, Some(Duration::from_millis(100)));
    assert_eq!(attachment_keys(&pool, &tenant).await, ["live"]);
    assert_eq!(
        attachment_keys(&pool, &other).await,
        ["expired", "live"],
        "another tenant's bindings are not this tenant's to sweep"
    );
    assert!(served.fence().fire("test over"));
}

/// The auto-archive sweep runs as the tenant's job, shared with the desktop
/// daemon: with `workspace.autoArchiveIdleAfterDays` on (read live from the
/// tenant's settings), its `workspace.auto-archive` runs archive the
/// workspace idle past the window and keep the recent one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_auto_archive_runs_as_the_tenants_job() {
    let Some(pool) = pool().await else { return };
    let dir = tempfile::tempdir().unwrap();
    let run = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
    let tenant = format!("auto-archive-{run}");
    let served = serve(&pool, &tenant, dir.path(), &fast()).await;
    let services = served.services();
    let store = services.store().clone();
    let idle = intent_core::WorkspaceId::new();
    let recent = intent_core::WorkspaceId::new();
    for (id, created) in [(&idle, OLD.to_string()), (&recent, intent_core::now_iso())] {
        let mut ws = intent_services::test_support::fixtures::workspace(id);
        ws.created_at = created;
        store
            .insert_workspace(&ws)
            .await
            .expect("insert a workspace");
    }
    services
        .settings_registry()
        .expect("the tenant's settings")
        .apply(&[(
            "workspace.autoArchiveIdleAfterDays".to_string(),
            serde_json::json!(7),
        )])
        .expect("turn auto-archive on");
    let kind = intent_services::auto_archive::AUTO_ARCHIVE_JOB;
    let finished = tokio::time::timeout(wait(), async {
        loop {
            let status = store.job_status(kind, "").await.expect("read the job");
            let archived = store
                .get_workspace(&idle)
                .await
                .expect("read the workspace")
                .archived;
            if archived && status.as_ref().is_some_and(|s| s.finished) {
                return status.unwrap();
            }
            // timing-guard: poll until a run archived the idle workspace
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the auto-archive ran as the tenant's job");
    assert_eq!(finished.period, Some(Duration::from_millis(100)));
    assert!(
        !store
            .get_workspace(&recent)
            .await
            .expect("read the workspace")
            .archived,
        "a recent workspace is kept"
    );
    assert!(served.fence().fire("test over"));
}

/// The auto-retire sweep (the automatic purge) runs as the tenant's job,
/// shared with the desktop daemon: with `workspace.purgeArchivedAfterDays`
/// on (read live from the tenant's settings), its `workspace.auto-retire`
/// runs retire the workspace archived past the window (its folder removed)
/// and keep the recently archived one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_auto_retire_runs_as_the_tenants_job() {
    let Some(pool) = pool().await else { return };
    let dir = tempfile::tempdir().unwrap();
    let run = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
    let tenant = format!("auto-retire-{run}");
    let served = serve(&pool, &tenant, dir.path(), &fast()).await;
    let services = served.services();
    let store = services.store().clone();
    // The tenant's workspaces root, under its own data directory.
    let root = intentd_server::tenant_dir(dir.path(), &tenant).join("workspaces");
    let old = intent_core::WorkspaceId::new();
    let recent = intent_core::WorkspaceId::new();
    for (id, archived_at) in [(&old, OLD.to_string()), (&recent, intent_core::now_iso())] {
        store
            .insert_workspace(&purgeable(&root, id, &archived_at))
            .await
            .expect("insert an archived workspace");
    }
    services
        .settings_registry()
        .expect("the tenant's settings")
        .apply(&[(
            "workspace.purgeArchivedAfterDays".to_string(),
            serde_json::json!(7),
        )])
        .expect("turn the automatic purge on");
    let kind = intent_services::auto_retire::AUTO_RETIRE_JOB;
    let finished = tokio::time::timeout(wait(), async {
        loop {
            let status = store.job_status(kind, "").await.expect("read the job");
            let retired = store
                .get_workspace(&old)
                .await
                .expect("read the workspace")
                .is_retired();
            if retired
                && !root.join(old.as_str()).exists()
                && status.as_ref().is_some_and(|s| s.finished)
            {
                return status.unwrap();
            }
            // timing-guard: poll until a run purged the overdue workspace
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the auto-retire ran as the tenant's job");
    assert_eq!(finished.period, Some(Duration::from_millis(100)));
    assert!(
        !store
            .get_workspace(&recent)
            .await
            .expect("read the workspace")
            .is_retired(),
        "a recently archived workspace is kept"
    );
    assert!(root.join(recent.as_str()).is_dir(), "its folder is kept");
    assert!(served.fence().fire("test over"));
}

/// The stale tracked-changes sweep runs as the tenant's
/// `git.tracked-changes-sweep` job on Postgres: two passes prune a working
/// row for a clean path and keep a dirty path's row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_tracked_changes_sweep_runs_as_the_tenants_job() {
    let Some(pool) = pool().await else { return };
    let dir = tempfile::tempdir().unwrap();
    let worktree = tempfile::tempdir().unwrap();
    let init = std::process::Command::new("git")
        .args(["init", "-q"])
        .current_dir(worktree.path())
        .status()
        .expect("git init");
    assert!(init.success(), "git init");
    std::fs::write(worktree.path().join("dirty.rs"), "modified\n").unwrap();

    let run = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
    let tenant = format!("sweep-tracked-{run}");
    let served = serve(&pool, &tenant, dir.path(), &fast()).await;
    let store = served.services().store().clone();
    let ws = intent_core::WorkspaceId::new();
    let mut row = intent_services::test_support::fixtures::workspace(&ws);
    row.worktree_path = Some(worktree.path().to_string_lossy().into_owned());
    store
        .insert_workspace(&row)
        .await
        .expect("insert workspace");
    for path in ["dirty.rs", "gone.rs"] {
        store
            .upsert_tracked_change(&intent_store::NewTrackedChange {
                workspace_id: ws.clone(),
                path: path.to_string(),
                stage: "unstaged".to_string(),
                status: "modified".to_string(),
                agent_id: Some("agent-1".to_string()),
                session_id: None,
                turn: None,
                commit_hash: None,
                old_blob_sha: None,
                new_blob_sha: None,
                additions: 1,
                deletions: 0,
            })
            .await
            .expect("insert tracked change");
    }

    let finished = tokio::time::timeout(wait(), async {
        loop {
            let remaining: Vec<String> = store
                .list_tracked_changes(&ws)
                .await
                .expect("list tracked changes")
                .into_iter()
                .map(|r| r.path)
                .collect();
            let status = store
                .job_status(
                    intent_services::tracked_changes_sweep::TRACKED_CHANGES_SWEEP_JOB,
                    "",
                )
                .await
                .expect("read job row");
            if remaining == ["dirty.rs"] {
                if let Some(status) = status.filter(|s| s.finished) {
                    break status;
                }
            }
            // timing-guard: poll until two sweep passes pruned `gone.rs`
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the tracked-changes sweep ran as the tenant's job");
    assert_eq!(finished.period, Some(Duration::from_millis(100)));
    assert!(served.fence().fire("test over"));
}

/// An archived linked-worktree workspace under `root`, archived at
/// `archived_at`, that the purge may retire: its `<root>/<id>` folder holds
/// a file and its checkout is already gone (no git work to scan).
fn purgeable(
    root: &std::path::Path,
    id: &intent_core::WorkspaceId,
    archived_at: &str,
) -> intent_core::Workspace {
    let parent = root.join(id.as_str());
    std::fs::create_dir_all(&parent).unwrap();
    std::fs::write(parent.join("leftover.txt"), "purged with the folder").unwrap();
    let mut ws = intent_services::test_support::fixtures::workspace(id);
    ws.repository_path = Some(root.join("repo").to_string_lossy().to_string());
    ws.worktree_path = Some(parent.join("repo").to_string_lossy().to_string());
    ws.checkout_mode = Some(intent_core::CheckoutMode::Worktree);
    ws.archived = true;
    ws.archived_at = Some(archived_at.to_string());
    ws
}

/// Bind an `expired` (8 days old) and a `live` attachment idempotency key
/// in `tenant`, as another session would, holding the tenant's writer lock.
async fn seed_attachment_keys(pool: &PgPool, tenant: &str) {
    let long = Duration::from_secs(60);
    let limits = WriterLimits {
        wait_budget: long,
        lock_attempt: long,
        statement_timeout: long,
        idle_in_transaction_timeout: long,
    };
    let now = intent_core::now_iso();
    let mut tx = pool.begin().await.expect("begin");
    postgres::lock_tenant_writer(&mut tx, tenant, long, &limits)
        .await
        .expect("take the writer lock");
    let sql = format!(
        "INSERT INTO attachments (tenant_id, id, workspace_id, file_name, size, uploaded_at, \
           stored_path) VALUES \
           ('{tenant}', 'a-expired', 'ws', 'e.txt', 1, '{OLD}', 'e.txt'), \
           ('{tenant}', 'a-live', 'ws', 'l.txt', 1, '{now}', 'l.txt'); \
         INSERT INTO attachment_idempotency_keys (tenant_id, workspace_id, \"key\", \
           attachment_id, fingerprint, created_at) VALUES \
           ('{tenant}', 'ws', 'expired', 'a-expired', 'f', '{OLD}'), \
           ('{tenant}', 'ws', 'live', 'a-live', 'f', '{now}');"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&mut *tx)
        .await
        .expect("seed attachment keys");
    tx.commit().await.expect("commit seed");
}

/// `tenant`'s bound attachment idempotency keys, sorted.
async fn attachment_keys(pool: &PgPool, tenant: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT \"key\" FROM attachment_idempotency_keys WHERE tenant_id = $1 ORDER BY 1",
    )
    .bind(tenant)
    .fetch_all(pool)
    .await
    .expect("read attachment keys")
}

/// A sweep's cadence survives a restart: the next holder runs a sweep that
/// is already due on its first pass, without waiting the first-start delay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_overdue_sweep_runs_at_once_on_the_next_start() {
    let Some(pool) = pool().await else { return };
    let dir = tempfile::tempdir().unwrap();
    let run = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
    let tenant = format!("sweep-restart-{run}");
    let mut first = serve(&pool, &tenant, dir.path(), &fast()).await;
    seed(&pool, &tenant, "r").await;
    until_swept(&pool, &tenant, "r").await;
    assert!(first.fence().fire("restart"));
    tokio::time::timeout(wait(), first.stopped())
        .await
        .expect("the first holder stops");
    assert!(first.lease().release().await.expect("release"));
    // A run the fence cut short keeps its job lease until the TTL (60 s);
    // a crashed holder's would too. Lapse it, as the TTL would.
    lapse_job_leases(&pool, &tenant).await;

    // An hour before a new tenant's first retention run: only a due job row
    // left by the first holder sweeps within the test's wait.
    seed(&pool, &tenant, "next").await;
    let late_start = TenantSweepTiming {
        retention_start_delay: Duration::from_secs(3600),
        ..fast()
    };
    let next = serve(&pool, &tenant, dir.path(), &late_start).await;
    let mut expected = kept("r");
    expected.extend(kept("next"));
    expected.sort();
    tokio::time::timeout(wait(), async {
        while left(&pool, &tenant).await != expected {
            // timing-guard: poll until the next holder's sweeps have run
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the next holder runs the overdue sweeps at once");
    assert!(next.fence().fire("test over"));
}

/// Expire `tenant`'s live job leases, under its writer lock.
async fn lapse_job_leases(pool: &PgPool, tenant: &str) {
    let mut tx = pool.begin().await.expect("begin");
    let long = Duration::from_secs(60);
    let limits = WriterLimits {
        wait_budget: long,
        lock_attempt: long,
        statement_timeout: long,
        idle_in_transaction_timeout: long,
    };
    postgres::lock_tenant_writer(&mut tx, tenant, long, &limits)
        .await
        .expect("take the writer lock");
    sqlx::query(
        "UPDATE lease SET expires_at = clock_timestamp() - interval '1 second' \
         WHERE tenant_id = $1 AND scope LIKE 'job.%' AND expires_at > clock_timestamp()",
    )
    .bind(tenant)
    .execute(&mut *tx)
    .await
    .expect("lapse the job leases");
    tx.commit().await.expect("commit");
}

async fn serve(
    pool: &PgPool,
    tenant: &str,
    dir: &std::path::Path,
    timing: &TenantSweepTiming,
) -> intentd_server::serve::ServedTenant {
    let run = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
    serve_tenant_with(
        pool.clone(),
        tenant,
        dir,
        &format!("orchestrator-test-{run}"),
        lease_timing(),
        *timing,
        std::sync::Arc::new(postgres::SecretKeyring::new("test", &[0x5a; 32]).unwrap()),
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("serve the tenant")
}
