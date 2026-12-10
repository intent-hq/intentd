//! Single-flight work across the processes of one Postgres tenant (stateless
//! replicas groundwork): two `Services`, each on its own unclaimed store of
//! the tenant as two daemons would run, never refresh one workspace's PR or
//! poll one PR monitor at once, and a process whose refresh lease was taken
//! over writes nothing late.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(feature = "postgres")]

use std::sync::Arc;

use intent_core::{AgentId, AgentSession, AgentStatus, Workspace, WorkspaceId};
use intent_services::event_subscriptions::{
    EventSubscriptionCatchUpJob, EVENT_SUBSCRIPTION_CATCH_UP_JOB,
};
use intent_services::jobs::{JobContext, JobFuture, JobHandler, JobLimits, JobSpec};
use intent_services::pr_monitor_job::{PrMonitorPollJob, PR_MONITOR_JOB};
use intent_services::pr_refresh_job::{PrRefreshJob, PR_REFRESH_JOB};
use intent_services::test_support::stub_forge::{GetPrPark, StubForge};
use intent_services::Services;
use intent_store::postgres::{self, PgPool, PostgresOptions, TenantId};
use intent_store::{OrchestratorOnly, Store};
use tokio::sync::Barrier;

async fn pool() -> Option<PgPool> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    let pool = postgres::connect(&url, 16).await.expect("connect");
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

/// A workspace of repository `o/r` linked to PR 42 (the stub forge's PR).
async fn seed_workspace(store: &Store) -> WorkspaceId {
    let id = WorkspaceId::new();
    let now = intent_core::now_iso();
    store
        .insert_workspace(&Workspace {
            id: id.clone(),
            title: "single flight".into(),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now,
            repository_owner: Some("o".into()),
            repository_name: Some("r".into()),
            pr_number: Some(42),
            ..Workspace::default()
        })
        .await
        .expect("seed the workspace");
    id
}

/// A stub forge whose first `get_pr` parks until released.
fn parking_forge() -> (Arc<StubForge>, Arc<GetPrPark>) {
    let park = Arc::new(GetPrPark::default());
    let forge = Arc::new(StubForge {
        get_pr_park: Some(Arc::clone(&park)),
        ..StubForge::default()
    });
    (forge, park)
}

fn get_pr_calls(forge: &StubForge) -> usize {
    forge.seen_get_pr.lock().unwrap().len()
}

/// Both processes start one workspace's automatic PR refresh together:
/// one takes the `pr.refresh` job lease and calls the forge; the other skips with
/// no forge call while it runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_processes_never_refresh_one_workspace_at_once() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("single-flight-refresh");
    let store_a = open(&pool, &tenant, "process-a").await;
    let store_b = open(&pool, &tenant, "process-b").await;
    let ws = seed_workspace(&store_a).await;
    let (forge_a, park_a) = parking_forge();
    let (forge_b, park_b) = parking_forge();
    let a = Services::new_isolated(store_a).with_source_control(forge_a.clone());
    let b = Services::new_isolated(store_b).with_source_control(forge_b.clone());

    let start = Arc::new(Barrier::new(2));
    let refresh = |svc: Services| {
        let ws = ws.clone();
        let start = Arc::clone(&start);
        tokio::spawn(async move {
            start.wait().await;
            svc.refresh_workspace_pr_automatically_for_test(&ws).await
        })
    };
    let (run_a, run_b) = (refresh(a), refresh(b));
    // Whoever took the lease is parked in its forge read.
    let a_won = tokio::select! {
        () = park_a.pause.wait_reached() => true,
        () = park_b.pause.wait_reached() => false,
    };
    let (winner, loser, winner_park, loser_forge) = if a_won {
        (run_a, run_b, park_a, &forge_b)
    } else {
        (run_b, run_a, park_b, &forge_a)
    };
    assert_eq!(
        loser.await.unwrap().unwrap(),
        "skipped",
        "the other process skips while the refresh runs"
    );
    assert_eq!(get_pr_calls(loser_forge), 0, "and never calls the forge");
    winner_park.pause.release();
    assert_ne!(winner.await.unwrap().unwrap(), "skipped");
    assert_eq!(get_pr_calls(&forge_a) + get_pr_calls(&forge_b), 1);
}

/// A refresh whose lease lapsed and was taken by another process writes
/// nothing when its forge read returns: its write guards the lease, fails
/// with `LeaseLost`, and the workspace keeps what the new holder wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refresh_that_lost_its_lease_writes_nothing_late() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("single-flight-late");
    let store_a = open(&pool, &tenant, "process-a").await;
    let store_b = open(&pool, &tenant, "process-b").await;
    let ws = seed_workspace(&store_a).await;
    // Process A would record the PR as merged; process B sees it open.
    let park = Arc::new(GetPrPark::default());
    let forge_a = Arc::new(StubForge {
        get_pr_park: Some(Arc::clone(&park)),
        merged_linked: true,
        ..StubForge::default()
    });
    let a = Services::new_isolated(store_a).with_source_control(forge_a);
    let b =
        Services::new_isolated(store_b.clone()).with_source_control(Arc::new(StubForge::default()));

    let stale = tokio::spawn({
        let ws = ws.clone();
        async move { a.refresh_workspace_pr_automatically_for_test(&ws).await }
    });
    park.pause.wait_reached().await;
    // A's holder stops renewing long enough for the lease to lapse.
    sqlx::query(
        "UPDATE lease SET expires_at = clock_timestamp() \
         WHERE tenant_id = $1 AND scope = 'job.pr.refresh' AND lease_key = $2",
    )
    .bind(&tenant)
    .bind(ws.as_str())
    .execute(&pool)
    .await
    .unwrap();
    let fresh = b.refresh_workspace_pr_automatically_for_test(&ws).await;
    assert_ne!(fresh.unwrap(), "skipped", "B takes the lapsed lease");
    let after_b = store_b.get_workspace(&ws).await.unwrap();

    park.pause.release();
    let late = stale.await.unwrap();
    assert!(
        matches!(late, Err(intent_core::Error::LeaseLost(_))),
        "the stale holder's write fails: {late:?}"
    );
    let now = store_b.get_workspace(&ws).await.unwrap();
    assert_eq!(now.pr_status, after_b.pr_status, "nothing landed late");
    assert_eq!(now.updated_at, after_b.updated_at);
    assert_ne!(now.pr_status, Some(intent_core::PullRequestStatus::Merged));
}

/// Both processes sweep the tenant's PR monitors together: the monitor is
/// polled by one of them only; the other leaves it while the poll runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_processes_never_poll_one_monitor_at_once() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("single-flight-monitor");
    let store_a = open(&pool, &tenant, "process-a").await;
    let store_b = open(&pool, &tenant, "process-b").await;
    let ws = seed_workspace(&store_a).await;
    let owner = AgentId::from("agent-single-flight");
    let now = intent_core::now_iso();
    store_a
        .insert_agent_session(&AgentSession {
            id: owner.clone(),
            workspace_id: ws.clone(),
            name: "Owner".into(),
            name_explicitly_set: true,
            status: AgentStatus::Active,
            created_at: now.clone(),
            updated_at: now,
            ..AgentSession::default()
        })
        .await
        .expect("seed the owner");
    Services::new_isolated(store_a.clone())
        .with_source_control(Arc::new(StubForge::default()))
        .pr_monitor_register(&ws, &owner, "o", "r", 42)
        .await
        .expect("register the monitor");

    let (forge_a, park_a) = parking_forge();
    let (forge_b, park_b) = parking_forge();
    let a = Services::new_isolated(store_a).with_source_control(forge_a.clone());
    let b = Services::new_isolated(store_b).with_source_control(forge_b.clone());
    let start = Arc::new(Barrier::new(2));
    let sweep = |svc: Services| {
        let start = Arc::clone(&start);
        tokio::spawn(async move {
            start.wait().await;
            svc.poll_pr_monitors().await;
        })
    };
    let (run_a, run_b) = (sweep(a), sweep(b));
    let a_won = tokio::select! {
        () = park_a.pause.wait_reached() => true,
        () = park_b.pause.wait_reached() => false,
    };
    let (winner, loser, winner_park, loser_forge) = if a_won {
        (run_a, run_b, park_a, &forge_b)
    } else {
        (run_b, run_a, park_b, &forge_a)
    };
    loser.await.unwrap();
    assert_eq!(
        get_pr_calls(loser_forge),
        0,
        "the other process's sweep leaves the monitor being polled"
    );
    winner_park.pause.release();
    winner.await.unwrap();
    assert_eq!(get_pr_calls(&forge_a) + get_pr_calls(&forge_b), 1);
}

/// Runs the `pr.refresh` job after another process took its job lease:
/// lapses the run's lease and acquires it on `other` before the job's
/// first await, so the job's writes run under a lease it no longer holds.
struct PrRefreshAfterLosingTheLease {
    pool: PgPool,
    tenant: String,
    other: Store,
    taken: Arc<std::sync::atomic::AtomicU32>,
    ended: Arc<std::sync::atomic::AtomicU32>,
}

impl JobHandler for PrRefreshAfterLosingTheLease {
    fn spec(&self) -> JobSpec {
        PrRefreshJob.spec()
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        use std::sync::atomic::Ordering;
        let (pool, tenant, other) = (self.pool.clone(), self.tenant.clone(), self.other.clone());
        let (taken, ended) = (Arc::clone(&self.taken), Arc::clone(&self.ended));
        let key = ctx.run().key.clone();
        let job = PrRefreshJob.run(ctx);
        Box::pin(async move {
            sqlx::query(
                "UPDATE lease SET expires_at = clock_timestamp() - interval '1 second' \
                 WHERE tenant_id = $1 AND scope = 'job.pr.refresh' AND lease_key = $2",
            )
            .bind(&tenant)
            .bind(&key)
            .execute(&pool)
            .await
            .expect("lapse the run's job lease");
            let lease = other
                .acquire_job_lease(
                    PR_REFRESH_JOB,
                    &key,
                    std::time::Duration::from_secs(3600),
                    2,
                )
                .await
                .expect("acquire the lapsed lease")
                .expect("the lapsed lease is free");
            assert!(lease.token() >= 2, "a newer holder");
            taken.fetch_add(1, Ordering::SeqCst);
            let result = job.await;
            ended.fetch_add(1, Ordering::SeqCst);
            result
        })
    }
}

/// A background `pr.refresh` run keeps its job lease's write guard: a run
/// whose lease another process took writes no PR state (`LeaseLost`) and
/// records no result.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_background_pr_refresh_that_lost_its_job_lease_writes_nothing() {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;
    let Some(pool) = pool().await else { return };
    let tenant = tenant("pr-refresh-job-lost");
    let store_a = open(&pool, &tenant, "process-a").await;
    let other = open(&pool, &tenant, "process-b").await;
    let ws = seed_workspace(&store_a).await;
    // The PR is merged, so a run that writes changes the workspace's link.
    let forge = Arc::new(StubForge {
        merged_linked: true,
        ..StubForge::default()
    });
    let before = store_a.get_workspace(&ws).await.unwrap();
    let a = Services::new_isolated(store_a.clone()).with_source_control(forge.clone());
    let (taken, ended) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    let limits = JobLimits {
        caps: intent_services::jobs::JobCaps::all(2),
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(50),
        stop_grace: Duration::from_secs(5),
    };
    let runner = a
        .spawn_job_runner(
            vec![Arc::new(PrRefreshAfterLosingTheLease {
                pool: pool.clone(),
                tenant: tenant.clone(),
                other: other.clone(),
                taken: Arc::clone(&taken),
                ended: Arc::clone(&ended),
            })],
            limits,
        )
        .unwrap();
    let until = |what: &'static str, n: &Arc<AtomicU32>| {
        let n = Arc::clone(n);
        async move {
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(30)),
                async {
                    while n.load(Ordering::SeqCst) == 0 {
                        // timing-guard: poll interval while waiting for the runner
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                },
            )
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
        }
    };
    until("the run to lose its lease", &taken).await;
    until("the run to end", &ended).await;
    assert!(
        !forge.seen_get_pr.lock().unwrap().is_empty(),
        "the run read the PR"
    );
    let now = other.get_workspace(&ws).await.unwrap();
    // A run that kept its lease unlinks the merged PR 42 here (pr_number
    // None) and bumps updated_at; the lost run must leave both as seeded.
    assert_eq!(
        now.pr_number,
        Some(42),
        "a run that lost its job lease writes no PR state"
    );
    assert_eq!(now.updated_at, before.updated_at, "nothing landed late");
    let status = other
        .job_status(PR_REFRESH_JOB, ws.as_str())
        .await
        .unwrap()
        .expect("the row stays");
    assert!(!status.finished, "the lost run records no result");
    runner.abort();
}

/// Runs the `pr.monitor` job after another process took its job lease:
/// Wraps `PrMonitorPollJob` to signal once its run finishes.
struct PrMonitorNotifyOnEnd {
    ended: Arc<std::sync::atomic::AtomicU32>,
}

impl JobHandler for PrMonitorNotifyOnEnd {
    fn spec(&self) -> JobSpec {
        PrMonitorPollJob.spec()
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        use std::sync::atomic::Ordering;
        let ended = Arc::clone(&self.ended);
        let job = PrMonitorPollJob.run(ctx);
        Box::pin(async move {
            let result = job.await;
            ended.fetch_add(1, Ordering::SeqCst);
            result
        })
    }
}

/// A background `pr.monitor` run keeps its job lease's write guard: a run
/// whose lease another process took mid-fetch writes no monitor state
/// (`LeaseLost`) and records no result.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_background_pr_monitor_that_lost_its_job_lease_writes_nothing() {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;
    let Some(pool) = pool().await else { return };
    let tenant = tenant("pr-monitor-job-lost");
    let store_a = open(&pool, &tenant, "process-a").await;
    let other = open(&pool, &tenant, "process-b").await;
    let ws = seed_workspace(&store_a).await;
    let owner = AgentId("owner-lost".into());
    let now = intent_core::now_iso();
    store_a
        .insert_agent_session(&AgentSession {
            id: owner.clone(),
            workspace_id: ws.clone(),
            name: "Owner".into(),
            name_explicitly_set: true,
            status: AgentStatus::Active,
            created_at: now.clone(),
            updated_at: now,
            ..AgentSession::default()
        })
        .await
        .expect("seed the owner");
    let (monitor, _) = Services::new_isolated(store_a.clone())
        .with_source_control(Arc::new(StubForge::default()))
        .pr_monitor_register(&ws, &owner, "o", "r", 42)
        .await
        .expect("register monitor");
    // Age `last_polled_at` past the poll interval so the run fetches the PR
    // rather than debouncing on the registration poll.
    sqlx::query(
        "UPDATE pr_monitor SET last_polled_at = '2020-01-01T00:00:00Z' \
         WHERE tenant_id = $1 AND monitor_id = $2",
    )
    .bind(&tenant)
    .bind(&monitor.monitor_id.0)
    .execute(&pool)
    .await
    .expect("age monitor last_polled_at");
    let key = intent_store::legacy_github_pr_monitor_job_key("o", "r", 42);
    store_a.wake_job(PR_MONITOR_JOB, &key).await.unwrap();
    let before = store_a.get_pr_monitor(&monitor.monitor_id).await.unwrap();

    // The PR is merged, so a run that writes would complete the monitor.
    let park = Arc::new(GetPrPark::default());
    let forge = Arc::new(StubForge {
        get_pr_park: Some(Arc::clone(&park)),
        merged_linked: true,
        ..StubForge::default()
    });
    let a = Services::new_isolated(store_a.clone()).with_source_control(forge.clone());
    let ended = Arc::new(AtomicU32::new(0));
    let limits = JobLimits {
        caps: intent_services::jobs::JobCaps::all(2),
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(50),
        stop_grace: Duration::from_secs(5),
    };
    let runner = a
        .spawn_job_runner(
            vec![Arc::new(PrMonitorNotifyOnEnd {
                ended: Arc::clone(&ended),
            })],
            limits,
        )
        .unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(30)),
        park.pause.wait_reached(),
    )
    .await
    .expect("the run reaches the forge read");
    // Lapse the run's job lease while it is parked in the forge read and let
    // another process acquire it before the fetch returns.
    sqlx::query(
        "UPDATE lease SET expires_at = clock_timestamp() - interval '1 second' \
         WHERE tenant_id = $1 AND scope = 'job.pr.monitor' AND lease_key = $2",
    )
    .bind(&tenant)
    .bind(&key)
    .execute(&pool)
    .await
    .expect("lapse the run's job lease");
    let lease = other
        .acquire_job_lease(PR_MONITOR_JOB, &key, Duration::from_secs(3600), 2)
        .await
        .expect("acquire the lapsed lease")
        .expect("the lapsed lease is free");
    assert!(lease.token() >= 2, "a newer holder");
    park.pause.release();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(30)),
        async {
            while ended.load(Ordering::SeqCst) == 0 {
                // timing-guard: poll interval while waiting for the runner
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("the run ends");
    assert!(
        !forge.seen_get_pr.lock().unwrap().is_empty(),
        "the run read the PR"
    );
    let after = other.get_pr_monitor(&monitor.monitor_id).await.unwrap();
    assert_eq!(
        after.state,
        intent_core::PrMonitorState::Active,
        "a run that lost its job lease does not complete the monitor"
    );
    assert_eq!(after.updated_at, before.updated_at, "nothing landed late");
    let status = other
        .job_status(PR_MONITOR_JOB, &key)
        .await
        .unwrap()
        .expect("the row stays");
    assert!(!status.finished, "the lost run records no result");
    runner.abort();
}

/// Wrapper around [`EventSubscriptionCatchUpJob`] that takes its own job lease
/// via the [`LeaseLoss`](intent_store::LeaseLoss) test seam before delegating
/// to the real handler, then signals completion.
struct CatchUpLoseLeaseFirst {
    ended: Arc<std::sync::atomic::AtomicU32>,
}

impl JobHandler for CatchUpLoseLeaseFirst {
    fn spec(&self) -> JobSpec {
        EventSubscriptionCatchUpJob.spec()
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let ended = Arc::clone(&self.ended);
        Box::pin(async move {
            let loss = ctx.lease_loss();
            loss.take().await.expect("take job lease");
            let res = EventSubscriptionCatchUpJob.run(ctx).await;
            ended.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            res
        })
    }
}

/// A background `event-subscription.catch-up` run keeps its job lease's write
/// guard: a run whose lease another process took before its guarded writes
/// writes neither the catch-up wake nor `delivered_seq` (`LeaseLost`) and
/// records no result.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_background_subscription_catch_up_that_lost_its_job_lease_writes_nothing() {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    let Some(pool) = pool().await else { return };
    let tenant = tenant("sub-catchup-job-lost");
    let store_a = open(&pool, &tenant, "process-a").await;
    let other = open(&pool, &tenant, "process-b").await;
    let ws = seed_workspace(&store_a).await;
    let subscriber = AgentId("sub-lost".into());
    let now = intent_core::now_iso();
    store_a
        .insert_agent_session(&AgentSession {
            id: subscriber.clone(),
            workspace_id: ws.clone(),
            name: "Sub".into(),
            name_explicitly_set: true,
            status: AgentStatus::Idle,
            created_at: now.clone(),
            updated_at: now.clone(),
            ..AgentSession::default()
        })
        .await
        .expect("seed subscriber");
    store_a
        .upsert_event_subscription(&intent_store::PersistedEventSubscription {
            id: "sub-lease-lost".into(),
            workspace_id: ws.clone(),
            subscriber_agent_id: subscriber.clone(),
            event_types: vec!["note:*".into()],
            exclude_self: true,
            batch_window_ms: 500,
            created_at: now,
            delivered_seq: 0,
        })
        .await
        .expect("seed subscription");
    store_a
        .insert_events(&[intent_store::NewEvent {
            workspace_id: ws.clone(),
            event_type: "note:created".into(),
            actor: intent_core::EventActor {
                actor_type: intent_core::ActorType::Agent,
                id: Some("other-agent".into()),
                ..intent_core::EventActor::default()
            },
            timestamp: intent_core::now_iso(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: serde_json::json!({ "ok": true }),
        }])
        .await
        .expect("seed durable event");
    let to_seq = store_a.max_event_seq().await.unwrap();
    let payload = serde_json::json!({ "fromSeq": 0, "toSeq": to_seq }).to_string();
    store_a
        .ensure_keyed_job(
            EVENT_SUBSCRIPTION_CATCH_UP_JOB,
            "sub-lease-lost",
            Duration::ZERO,
            None,
            Some(&payload),
        )
        .await
        .expect("seed catch-up job");

    let a = Services::new_isolated(store_a.clone());
    let ended = Arc::new(AtomicU32::new(0));
    let limits = JobLimits {
        caps: intent_services::jobs::JobCaps::all(4),
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(50),
        stop_grace: Duration::from_secs(5),
    };
    let runner = a
        .spawn_job_runner(
            vec![Arc::new(CatchUpLoseLeaseFirst {
                ended: Arc::clone(&ended),
            })],
            limits,
        )
        .unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(30)),
        async {
            while ended.load(Ordering::SeqCst) == 0 {
                // timing-guard: poll interval while waiting for the runner
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("the run ends");
    runner.abort();

    assert!(
        other
            .get_agent_messages(&subscriber, None)
            .await
            .unwrap()
            .is_empty(),
        "a run that lost its job lease must not write a catch-up wake"
    );
    assert_eq!(
        other
            .get_event_subscription("sub-lease-lost")
            .await
            .unwrap()
            .unwrap()
            .delivered_seq,
        0,
        "a run that lost its job lease must not advance delivered_seq"
    );
    let status = other
        .job_status(EVENT_SUBSCRIPTION_CATCH_UP_JOB, "sub-lease-lost")
        .await
        .unwrap()
        .expect("the row stays");
    assert!(!status.finished, "the lost run records no result");
}

/// Kill the owner after a durable event is stored (inside the subscription's
/// batch window) and before delivery: the next owner restores the subscription,
/// seeds `event-subscription.catch-up`, and delivers the missed event once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscription_catches_up_once_on_owner_takeover() {
    use std::time::Duration;

    struct Open;
    impl intent_app::tenant::Admission for Open {
        fn allowed(&self) -> bool {
            true
        }
    }

    let Some(pool) = pool().await else { return };
    let tenant = tenant("sub-catchup-takeover");
    let store_a = open(&pool, &tenant, "owner-a").await;
    let ws = seed_workspace(&store_a).await;
    let subscriber = AgentId("sub-takeover".into());
    let now = intent_core::now_iso();
    store_a
        .insert_agent_session(&AgentSession {
            id: subscriber.clone(),
            workspace_id: ws.clone(),
            name: "Sub".into(),
            name_explicitly_set: true,
            status: AgentStatus::Idle,
            created_at: now.clone(),
            updated_at: now.clone(),
            ..AgentSession::default()
        })
        .await
        .expect("seed subscriber");

    // Owner A persists a subscription with a long batch window and stores a
    // matching event, then dies before live delivery runs.
    let bus_a = intent_services::events::EventBus::new(store_a.clone());
    let svc_a = Services::new_isolated(store_a.clone()).with_event_bus(bus_a.clone());
    store_a
        .upsert_event_subscription(&intent_store::PersistedEventSubscription {
            id: "sub-takeover-1".into(),
            workspace_id: ws.clone(),
            subscriber_agent_id: subscriber.clone(),
            event_types: vec!["note:*".into()],
            exclude_self: true,
            batch_window_ms: 60_000,
            created_at: now,
            delivered_seq: store_a.max_event_seq().await.unwrap(),
        })
        .await
        .expect("persist subscription");
    assert_eq!(
        svc_a.heal_event_subscriptions_on_startup().await.unwrap(),
        1
    );
    bus_a
        .publish(&intent_store::NewEvent {
            workspace_id: ws.clone(),
            event_type: "note:created".into(),
            actor: intent_core::EventActor {
                actor_type: intent_core::ActorType::Agent,
                id: Some("other-agent".into()),
                ..intent_core::EventActor::default()
            },
            timestamp: intent_core::now_iso(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: serde_json::json!({ "from": "owner-a" }),
        })
        .await
        .expect("publish durable event on owner A");
    let to_seq = store_a.max_event_seq().await.unwrap();
    // Kill owner A before its 60s batch window flushes.
    drop(svc_a);
    drop(bus_a);
    drop(store_a);

    // Owner B takes over: restore registries, seed startup jobs, run job runner.
    let store_b = open(&pool, &tenant, "owner-b").await;
    let bus_b = intent_services::events::EventBus::new(store_b.clone());
    let svc_b = Services::new_isolated(store_b.clone()).with_event_bus(bus_b);
    intent_app::tenant::restore_registries(&svc_b, &Open).await;
    intent_app::tenant::seed_startup_jobs(&svc_b, &Open).await;
    let limits = JobLimits {
        caps: intent_services::jobs::JobCaps::all(4),
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(50),
        stop_grace: Duration::from_secs(5),
    };
    let runner = svc_b
        .spawn_job_runner(vec![Arc::new(EventSubscriptionCatchUpJob)], limits)
        .unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(30)),
        async {
            loop {
                if store_b
                    .job_status(EVENT_SUBSCRIPTION_CATCH_UP_JOB, "sub-takeover-1")
                    .await
                    .unwrap()
                    .is_none()
                {
                    break;
                }
                // timing-guard: poll interval while waiting for the runner
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("owner B finishes catch-up job");
    runner.abort();

    let msgs = store_b.get_agent_messages(&subscriber, None).await.unwrap();
    assert_eq!(msgs.len(), 1, "owner B delivers the missed event once");
    assert_eq!(
        msgs[0].id,
        format!("event-sub-wake:sub-takeover-1:{to_seq}")
    );
    assert_eq!(
        store_b
            .get_event_subscription("sub-takeover-1")
            .await
            .unwrap()
            .unwrap()
            .delivered_seq,
        to_seq
    );
}

/// Slice 4b: persisting or clearing a PR monitor's queued-wake record runs
/// under the `pr.monitor` job lease's write guard on Postgres; firing the
/// lease via the [`LeaseLoss`](intent_store::LeaseLoss) seam fences both
/// writes with `Error::LeaseLost` and leaves the row untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pr_monitor_queued_wake_writes_are_fenced_on_lease_loss() {
    use std::time::Duration;

    use intent_core::{PrMonitor, PrMonitorId, PrMonitorState};
    use intent_store::LeaseKeeper;

    let Some(pool) = pool().await else { return };
    let tenant = tenant("pr-monitor-qw-lease");
    let store = open(&pool, &tenant, "owner-a").await;
    let ws = seed_workspace(&store).await;
    let agent = AgentId("agent-qw-fence".into());
    let now = intent_core::now_iso();
    store
        .insert_agent_session(&AgentSession {
            id: agent.clone(),
            workspace_id: ws.clone(),
            name: "QW".into(),
            name_explicitly_set: true,
            status: AgentStatus::Idle,
            created_at: now.clone(),
            updated_at: now.clone(),
            ..AgentSession::default()
        })
        .await
        .expect("seed agent");
    let monitor = PrMonitor {
        monitor_id: PrMonitorId("pm-qw-fence".into()),
        workspace_id: ws.clone(),
        agent_id: agent.clone(),
        repo_owner: "o".into(),
        repo_name: "r".into(),
        pr_number: 42,
        state: PrMonitorState::Active,
        last_snapshot: None,
        baseline_snapshot: None,
        pending_changes: Vec::new(),
        pending_since: None,
        last_change_at: None,
        last_polled_at: None,
        last_error: None,
        created_at: now.clone(),
        updated_at: now.clone(),
    };
    assert!(store.insert_pr_monitor(&monitor).await.unwrap());

    let lease = store
        .acquire_job_lease(
            "pr.monitor",
            "github:https://github.com/o/r#42",
            Duration::from_secs(60),
            u32::MAX,
        )
        .await
        .unwrap()
        .expect("acquire job lease");
    let keeper = LeaseKeeper::keep(store.clone(), lease);
    let loss = keeper.loss_for_tests(&store);

    // While the lease is held, setting the queued-wake record succeeds.
    assert!(keeper
        .guard_writes(store.set_pr_monitor_queued_wake(
            &monitor.monitor_id,
            &now,
            "msg-before-loss",
            Some(r#"{"head":"a"}"#),
        ))
        .await
        .unwrap());

    // Take the lease via LeaseLoss: both set and clear must be fenced.
    loss.take().await.expect("take job lease");
    let set_err = keeper
        .guard_writes(store.set_pr_monitor_queued_wake(
            &monitor.monitor_id,
            &now,
            "msg-after-loss",
            Some(r#"{"head":"b"}"#),
        ))
        .await
        .unwrap_err();
    assert!(
        matches!(set_err, intent_core::Error::LeaseLost(_)),
        "set_pr_monitor_queued_wake must fail with LeaseLost, got: {set_err:?}"
    );
    let clear_err = keeper
        .guard_writes(store.clear_pr_monitor_queued_wake(&monitor.monitor_id))
        .await
        .unwrap_err();
    assert!(
        matches!(clear_err, intent_core::Error::LeaseLost(_)),
        "clear_pr_monitor_queued_wake must fail with LeaseLost, got: {clear_err:?}"
    );

    // Row still holds the pre-loss record untouched.
    let rec = store
        .get_pr_monitor_queued_wake(&monitor.monitor_id)
        .await
        .unwrap()
        .expect("pre-loss record preserved");
    assert_eq!(rec.message_id, "msg-before-loss");
    drop(keeper);
}

/// Slice 4b `DoD`: an `agent:idle` trigger written on process A pulls the
/// `pr.refresh` job row due in Postgres, and process B's runner acts on it
/// after takeover; a queued-wake record persisted on process A is still
/// readable on process B (and `agent_queue_done` blocks replacing a done
/// entry).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_trigger_and_queued_wake_survive_owner_takeover() {
    use std::time::Duration;

    use intent_core::{PrMonitor, PrMonitorId, PrMonitorState};
    use intent_store::PR_REFRESH_JOB_KIND;

    let Some(pool) = pool().await else { return };
    let tenant = tenant("idle-trigger-takeover");
    let store_a = open(&pool, &tenant, "owner-a").await;
    let ws = seed_workspace(&store_a).await;
    let agent = AgentId("agent-idle-takeover".into());
    let now = intent_core::now_iso();
    store_a
        .insert_agent_session(&AgentSession {
            id: agent.clone(),
            workspace_id: ws.clone(),
            name: "Worker".into(),
            name_explicitly_set: true,
            status: AgentStatus::Idle,
            created_at: now.clone(),
            updated_at: now.clone(),
            ..AgentSession::default()
        })
        .await
        .expect("seed agent");

    // Seed a `pr.refresh` row due an hour out (finished 10 minutes ago).
    let hour = Duration::from_secs(3600);
    store_a
        .ensure_keyed_job(
            PR_REFRESH_JOB_KIND,
            ws.as_str(),
            hour,
            Some(intent_store::PR_REFRESH_JOB_PERIOD),
            None,
        )
        .await
        .unwrap();
    let lease = store_a
        .acquire_job_lease(PR_REFRESH_JOB_KIND, ws.as_str(), hour, u32::MAX)
        .await
        .unwrap()
        .expect("acquire pr.refresh lease");
    store_a.start_job(&lease, hour).await.unwrap().unwrap();
    store_a
        .finish_job(&lease, intent_store::JobResult::Done { next: Some(hour) })
        .await
        .unwrap();
    store_a.release_lease(lease).await.unwrap();
    store_a
        .age_job(PR_REFRESH_JOB_KIND, ws.as_str(), Duration::from_secs(600))
        .await
        .unwrap();
    assert!(
        !store_a
            .job_status(PR_REFRESH_JOB_KIND, ws.as_str())
            .await
            .unwrap()
            .unwrap()
            .due_in
            .is_zero(),
        "not due before owner A publishes agent:idle"
    );

    // Persist a PR monitor + queued-wake record on owner A.
    let monitor = PrMonitor {
        monitor_id: PrMonitorId("pm-takeover-qw".into()),
        workspace_id: ws.clone(),
        agent_id: agent.clone(),
        repo_owner: "o".into(),
        repo_name: "r".into(),
        pr_number: 99,
        state: PrMonitorState::Active,
        last_snapshot: None,
        baseline_snapshot: None,
        pending_changes: Vec::new(),
        pending_since: None,
        last_change_at: None,
        last_polled_at: None,
        last_error: None,
        created_at: now.clone(),
        updated_at: now.clone(),
    };
    assert!(store_a.insert_pr_monitor(&monitor).await.unwrap());
    assert!(store_a
        .set_pr_monitor_queued_wake(&monitor.monitor_id, &now, "wake-from-a", Some(r#"{"a":1}"#))
        .await
        .unwrap());

    // Owner A publishes `agent:idle` through the direct trigger choke point
    // (no idle PR refresh loop), then dies before any runner executes it.
    let bus_a = intent_services::events::EventBus::new(store_a.clone());
    let svc_a = Services::new_isolated(store_a.clone()).with_event_bus(bus_a.clone());
    svc_a.publish_agent_idle_for_test(&ws, &agent).await;
    drop(svc_a);
    drop(bus_a);
    drop(store_a);

    // Owner B takes over and sees the due `pr.refresh` row and the persisted
    // queued-wake record; its runner executes the due `pr.refresh` job.
    let store_b = open(&pool, &tenant, "owner-b").await;
    assert!(
        store_b
            .job_status(PR_REFRESH_JOB_KIND, ws.as_str())
            .await
            .unwrap()
            .unwrap()
            .due_in
            .is_zero(),
        "owner B sees the pr.refresh row pulled due by owner A"
    );
    let rec = store_b
        .get_pr_monitor_queued_wake(&monitor.monitor_id)
        .await
        .unwrap()
        .expect("owner B sees the queued-wake record persisted by owner A");
    assert_eq!(rec.message_id, "wake-from-a");
    assert_eq!(rec.baseline.as_deref(), Some(r#"{"a":1}"#));
    assert!(!store_b
        .is_agent_queue_entry_done("wake-from-a")
        .await
        .unwrap());

    // Marking `wake-from-a` done in Postgres `agent_queue_done` is observed
    // by `is_agent_queue_entry_done`.
    sqlx::query(
        "INSERT INTO agent_queue_done (tenant_id, id, agent_id, done_at) \
         VALUES ($1, 'wake-from-a', $2, now())",
    )
    .bind(&tenant)
    .bind(&agent.0)
    .execute(&pool)
    .await
    .unwrap();
    assert!(store_b
        .is_agent_queue_entry_done("wake-from-a")
        .await
        .unwrap());

    let svc_b = Services::new_isolated(store_b.clone());
    let limits = JobLimits {
        caps: intent_services::jobs::JobCaps::all(4),
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(50),
        stop_grace: Duration::from_secs(5),
    };
    let runner = svc_b
        .spawn_job_runner(
            vec![Arc::new(intent_services::pr_refresh_job::PrRefreshJob)],
            limits,
        )
        .expect("owner B runs jobs");
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(15)),
        async {
            loop {
                if store_b
                    .job_status(PR_REFRESH_JOB_KIND, ws.as_str())
                    .await
                    .unwrap()
                    .is_some_and(|s| s.finished && !s.due_in.is_zero())
                {
                    break;
                }
                // timing-guard: poll interval while waiting for owner B's runner
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("owner B's runner acted on owner A's idle trigger");
    runner.abort();
}

/// Slice 4c: `remove_keyed_job_members` runs under the `git.auto-commit` job
/// lease's write guard on Postgres; losing the lease via the
/// [`LeaseLoss`](intent_store::LeaseLoss) seam fences the write with
/// `Error::LeaseLost` and leaves the unhandled members intact for the new
/// owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_commit_remove_members_is_fenced_on_lease_loss() {
    use std::time::Duration;

    use intent_services::auto_commit::AUTO_COMMIT_JOB;
    use intent_store::LeaseKeeper;

    let Some(pool) = pool().await else { return };
    let tenant = tenant("auto-commit-lease");
    let store = open(&pool, &tenant, "owner-a").await;
    let ws = seed_workspace(&store).await;

    for agent in ["agent-1", "agent-2"] {
        store
            .ensure_keyed_job_add_member(AUTO_COMMIT_JOB, ws.as_str(), agent)
            .await
            .unwrap();
    }

    let lease = store
        .acquire_job_lease(
            AUTO_COMMIT_JOB,
            ws.as_str(),
            Duration::from_secs(60),
            u32::MAX,
        )
        .await
        .unwrap()
        .expect("acquire git.auto-commit lease");
    let run = store
        .start_job(&lease, Duration::from_secs(3600))
        .await
        .unwrap()
        .expect("start git.auto-commit job");
    let initial: Vec<String> =
        serde_json::from_str(run.payload.as_deref().expect("payload")).unwrap();
    assert_eq!(initial, vec!["agent-1", "agent-2"]);

    let keeper = LeaseKeeper::keep(store.clone(), lease);
    let loss = keeper.loss_for_tests(&store);

    // While the lease is held, removing the first handled member succeeds.
    assert!(keeper
        .guard_writes(store.remove_keyed_job_members(AUTO_COMMIT_JOB, ws.as_str(), &["agent-1"]))
        .await
        .unwrap());

    // Lose the lease via LeaseLoss: removing the second member must be fenced.
    let taken = loss.take().await.expect("take git.auto-commit lease");
    let err = keeper
        .guard_writes(store.remove_keyed_job_members(AUTO_COMMIT_JOB, ws.as_str(), &["agent-2"]))
        .await
        .unwrap_err();
    assert!(
        matches!(err, intent_core::Error::LeaseLost(_)),
        "remove_keyed_job_members must fail with LeaseLost, got: {err:?}"
    );

    // Age the row past the unfinished-run backoff so the new lease holder can
    // start it immediately and verify `["agent-2"]` is still intact.
    store
        .age_job(AUTO_COMMIT_JOB, ws.as_str(), Duration::from_secs(3600))
        .await
        .unwrap();
    let run2 = store
        .start_job(&taken, Duration::from_secs(3600))
        .await
        .unwrap()
        .expect("new owner starts git.auto-commit");
    let remaining: Vec<String> =
        serde_json::from_str(run2.payload.as_deref().expect("payload")).unwrap();
    assert_eq!(remaining, vec!["agent-2"]);

    store.release_lease(taken).await.unwrap();
    drop(keeper);
}

/// Slice 4e: graceful shutdown after `set_interrupted_resolution("resumed")`
/// commits and before continuation delivery must not strand the Postgres
/// `interrupted_agent` row in `resolution = 'resumed'`. Even though the job
/// runner cancels its wait on `settings_tasks.closed()` and releases the job
/// lease immediately, the `spawn_draining` task finishes under the tenant
/// lease, resets the row to `pending`, leaves the `agent.resume` job row
/// scheduled, and the next owner resumes the agent exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_resume_shutdown_after_claim_restores_pending_for_takeover() {
    use std::sync::Arc;
    use std::time::Duration;

    use intent_core::{AgentId, AgentSession, AgentStatus};
    use intent_services::agent_resume_job::AGENT_RESUME_JOB;
    use intent_services::{CompletionClassifyPark, EventBus, Services};

    let Some(pool) = pool().await else { return };
    let tenant = tenant("agent-resume-shutdown");
    let store_a = open(&pool, &tenant, "owner-a").await;
    let ws = seed_workspace(&store_a).await;

    let agent_id = AgentId::new();
    let now = intent_core::now_iso();
    store_a
        .insert_agent_session(&AgentSession {
            id: agent_id.clone(),
            workspace_id: ws.clone(),
            name: "Shutdown mid-claim".into(),
            provider: Some("mock".into()),
            status: AgentStatus::RuntimeIdle,
            created_at: now.clone(),
            updated_at: now.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    store_a
        .insert_interrupted_agent(&agent_id, &ws, "active", &now)
        .await
        .unwrap();

    // Attach an AgentManager so `send_message` honors `reject_on_shutdown: true`
    // once `manager.begin_shutdown()` is called during graceful shutdown.
    let bus_a = EventBus::new(store_a.clone());
    let park = CompletionClassifyPark::new("pg agent.resume post-claim park");
    let svc_a = Services::new_isolated(store_a.clone())
        .with_event_bus(bus_a.clone())
        .with_interrupted_resume_park_for_test(Arc::clone(&park));
    let dir_a = tempfile::tempdir().unwrap();
    let mgr_a = intent_app::agents::start_agent_manager(
        &svc_a,
        &bus_a,
        intent_app::agents::AgentManagerSetup {
            data_dir: dir_a.path(),
            chief_cwd_root: dir_a.path().join("chief"),
            process_cap: 4,
            policy_override: None,
        },
    );

    assert_eq!(svc_a.seed_startup_agent_resume_jobs().await.unwrap(), 1);
    let runner_a = svc_a
        .spawn_agent_resume_job_runner_for_test()
        .expect("owner A runner");

    // Wait until `set_interrupted_resolution("resumed")` has committed on
    // Postgres and the resume is parked before `send_message`.
    park.wait_reached().await;
    assert!(
        store_a
            .get_interrupted_agent(&agent_id)
            .await
            .unwrap()
            .is_none(),
        "interrupted_agent row is claimed (`resumed`) before shutdown"
    );

    // Begin graceful shutdown: `begin_settings_shutdown()` closes
    // `settings_tasks`, causing `runner_a` to cancel `run_agent_resume_job`
    // and release its job lease immediately while the `spawn_draining` task
    // is still parked. `mgr_a.begin_shutdown()` makes `send_message` reject
    // with `reject_on_shutdown: true`.
    svc_a.begin_settings_shutdown();
    mgr_a.begin_shutdown();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        runner_a,
    )
    .await
    .expect("runner A exits promptly on shutdown")
    .unwrap();

    // Release the park and drain `settings_tasks` (before releasing the tenant
    // lease, as `ServedTenant::drain` does).
    park.release();
    svc_a.shutdown_settings().await;
    mgr_a.shutdown().await;

    // On Postgres, `reset_interrupted_resolution` must have succeeded (not
    // failed with `LeaseLost`), restoring the row to `pending`, and the
    // `agent.resume` job row must remain scheduled for the next owner.
    assert!(
        store_a
            .get_interrupted_agent(&agent_id)
            .await
            .unwrap()
            .is_some(),
        "interrupted_agent must be restored to pending, never stranded as resumed"
    );
    assert!(
        store_a
            .job_rows_exist(AGENT_RESUME_JOB, &[agent_id.0.as_str()])
            .await
            .unwrap()
            .contains(&agent_id.0),
        "agent.resume job row must remain scheduled for takeover"
    );

    // Owner B takes over on Postgres and resumes the agent exactly once.
    let store_b = open(&pool, &tenant, "owner-b").await;
    store_b
        .age_job(AGENT_RESUME_JOB, &agent_id.0, Duration::from_secs(3600))
        .await
        .unwrap();
    let svc_b = Services::new_isolated(store_b.clone());
    let runner_b = svc_b
        .spawn_agent_resume_job_runner_for_test()
        .expect("owner B runner");
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                if store_b
                    .job_rows_exist(AGENT_RESUME_JOB, &[agent_id.0.as_str()])
                    .await
                    .unwrap()
                    .is_empty()
                {
                    return;
                }
                // timing-guard: poll Postgres until owner B finishes the takeover resume
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("owner B completes the takeover resume");
    runner_b.abort();
    let _ = runner_b.await;

    assert!(store_b
        .get_interrupted_agent(&agent_id)
        .await
        .unwrap()
        .is_none());
    let msgs = store_b
        .get_agent_session_with_transcript(&agent_id)
        .await
        .unwrap()
        .messages;
    assert_eq!(
        msgs.iter()
            .filter(|m| m
                .metadata
                .as_ref()
                .is_some_and(|v| v["type"] == "resume_continuation"))
            .count(),
        1,
        "takeover resumes the agent exactly once after mid-claim shutdown"
    );
}
