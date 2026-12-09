//! The shared forge-call budget on both backends (`forge_budget_repo.rs`):
//! a token bucket every handle of a tenant draws from, its refill, the
//! rate-limit pause with its compare-and-set lift, and the one-probe-per-
//! interval claim.
//!
//! The parity tests run on `SQLite` and on Postgres (decoy, then subject).

use std::time::{Duration, Instant};

use intent_store::{Error, ForgeBudgetPolicy, ForgeGrant, ForgeProbe, ForgeWaitingTake, Store};
use intent_store::{FORGE_BUDGET_MAX_PAUSE, FORGE_PROBE_MAX_RESET};

use crate::harness::{parity_test, TestDb};

const KEY: &str = "github:https://api.github.com";

/// One token a second, twenty at most, no list takes.
fn policy() -> ForgeBudgetPolicy {
    ForgeBudgetPolicy {
        rate_per_hour: 3600,
        capacity: 20,
        share_percent: 50,
        probe_fresh_for: Duration::from_secs(300),
        hold_min_cost: u64::MAX,
        hold_ttl: Duration::from_secs(360),
    }
}

/// Ten tokens a second, twenty at most; a take of 5 or more is a list
/// take whose mark outlives its reported wait by 100 ms.
fn list_policy() -> ForgeBudgetPolicy {
    ForgeBudgetPolicy {
        rate_per_hour: 36_000,
        hold_min_cost: 5,
        hold_ttl: Duration::from_millis(100),
        ..policy()
    }
}

/// Takes `cost` until a take is denied; returns the grants.
async fn take_until_denied(store: &Store, cost: u64, policy: &ForgeBudgetPolicy) -> u64 {
    let mut granted = 0;
    while let ForgeGrant::Granted { .. } = store.take_forge_budget(KEY, cost, policy).await.unwrap()
    {
        granted += 1;
        assert!(granted <= 1000, "the bucket never empties");
    }
    granted
}

/// A second handle of the same tenant: another leak-trapped Postgres
/// handle, a clone on `SQLite` (one process per database file).
async fn second_handle(store: &Store, tenant: &str, db: Option<&TestDb>) -> Store {
    match db {
        Some(db) => crate::harness::open_trapped(db, tenant).await,
        None => store.clone(),
    }
}

async fn drain(store: &Store, policy: &ForgeBudgetPolicy) -> u64 {
    let mut granted = 0;
    while let ForgeGrant::Granted { .. } = store.take_forge_budget(KEY, 1, policy).await.unwrap() {
        granted += 1;
        assert!(granted <= 1000, "the bucket never empties");
    }
    granted
}

// Two handles draw from one bucket: together they get the capacity plus
// what refilled meanwhile, never a bucket each.
parity_test!(the_budget_is_shared_across_handles, |store, tenant, db| {
    let other = second_handle(&store, tenant, db).await;
    let policy = policy();
    let started = Instant::now();
    let mut granted = 0_u64;
    let mut denied = [false, false];
    let handles = [&store, &other];
    let mut turn = 0;
    while !(denied[0] && denied[1]) {
        let n = turn % 2;
        turn += 1;
        match handles[n].take_forge_budget(KEY, 1, &policy).await.unwrap() {
            ForgeGrant::Granted { .. } => {
                granted += 1;
                denied = [false, false];
            }
            ForgeGrant::Wait(wait) => {
                assert!(
                    wait <= Duration::from_secs(1),
                    "one token a second: {wait:?}"
                );
                denied[n] = true;
            }
            ForgeGrant::Paused(_) => panic!("no pause was opened"),
        }
        assert!(turn < 1000, "the shared bucket never empties");
    }
    let refilled = started.elapsed().as_secs() + 1;
    assert!(
        granted >= policy.capacity,
        "a new bucket is full: {granted} granted"
    );
    assert!(
        granted <= policy.capacity + refilled,
        "{granted} granted is over the capacity plus {refilled} s of refill"
    );
    let status = other
        .forge_budget_status(KEY)
        .await
        .unwrap()
        .expect("a row");
    assert!(status.tokens < 1.0, "both handles see the drained row");
});

// An empty bucket refills at the policy rate.
parity_test!(an_empty_bucket_refills_at_its_rate, |store| {
    // 1 token per 100 s so wall-clock jitter during the drain cannot refill a
    // token on its own; elapsed database-clock time is advanced via the store's
    // refill-clock seam instead of sleeping.
    let slow = ForgeBudgetPolicy {
        rate_per_hour: 36,
        capacity: 5,
        ..policy()
    };
    assert_eq!(drain(&store, &slow).await, 5);
    let ForgeGrant::Wait(wait) = store.take_forge_budget(KEY, 2, &slow).await.unwrap() else {
        panic!("an empty bucket makes the take wait");
    };
    assert!(
        wait <= Duration::from_secs(200) && wait > Duration::from_secs(100),
        "one token per 100 s: {wait:?}"
    );
    // One token's worth of elapsed time still makes a take of 2 wait.
    store
        .rewind_forge_budget_refill(KEY, Duration::from_secs(100))
        .await
        .unwrap();
    let ForgeGrant::Wait(half_wait) = store.take_forge_budget(KEY, 2, &slow).await.unwrap() else {
        panic!("one refilled token is still short of two");
    };
    assert!(
        half_wait <= Duration::from_secs(100),
        "one token left to refill: {half_wait:?}"
    );
    // Another 101 s completes the second token (1 s margin against float rounding
    // when zero wall-clock milliseconds elapse between calls) and grants the take.
    store
        .rewind_forge_budget_refill(KEY, Duration::from_secs(101))
        .await
        .unwrap();
    assert!(
        matches!(
            store.take_forge_budget(KEY, 2, &slow).await.unwrap(),
            ForgeGrant::Granted { .. }
        ),
        "tokens refilled after the wait"
    );
});

// A settle refunds what a run did not use, and charges an overrun.
parity_test!(a_settle_refunds_or_charges_the_difference, |store| {
    let policy = policy();
    let ForgeGrant::Granted { tokens } = store.take_forge_budget(KEY, 10, &policy).await.unwrap()
    else {
        panic!("a new bucket grants");
    };
    store
        .settle_forge_budget(KEY, 10, 3, &policy)
        .await
        .unwrap();
    let after = store
        .forge_budget_status(KEY)
        .await
        .unwrap()
        .unwrap()
        .tokens;
    assert!(
        (after - (tokens + 7.0)).abs() < 1e-6,
        "7 unused tokens come back: {tokens} -> {after}"
    );
    store
        .settle_forge_budget(KEY, 0, 1000, &policy)
        .await
        .unwrap();
    let floor = store
        .forge_budget_status(KEY)
        .await
        .unwrap()
        .unwrap()
        .tokens;
    assert!(
        (floor + 20.0).abs() < 1e-6,
        "an overrun floors at -capacity: {floor}"
    );
    assert!(matches!(
        store.take_forge_budget(KEY, 1, &policy).await.unwrap(),
        ForgeGrant::Wait(_)
    ));
});

// A pause opened by one process stops the other, an extension never moves
// it earlier, and only the deadline the lifter saw is lifted.
parity_test!(
    a_pause_closes_the_bucket_for_every_handle,
    |store, tenant, db| {
        let other = second_handle(&store, tenant, db).await;
        let policy = policy();
        let opened = store
            .pause_forge_budget(KEY, Duration::from_secs(60), true)
            .await
            .unwrap();
        assert!(opened.opened && !opened.extended);
        let ForgeGrant::Paused(left) = other.take_forge_budget(KEY, 1, &policy).await.unwrap()
        else {
            panic!("the other handle is paused too");
        };
        assert!(left <= Duration::from_secs(60) && left >= Duration::from_secs(30));
        let shorter = other
            .pause_forge_budget(KEY, Duration::from_secs(10), true)
            .await
            .unwrap();
        assert!(!shorter.opened && !shorter.extended);
        assert_eq!(
            shorter.paused_until_ms, opened.paused_until_ms,
            "never earlier"
        );
        let status = other.forge_budget_status(KEY).await.unwrap().unwrap();
        assert_eq!(status.paused_until_ms, Some(opened.paused_until_ms));
        assert!(status.pause_early_lift);
        assert!(status.paused_for().is_some());
        let longer = other
            .pause_forge_budget(KEY, Duration::from_secs(90), true)
            .await
            .unwrap();
        assert!(longer.extended);
        assert!(
            !store
                .lift_forge_budget_pause(KEY, opened.paused_until_ms)
                .await
                .unwrap(),
            "the pause moved since that read"
        );
        assert!(store
            .lift_forge_budget_pause(KEY, longer.paused_until_ms)
            .await
            .unwrap());
        assert!(matches!(
            other.take_forge_budget(KEY, 1, &policy).await.unwrap(),
            ForgeGrant::Granted { .. }
        ));
        let status = other.forge_budget_status(KEY).await.unwrap().unwrap();
        assert_eq!(status.paused_until_ms, None);
        // Contradictory evidence: no early lift for that window.
        let strict = store
            .pause_forge_budget(KEY, Duration::from_secs(60), false)
            .await
            .unwrap();
        assert!(!other
            .lift_forge_budget_pause(KEY, strict.paused_until_ms)
            .await
            .unwrap());
    }
);

// One handle claims the probe per interval; its result reaches every
// handle and lowers the refill rate.
parity_test!(one_probe_per_interval_is_shared, |store, tenant, db| {
    let other = second_handle(&store, tenant, db).await;
    let interval = Duration::from_secs(60);
    let policy = policy();
    assert!(store.claim_forge_probe(KEY, interval).await.unwrap());
    assert!(!other.claim_forge_probe(KEY, interval).await.unwrap());
    let claimed = other.forge_budget_status(KEY).await.unwrap().unwrap();
    assert!(
        claimed.probe_claimed_at_ms.is_some(),
        "every handle sees the claim"
    );
    assert_eq!(claimed.probed_at_ms, None, "no result recorded yet");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let probe = ForgeProbe {
        remaining: Some(0),
        limit: Some(5000),
        reset_at: Some(now + 120),
    };
    store
        .record_forge_probe(KEY, &probe, &policy)
        .await
        .unwrap();
    let status = other.forge_budget_status(KEY).await.unwrap().unwrap();
    assert_eq!(status.probe, probe);
    assert!(!other.claim_forge_probe(KEY, interval).await.unwrap());
    drain(&other, &policy).await;
    let ForgeGrant::Wait(wait) = other.take_forge_budget(KEY, 1, &policy).await.unwrap() else {
        panic!("an exhausted quota makes the take wait");
    };
    assert!(
        wait >= Duration::from_secs(60),
        "no refill until the probed reset: {wait:?}"
    );
});

parity_test!(a_budget_refuses_bad_arguments, |store| {
    let policy = policy();
    assert!(matches!(
        store.take_forge_budget("", 1, &policy).await,
        Err(Error::InvalidParams(_))
    ));
    for bad in [
        ForgeBudgetPolicy {
            capacity: 0,
            ..policy
        },
        ForgeBudgetPolicy {
            rate_per_hour: 0,
            ..policy
        },
        ForgeBudgetPolicy {
            share_percent: 101,
            ..policy
        },
        ForgeBudgetPolicy {
            hold_min_cost: 0,
            ..policy
        },
    ] {
        assert!(matches!(
            store.take_forge_budget(KEY, 1, &bad).await,
            Err(Error::InvalidParams(_))
        ));
    }
    assert_eq!(store.forge_budget_status(KEY).await.unwrap(), None);
});

// Two handles' first writes to a new key at once: both land, so a pause
// opened beside a take is kept and the two takes share one full bucket.
parity_test!(concurrent_first_writes_both_land, |store, tenant, db| {
    let other = second_handle(&store, tenant, db).await;
    let policy = policy();
    for n in 0..5 {
        let key = format!("github:https://race-{n}.example");
        let (paused, taken) = tokio::join!(
            store.pause_forge_budget(&key, Duration::from_secs(60), true),
            other.take_forge_budget(&key, 15, &policy),
        );
        assert!(paused.unwrap().opened);
        taken.unwrap();
        assert!(
            store
                .forge_budget_status(&key)
                .await
                .unwrap()
                .unwrap()
                .paused_until_ms
                .is_some(),
            "the pause survives the concurrent first take"
        );
        let key = format!("github:https://share-{n}.example");
        let (a, b) = tokio::join!(
            store.take_forge_budget(&key, 15, &policy),
            other.take_forge_budget(&key, 15, &policy),
        );
        let granted = [a.unwrap(), b.unwrap()]
            .iter()
            .filter(|g| matches!(g, ForgeGrant::Granted { .. }))
            .count();
        assert_eq!(granted, 1, "one bucket of 20 serves one take of 15");
    }
});

// Nonsense times from a forge are cut on both backends instead of failing
// on Postgres's timestamp range.
parity_test!(nonsense_resets_and_pauses_are_cut, |store| {
    let policy = policy();
    let probe = ForgeProbe {
        remaining: Some(10),
        limit: Some(u64::MAX),
        reset_at: Some(u64::MAX),
    };
    store
        .record_forge_probe(KEY, &probe, &policy)
        .await
        .unwrap();
    let status = store.forge_budget_status(KEY).await.unwrap().unwrap();
    let reset_ms = i64::try_from(status.probe.reset_at.unwrap()).unwrap() * 1000;
    let max_ms = i64::try_from(FORGE_PROBE_MAX_RESET.as_millis()).unwrap();
    assert!(reset_ms <= status.now_ms + max_ms, "the reset is cut");
    assert_eq!(
        status.probe.limit, None,
        "a limit over i64 reads as unknown"
    );
    let change = store
        .pause_forge_budget(KEY, Duration::MAX, true)
        .await
        .unwrap();
    let left = store
        .forge_budget_status(KEY)
        .await
        .unwrap()
        .unwrap()
        .paused_for()
        .unwrap();
    assert!(left <= FORGE_BUDGET_MAX_PAUSE && change.opened);
});

/// A request handle never writes the budget: forge budget writes are owner
/// work. It still reads.
#[tokio::test]
async fn a_request_handle_writes_no_budget() {
    let Some(db) = crate::harness::test_db(false).await else {
        return;
    };
    let owner = crate::harness::open_as_process(&db, "budget", "process-a").await;
    let policy = policy();
    owner.take_forge_budget(KEY, 1, &policy).await.unwrap();
    let request = Store::open_postgres_request_as_process(
        db.app.clone(),
        intent_store::postgres::TenantId::new("budget").unwrap(),
        intent_store::postgres::PostgresOptions::default(),
        "process-r",
        intent_store::OrchestratorOnly::for_tests(),
    )
    .await
    .unwrap();
    assert!(matches!(
        request.take_forge_budget(KEY, 1, &policy).await,
        Err(Error::NotOwner(_))
    ));
    assert!(matches!(
        request
            .pause_forge_budget(KEY, Duration::from_secs(60), true)
            .await,
        Err(Error::NotOwner(_))
    ));
    assert!(matches!(
        request
            .claim_forge_probe(KEY, Duration::from_secs(60))
            .await,
        Err(Error::NotOwner(_))
    ));
    assert!(request.forge_budget_status(KEY).await.unwrap().is_some());
}

/// Tenants with the same forge key keep separate buckets and pauses.
#[tokio::test]
async fn tenants_keep_separate_budgets() {
    let Some(db) = crate::harness::test_db(false).await else {
        return;
    };
    let a = crate::harness::open(&db, "budget-a").await;
    let b = crate::harness::open(&db, "budget-b").await;
    let policy = policy();
    a.pause_forge_budget(KEY, Duration::from_secs(60), true)
        .await
        .unwrap();
    assert_eq!(
        drain(&b, &policy).await,
        policy.capacity,
        "b has its own full bucket"
    );
    assert!(matches!(
        a.take_forge_budget(KEY, 1, &policy).await.unwrap(),
        ForgeGrant::Paused(_)
    ));
    assert_eq!(
        b.forge_budget_status(KEY)
            .await
            .unwrap()
            .unwrap()
            .paused_until_ms,
        None,
        "a's pause stays a's"
    );
}

/// An active legacy-writer GitHub monitor (the rows the pause annotates) in
/// a fresh workspace.
async fn seed_monitor(store: &Store, tenant: &str) -> intent_core::PrMonitorId {
    use intent_core::{
        AgentId, AgentSession, PrMonitor, PrMonitorId, PrMonitorState, RepositoryProvider,
        RepositoryResourceKind, RepositoryTarget, ReviewTarget, Workspace, WorkspaceId,
    };
    const T0: &str = "2026-01-01T00:00:00.000Z";
    store
        .insert_workspace(&Workspace {
            id: WorkspaceId("ws-budget".into()),
            title: format!("{tenant} budget"),
            branch: "main".into(),
            created_at: T0.into(),
            updated_at: T0.into(),
            ..Default::default()
        })
        .await
        .unwrap();
    store
        .insert_agent_session(&AgentSession {
            id: AgentId("agent-budget".into()),
            workspace_id: WorkspaceId("ws-budget".into()),
            name: format!("agent of {tenant}"),
            created_at: T0.into(),
            updated_at: T0.into(),
            ..AgentSession::default()
        })
        .await
        .unwrap();
    let id = PrMonitorId("m-budget".into());
    let monitor = PrMonitor {
        monitor_id: id.clone(),
        workspace_id: WorkspaceId("ws-budget".into()),
        agent_id: AgentId("agent-budget".into()),
        repo_owner: "Org".into(),
        repo_name: "Repo".into(),
        pr_number: 8,
        state: PrMonitorState::Active,
        last_snapshot: None,
        baseline_snapshot: None,
        pending_changes: Vec::new(),
        pending_since: None,
        last_change_at: None,
        last_polled_at: None,
        last_error: None,
        created_at: T0.into(),
        updated_at: T0.into(),
    };
    let target = ReviewTarget {
        repository: RepositoryTarget {
            provider: RepositoryProvider::Github,
            instance_base_url: "https://github.com".into(),
            project_path: "Org/Repo".into(),
        },
        kind: RepositoryResourceKind::PullRequest,
        number: 8,
    };
    assert!(store
        .insert_qualified_pr_monitor(
            &monitor,
            &target,
            intent_store::MonitorTargetProvenance::LegacyGithubWriter,
        )
        .await
        .unwrap());
    id
}

async fn monitor_error(store: &Store, id: &intent_core::PrMonitorId) -> Option<String> {
    store.get_pr_monitor(id).await.unwrap().last_error
}

fn annotation(until_ms: i64) -> String {
    intent_store::pr_monitor_pause_error(Some(&intent_store::forge_pause_deadline_rfc3339(
        until_ms,
    )))
}

// A pause stamps its deadline on the PR monitors and a lift clears it in
// the same write, so the rows follow the budget row across processes: a
// lift that read an older deadline neither lifts nor strips the newer,
// shorter pause another handle opened since (intent-hq/intentd#1945).
parity_test!(
    a_pause_and_its_lift_annotate_the_monitors_in_one_write,
    |store, tenant, db| {
        let monitor = seed_monitor(&store, tenant).await;
        let other = second_handle(&store, tenant, db).await;
        let long = store
            .pause_forge_budget(KEY, Duration::from_secs(600), true)
            .await
            .unwrap();
        assert!(long.opened);
        assert_eq!(
            monitor_error(&store, &monitor).await,
            Some(annotation(long.paused_until_ms)),
            "the pause is stamped with its deadline"
        );
        assert!(other
            .lift_forge_budget_pause(KEY, long.paused_until_ms)
            .await
            .unwrap());
        assert_eq!(
            monitor_error(&store, &monitor).await,
            None,
            "the lift cleared it"
        );
        let short = other
            .pause_forge_budget(KEY, Duration::from_secs(120), true)
            .await
            .unwrap();
        assert!(short.opened && short.paused_until_ms < long.paused_until_ms);
        assert!(
            !store
                .lift_forge_budget_pause(KEY, long.paused_until_ms)
                .await
                .unwrap(),
            "a late lift of the old deadline is refused"
        );
        assert_eq!(
            monitor_error(&store, &monitor).await,
            Some(annotation(short.paused_until_ms)),
            "and keeps the newer pause's stamp"
        );
        assert_eq!(
            store
                .reconcile_pr_monitor_pauses_with_forge(KEY)
                .await
                .unwrap(),
            Some(short.paused_until_ms),
            "a reconcile keeps a pause in force"
        );
        assert_eq!(
            monitor_error(&store, &monitor).await,
            Some(annotation(short.paused_until_ms))
        );
        // A monitor write that read the lifted, later deadline before the
        // shorter replacement pause opened.
        store
            .annotate_active_pr_monitors_pause(&annotation(long.paused_until_ms))
            .await
            .unwrap();
        assert_eq!(
            monitor_error(&store, &monitor).await,
            Some(annotation(long.paused_until_ms))
        );
        other
            .reconcile_pr_monitor_pauses_with_forge(KEY)
            .await
            .unwrap();
        assert_eq!(
            monitor_error(&store, &monitor).await,
            Some(annotation(short.paused_until_ms)),
            "a reconcile replaces a stale later deadline with the one in force"
        );
        let extended = store
            .pause_forge_budget(KEY, Duration::from_secs(300), true)
            .await
            .unwrap();
        assert!(extended.extended);
        assert_eq!(
            monitor_error(&store, &monitor).await,
            Some(annotation(extended.paused_until_ms)),
            "an extension re-stamps"
        );
        assert!(store
            .lift_forge_budget_pause(KEY, extended.paused_until_ms)
            .await
            .unwrap());
        // A stale stamp from before a restart, with no pause in force.
        store
            .annotate_active_pr_monitors_pause(&annotation(extended.paused_until_ms))
            .await
            .unwrap();
        assert_eq!(
            other
                .reconcile_pr_monitor_pauses_with_forge(KEY)
                .await
                .unwrap(),
            None
        );
        assert_eq!(monitor_error(&store, &monitor).await, None);
        // Another forge's pause does not touch the GitHub monitors.
        assert!(
            store
                .pause_forge_budget("gitlab:https://gitlab.com", Duration::from_secs(60), true)
                .await
                .unwrap()
                .opened
        );
        assert_eq!(monitor_error(&store, &monitor).await, None);
    }
);

// A denied list take marks the row on every handle: smaller takes leave its
// cost in the bucket, so the list is served once the bucket refills to it,
// and the grant clears the mark.
parity_test!(
    a_denied_list_holds_smaller_takes_until_it_is_served,
    |store, tenant, db| {
        let other = second_handle(&store, tenant, db).await;
        // The mark outlives the sleep below.
        let policy = ForgeBudgetPolicy {
            hold_ttl: Duration::from_secs(60),
            ..list_policy()
        };
        take_until_denied(&store, 1, &crate::forge_budget::policy()).await;
        let ForgeGrant::Wait(_) = store.take_forge_budget(KEY, 5, &policy).await.unwrap() else {
            panic!("an empty bucket makes the list wait");
        };
        let status = other
            .forge_budget_status(KEY)
            .await
            .unwrap()
            .expect("a row");
        let Some(ForgeWaitingTake {
            cost: 5,
            since_ms,
            until_ms,
        }) = status.waiting
        else {
            panic!(
                "the other handle sees the list's mark: {:?}",
                status.waiting
            );
        };
        assert!(since_ms <= status.now_ms && until_ms > status.now_ms);
        // timing-guard: the refill is earned by elapsed database-clock time, the thing under test
        tokio::time::sleep(Duration::from_millis(700)).await;
        take_until_denied(&other, 1, &policy).await;
        let status = store
            .forge_budget_status(KEY)
            .await
            .unwrap()
            .expect("a row");
        assert!(
            status.tokens >= 5.0 - 1e-9,
            "small takes left the list's cost: {}",
            status.tokens
        );
        assert!(
            matches!(
                store.take_forge_budget(KEY, 5, &policy).await.unwrap(),
                ForgeGrant::Granted { .. }
            ),
            "the list is served"
        );
        let status = other
            .forge_budget_status(KEY)
            .await
            .unwrap()
            .expect("a row");
        assert_eq!(status.waiting, None, "a served list clears its mark");
    }
);

// A list whose waiter stopped retrying holds smaller takes back only until
// its mark expires; after that they drain the bucket below its cost.
parity_test!(an_abandoned_list_mark_expires, |store| {
    let policy = list_policy();
    take_until_denied(&store, 1, &crate::forge_budget::policy()).await;
    let ForgeGrant::Wait(wait) = store.take_forge_budget(KEY, 5, &policy).await.unwrap() else {
        panic!("an empty bucket makes the list wait");
    };
    // timing-guard: the mark expires by elapsed database-clock time, the thing under test
    tokio::time::sleep(wait + policy.hold_ttl + Duration::from_millis(200)).await;
    let status = store
        .forge_budget_status(KEY)
        .await
        .unwrap()
        .expect("a row");
    assert_eq!(status.waiting, None, "the mark expired");
    take_until_denied(&store, 1, &crate::forge_budget::policy()).await;
    let status = store
        .forge_budget_status(KEY)
        .await
        .unwrap()
        .expect("a row");
    assert!(
        status.tokens < 4.0,
        "small takes drained below the list's cost: {}",
        status.tokens
    );
});
