//! The shared forge-call budget on both backends (`forge_budget_repo.rs`):
//! a token bucket every handle of a tenant draws from, its refill, the
//! rate-limit pause with its compare-and-set lift, and the one-probe-per-
//! interval claim.
//!
//! The parity tests run on `SQLite` and on Postgres (decoy, then subject).

use std::time::{Duration, Instant};

use intent_store::{Error, ForgeBudgetPolicy, ForgeGrant, ForgeProbe, Store};

use crate::harness::{parity_test, TestDb};

const KEY: &str = "github:https://api.github.com";

/// One token a second, twenty at most.
fn policy() -> ForgeBudgetPolicy {
    ForgeBudgetPolicy {
        rate_per_hour: 3600,
        capacity: 20,
        share_percent: 50,
        probe_fresh_for: Duration::from_secs(300),
    }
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
    let fast = ForgeBudgetPolicy {
        rate_per_hour: 36_000,
        capacity: 5,
        ..policy()
    };
    assert_eq!(drain(&store, &fast).await, 5);
    let ForgeGrant::Wait(wait) = store.take_forge_budget(KEY, 2, &fast).await.unwrap() else {
        panic!("an empty bucket makes the take wait");
    };
    assert!(wait <= Duration::from_millis(200), "ten a second: {wait:?}");
    // timing-guard: the refill is earned by elapsed database-clock time, the thing under test
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        matches!(
            store.take_forge_budget(KEY, 2, &fast).await.unwrap(),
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
    assert!(store.claim_forge_probe(KEY, interval).await.unwrap());
    assert!(!other.claim_forge_probe(KEY, interval).await.unwrap());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let probe = ForgeProbe {
        remaining: Some(0),
        limit: Some(5000),
        reset_at: Some(now + 120),
    };
    store.record_forge_probe(KEY, &probe).await.unwrap();
    let status = other.forge_budget_status(KEY).await.unwrap().unwrap();
    assert_eq!(status.probe, probe);
    assert!(!other.claim_forge_probe(KEY, interval).await.unwrap());
    let policy = policy();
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
    ] {
        assert!(matches!(
            store.take_forge_budget(KEY, 1, &bad).await,
            Err(Error::InvalidParams(_))
        ));
    }
    assert_eq!(store.forge_budget_status(KEY).await.unwrap(), None);
});
