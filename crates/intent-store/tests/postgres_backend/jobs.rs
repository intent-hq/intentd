//! Jobs on both backends (`job_repo.rs`): a job row per (kind, key), taken
//! under a job lease that a per-tenant cap limits, started and finished by
//! writes that guard the lease.
//!
//! The parity tests run on `SQLite` and on Postgres (decoy, then subject).
//! The Postgres-only tests at the end open two store handles as two
//! processes, so only the database orders them.

use std::sync::Arc;
use std::time::Duration;

use intent_store::{
    job_retry_delay, Error, JobResult, JobSeed, JobState, Store, JOB_LEASE_SCOPE_PREFIX,
};
use tokio::sync::Barrier;

use crate::harness::{parity_test, TestDb};

const TTL: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(3600);
/// Slack for the time between a store call and the read that checks it.
const SLACK: Duration = Duration::from_secs(30);
/// A retry time short enough to wait out, long enough that a loaded runner
/// still reads the job before it passes.
const RETRY: Duration = Duration::from_secs(2);
/// A lease TTL to let lapse, long enough for the writes made under it.
const SHORT_TTL: Duration = Duration::from_secs(1);
/// How far past a retry time or a TTL a test waits.
const PAST: Duration = Duration::from_millis(500);

fn periodic(kind: &str, first_delay: Duration) -> JobSeed<'_> {
    JobSeed {
        kind,
        key: "",
        period: Some(HOUR),
        first_delay,
        payload: None,
    }
}

fn one_shot<'a>(kind: &'a str, key: &'a str, payload: &'a str) -> JobSeed<'a> {
    JobSeed {
        kind,
        key,
        period: None,
        first_delay: Duration::ZERO,
        payload: Some(payload),
    }
}

/// `actual` is within `SLACK` below `expected` (a due time read a moment
/// after it was set).
#[track_caller]
fn assert_about(actual: Duration, expected: Duration, what: &str) {
    assert!(
        actual <= expected && actual + SLACK >= expected,
        "{what}: {actual:?} is not about {expected:?}"
    );
}

/// Every kind these tests seed: what a runner with a handler for each
/// would list.
const KINDS: &[&str] = &[
    "store.event-retention",
    "store.idempotency-reap",
    "store.nothing",
    "test.a",
    "test.b",
    "test.c",
    "test.missing",
    "test.once",
    "test.req",
    "test.shape",
];

async fn due_kinds(store: &Store) -> Vec<String> {
    store
        .due_jobs(KINDS, 16)
        .await
        .unwrap()
        .into_iter()
        .map(|j| j.kind)
        .collect()
}

parity_test!(
    ensure_job_seeds_once_and_due_jobs_lists_only_due_rows,
    |store| {
        store
            .ensure_job(&periodic("store.event-retention", Duration::ZERO))
            .await
            .unwrap();
        store
            .ensure_job(&periodic("store.idempotency-reap", HOUR))
            .await
            .unwrap();
        assert_eq!(due_kinds(&store).await, ["store.event-retention"]);
        let later = store
            .next_job_due_in(KINDS)
            .await
            .unwrap()
            .expect("a scheduled job");
        assert_eq!(later, Duration::ZERO, "one job is overdue");

        // A restart ensures the same jobs again: the row keeps its due time and
        // attempt, so the cadence survives; only the period follows the spec.
        store
            .ensure_job(&JobSeed {
                period: Some(HOUR * 2),
                ..periodic("store.idempotency-reap", Duration::ZERO)
            })
            .await
            .unwrap();
        let reap = store
            .job_status("store.idempotency-reap", "")
            .await
            .unwrap()
            .expect("seeded");
        assert_eq!(reap.period, Some(HOUR * 2));
        assert_about(reap.due_in, HOUR, "an existing row keeps its due time");
        assert_eq!(reap.attempt, 0);
        assert_eq!(reap.state, JobState::Scheduled);
        assert_eq!(reap.last_token, None);
        assert_eq!(due_kinds(&store).await, ["store.event-retention"]);
        assert!(store
            .job_status("store.nothing", "")
            .await
            .unwrap()
            .is_none());

        assert!(matches!(
            store
                .ensure_job(&JobSeed {
                    kind: "",
                    ..periodic("x", Duration::ZERO)
                })
                .await,
            Err(Error::InvalidParams(_))
        ));
        assert!(matches!(
            store
                .ensure_job(&JobSeed {
                    period: Some(Duration::ZERO),
                    ..periodic("x", Duration::ZERO)
                })
                .await,
            Err(Error::InvalidParams(_))
        ));
    }
);

parity_test!(a_run_moves_the_due_time_and_resets_the_attempt, |store| {
    let kind = "store.event-retention";
    store
        .ensure_job(&periodic(kind, Duration::ZERO))
        .await
        .unwrap();
    let lease = store
        .acquire_job_lease(kind, "", TTL, 2)
        .await
        .unwrap()
        .expect("free");
    assert_eq!(lease.scope(), format!("{JOB_LEASE_SCOPE_PREFIX}{kind}"));
    let run = store.start_job(&lease, HOUR).await.unwrap().expect("due");
    assert_eq!((run.kind.as_str(), run.key.as_str()), (kind, ""));
    assert_eq!(run.attempt, 1);
    assert_eq!(run.period, Some(HOUR));
    let started = store.job_status(kind, "").await.unwrap().unwrap();
    assert_eq!(started.attempt, 1);
    assert_eq!(started.last_token, Some(lease.token()));
    assert_about(
        started.due_in,
        HOUR,
        "a started run is due again at its retry time",
    );
    assert!(started.started && !started.finished);
    assert!(due_kinds(&store).await.is_empty(), "no longer due");
    assert!(
        store.start_job(&lease, HOUR).await.unwrap().is_none(),
        "a job started once is not due for a second start"
    );

    store
        .finish_job(
            &lease,
            JobResult::Done {
                next: Some(Duration::from_secs(600)),
            },
        )
        .await
        .unwrap();
    let done = store.job_status(kind, "").await.unwrap().unwrap();
    assert_eq!(done.attempt, 0);
    assert_eq!(done.last_error, None);
    assert!(done.finished);
    assert_about(
        done.due_in,
        Duration::from_secs(600),
        "the handler's next delay",
    );
    store.release_lease(lease).await.unwrap();

    // `next: None` falls back to the period.
    store
        .ensure_job(&periodic("store.idempotency-reap", Duration::ZERO))
        .await
        .unwrap();
    let lease = store
        .acquire_job_lease("store.idempotency-reap", "", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    store.start_job(&lease, HOUR).await.unwrap().unwrap();
    store
        .finish_job(&lease, JobResult::Done { next: None })
        .await
        .unwrap();
    let reap = store
        .job_status("store.idempotency-reap", "")
        .await
        .unwrap()
        .unwrap();
    assert_about(reap.due_in, HOUR, "the period");
    store.release_lease(lease).await.unwrap();
});

parity_test!(a_failure_backs_off_and_a_success_resets, |store| {
    let kind = "store.event-retention";
    store
        .ensure_job(&periodic(kind, Duration::ZERO))
        .await
        .unwrap();
    let lease = store
        .acquire_job_lease(kind, "", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    store
        .start_job(&lease, Duration::ZERO)
        .await
        .unwrap()
        .unwrap();
    let long_error = "x".repeat(10_000);
    store
        .finish_job(
            &lease,
            JobResult::Failed {
                error: long_error,
                retry_after: RETRY,
            },
        )
        .await
        .unwrap();
    let failed = store.job_status(kind, "").await.unwrap().unwrap();
    assert_eq!(failed.attempt, 1, "a failure keeps the attempt");
    let error = failed.last_error.expect("recorded");
    assert!(
        error.len() <= 2048,
        "the error is truncated to 2 KiB, got {}",
        error.len()
    );
    assert!(
        failed.due_in > Duration::ZERO && failed.due_in <= RETRY,
        "due at the retry time, got {:?}",
        failed.due_in
    );
    assert_eq!(failed.state, JobState::Scheduled);
    assert!(
        matches!(
            store
                .finish_job(
                    &lease,
                    JobResult::Dead {
                        error: "gave up".to_owned()
                    }
                )
                .await,
            Err(Error::InvalidParams(_))
        ),
        "a periodic job never goes dead"
    );
    store.release_lease(lease).await.unwrap();

    // The retry runs as the next attempt, and its success resets it.
    // timing-guard: the retry time must pass by the store clock (database clock on Postgres); nothing to observe before it
    tokio::time::sleep(RETRY + PAST).await;
    let lease = store
        .acquire_job_lease(kind, "", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    let run = store.start_job(&lease, HOUR).await.unwrap().unwrap();
    assert_eq!(run.attempt, 2);
    store
        .finish_job(&lease, JobResult::Done { next: None })
        .await
        .unwrap();
    let ok = store.job_status(kind, "").await.unwrap().unwrap();
    assert_eq!((ok.attempt, ok.last_error), (0, None));
    store.release_lease(lease).await.unwrap();
});

parity_test!(a_crash_counts_as_an_attempt, |store| {
    let kind = "store.event-retention";
    store
        .ensure_job(&periodic(kind, Duration::ZERO))
        .await
        .unwrap();
    let crashed = store
        .acquire_job_lease(kind, "", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    store.start_job(&crashed, RETRY).await.unwrap().unwrap();
    // The runner dies: no finish. Its lease is given up (or lapses).
    store.release_lease(crashed).await.unwrap();
    assert!(
        due_kinds(&store).await.is_empty(),
        "not before the retry time"
    );
    // timing-guard: the retry time must pass by the store clock (database clock on Postgres); nothing to observe before it
    tokio::time::sleep(RETRY + PAST).await;
    let due = store.due_jobs(KINDS, 16).await.unwrap();
    assert_eq!(due.len(), 1, "due again at the retry time");
    assert_eq!(due[0].attempt, 1);
    let lease = store
        .acquire_job_lease(kind, "", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    let run = store.start_job(&lease, HOUR).await.unwrap().unwrap();
    assert_eq!(run.attempt, 2, "the crash was attempt 1");
    store
        .finish_job(&lease, JobResult::Done { next: None })
        .await
        .unwrap();
    store.release_lease(lease).await.unwrap();
});

parity_test!(a_one_shot_job_is_deleted_or_dead, |store| {
    store
        .ensure_job(&one_shot("test.once", "a", "{\"n\":1}"))
        .await
        .unwrap();
    store
        .ensure_job(&one_shot("test.once", "b", "{\"n\":2}"))
        .await
        .unwrap();
    let a = store
        .acquire_job_lease("test.once", "a", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    let run = store.start_job(&a, HOUR).await.unwrap().unwrap();
    assert_eq!(run.period, None);
    assert_eq!(run.payload.as_deref(), Some("{\"n\":1}"));
    store
        .finish_job(&a, JobResult::Done { next: None })
        .await
        .unwrap();
    assert!(
        store.job_status("test.once", "a").await.unwrap().is_none(),
        "a one-shot job's row goes on success"
    );
    store.release_lease(a).await.unwrap();

    let b = store
        .acquire_job_lease("test.once", "b", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    store.start_job(&b, HOUR).await.unwrap().unwrap();
    store
        .finish_job(
            &b,
            JobResult::Dead {
                error: "bad payload".to_owned(),
            },
        )
        .await
        .unwrap();
    let dead = store.job_status("test.once", "b").await.unwrap().unwrap();
    assert_eq!(dead.state, JobState::Dead);
    assert_eq!(dead.last_error.as_deref(), Some("bad payload"));
    assert!(
        store.due_jobs(KINDS, 16).await.unwrap().is_empty(),
        "a dead job is never due"
    );
    assert_eq!(store.next_job_due_in(KINDS).await.unwrap(), None);
    store.release_lease(b).await.unwrap();
    // Ensuring it again leaves the dead row for diagnostics.
    store
        .ensure_job(&one_shot("test.once", "b", "{\"n\":3}"))
        .await
        .unwrap();
    assert_eq!(
        store
            .job_status("test.once", "b")
            .await
            .unwrap()
            .unwrap()
            .state,
        JobState::Dead
    );
});

/// Runs one-shot job (`test.once`, `key`) once and records it dead.
async fn kill_once(store: &Store, key: &str) {
    let lease = store
        .acquire_job_lease("test.once", key, TTL, 2)
        .await
        .unwrap()
        .unwrap();
    store.start_job(&lease, HOUR).await.unwrap().unwrap();
    store
        .finish_job(
            &lease,
            JobResult::Dead {
                error: "gave up".to_owned(),
            },
        )
        .await
        .unwrap();
    store.release_lease(lease).await.unwrap();
}

parity_test!(
    a_reviving_seed_schedules_a_dead_one_shot_job_again,
    |store| {
        let seed = one_shot("test.once", "r", "{}");
        assert!(
            !store.revive_dead_job(&seed).await.unwrap(),
            "no row: nothing to revive"
        );
        assert!(
            store.job_status("test.once", "r").await.unwrap().is_none(),
            "reviving creates no row"
        );

        store.ensure_job(&seed).await.unwrap();
        let lease = store
            .acquire_job_lease("test.once", "r", TTL, 2)
            .await
            .unwrap()
            .unwrap();
        store.start_job(&lease, HOUR).await.unwrap().unwrap();
        assert!(
            !store.revive_dead_job(&seed).await.unwrap(),
            "a scheduled row is not revived"
        );
        let pending = store.job_status("test.once", "r").await.unwrap().unwrap();
        assert_eq!(pending.state, JobState::Scheduled);
        assert_eq!(pending.attempt, 1, "a pending row keeps its attempts");
        assert_about(pending.due_in, HOUR, "a pending row keeps its due time");
        store
            .finish_job(
                &lease,
                JobResult::Dead {
                    error: "gave up".to_owned(),
                },
            )
            .await
            .unwrap();
        store.release_lease(lease).await.unwrap();

        assert!(store.revive_dead_job(&seed).await.unwrap());
        let revived = store.job_status("test.once", "r").await.unwrap().unwrap();
        assert_eq!(revived.state, JobState::Scheduled);
        assert_eq!(revived.attempt, 0, "a revived job gets its attempts again");
        assert_eq!(revived.due_in, Duration::ZERO, "due after the first delay");
        assert_eq!(
            revived.last_error.as_deref(),
            Some("gave up"),
            "the last error stays until the next run"
        );
        assert!(due_kinds(&store).await.contains(&"test.once".to_owned()));
        let lease = store
            .acquire_job_lease("test.once", "r", TTL, 2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            store
                .start_job(&lease, HOUR)
                .await
                .unwrap()
                .unwrap()
                .attempt,
            1,
            "the revived run is its first attempt"
        );
        store
            .finish_job(&lease, JobResult::Done { next: None })
            .await
            .unwrap();
        store.release_lease(lease).await.unwrap();
        assert!(store.job_status("test.once", "r").await.unwrap().is_none());

        // The first delay applies to a revive as to a new row.
        store
            .ensure_job(&one_shot("test.once", "s", "{}"))
            .await
            .unwrap();
        kill_once(&store, "s").await;
        let delayed = JobSeed {
            first_delay: HOUR,
            ..one_shot("test.once", "s", "{}")
        };
        assert!(store.revive_dead_job(&delayed).await.unwrap());
        assert_about(
            store
                .job_status("test.once", "s")
                .await
                .unwrap()
                .unwrap()
                .due_in,
            HOUR,
            "a revived job is due after its first delay",
        );

        store
            .ensure_job(&periodic("test.a", Duration::ZERO))
            .await
            .unwrap();
        assert!(
            !store
                .revive_dead_job(&periodic("test.a", Duration::ZERO))
                .await
                .unwrap(),
            "a periodic job is never dead"
        );
    }
);

parity_test!(the_tenant_cap_limits_live_job_leases, |store| {
    for kind in ["test.a", "test.b", "test.c"] {
        store
            .ensure_job(&periodic(kind, Duration::ZERO))
            .await
            .unwrap();
    }
    let a = store
        .acquire_job_lease("test.a", "", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    let b = store
        .acquire_job_lease("test.b", "", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    assert!(
        store
            .acquire_job_lease("test.c", "", TTL, 2)
            .await
            .unwrap()
            .is_none(),
        "two live job leases reach the cap"
    );
    assert!(
        store
            .acquire_job_lease("test.a", "", TTL, 8)
            .await
            .unwrap()
            .is_none(),
        "each (kind, key) is single-flight"
    );
    let other = store
        .acquire_lease("token-usage-scan", "", TTL)
        .await
        .unwrap()
        .expect("other leases do not count");
    store.release_lease(other).await.unwrap();
    store.release_lease(a).await.unwrap();
    let c = store
        .acquire_job_lease("test.c", "", TTL, 2)
        .await
        .unwrap()
        .expect("a released lease frees a slot");
    store.release_lease(b).await.unwrap();
    store.release_lease(c).await.unwrap();

    // A lapsed lease frees its slot too.
    let short = store
        .acquire_job_lease("test.a", "", Duration::from_millis(100), 1)
        .await
        .unwrap()
        .unwrap();
    // timing-guard: the lease TTL must lapse by the store clock; a lapse has no event
    tokio::time::sleep(Duration::from_millis(250)).await;
    let next = store
        .acquire_job_lease("test.b", "", TTL, 1)
        .await
        .unwrap()
        .expect("the lapsed lease no longer counts");
    store.release_lease(short).await.unwrap();
    store.release_lease(next).await.unwrap();

    assert!(matches!(
        store.acquire_job_lease("test.a", "", TTL, 0).await,
        Err(Error::InvalidParams(_))
    ));
    assert!(
        matches!(
            store.acquire_lease("job.test.a", "", TTL).await,
            Err(Error::InvalidParams(_))
        ),
        "job leases are taken only under the cap"
    );
});

parity_test!(a_lost_lease_records_nothing, |store| {
    let kind = "store.event-retention";
    store
        .ensure_job(&periodic(kind, Duration::ZERO))
        .await
        .unwrap();
    let stale = store
        .acquire_job_lease(kind, "", SHORT_TTL, 2)
        .await
        .unwrap()
        .unwrap();
    store
        .start_job(&stale, Duration::ZERO)
        .await
        .unwrap()
        .unwrap();
    // timing-guard: the lease TTL must lapse by the store clock; a lapse has no event
    tokio::time::sleep(SHORT_TTL + PAST).await;
    // The lease lapsed: the stale runner's result is refused before anyone
    // takes over, and after.
    assert!(matches!(
        store
            .finish_job(&stale, JobResult::Done { next: None })
            .await,
        Err(Error::LeaseLost(_))
    ));
    let fresh = store
        .acquire_job_lease(kind, "", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    assert!(fresh.token() > stale.token());
    let run = store.start_job(&fresh, HOUR).await.unwrap().unwrap();
    assert_eq!(run.attempt, 2);
    assert!(matches!(
        store
            .finish_job(&stale, JobResult::Done { next: None })
            .await,
        Err(Error::LeaseLost(_))
    ));
    assert!(matches!(
        store.start_job(&stale, HOUR).await,
        Err(Error::LeaseLost(_))
    ));
    store
        .finish_job(
            &fresh,
            JobResult::Done {
                next: Some(Duration::from_secs(120)),
            },
        )
        .await
        .unwrap();
    let status = store.job_status(kind, "").await.unwrap().unwrap();
    assert_eq!(status.last_token, Some(fresh.token()));
    assert_about(status.due_in, Duration::from_secs(120), "fresh's result");
    store.release_lease(stale).await.unwrap();
    store.release_lease(fresh).await.unwrap();
});

parity_test!(a_job_lease_needs_a_job_row_and_a_job_scope, |store| {
    let plain = store
        .acquire_lease("token-usage-scan", "", TTL)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            store.start_job(&plain, HOUR).await,
            Err(Error::InvalidParams(_))
        ),
        "only a job lease starts a job"
    );
    store.release_lease(plain).await.unwrap();
    let orphan = store
        .acquire_job_lease("test.missing", "", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    assert!(
        store.start_job(&orphan, HOUR).await.unwrap().is_none(),
        "no row: nothing to start"
    );
    store.release_lease(orphan).await.unwrap();
});

parity_test!(a_lapsed_job_lease_does_not_renew_past_the_cap, |store| {
    for kind in ["test.a", "test.b"] {
        store
            .ensure_job(&periodic(kind, Duration::ZERO))
            .await
            .unwrap();
    }
    let mut late = store
        .acquire_job_lease("test.a", "", SHORT_TTL, 1)
        .await
        .unwrap()
        .unwrap();
    // timing-guard: the lease TTL must lapse by the store clock; a lapse has no event
    tokio::time::sleep(SHORT_TTL + PAST).await;
    let other = store
        .acquire_job_lease("test.b", "", TTL, 1)
        .await
        .unwrap()
        .expect("the lapsed lease no longer counts");
    assert!(
        !store.renew_lease(&mut late, TTL).await.unwrap(),
        "a lapsed job lease stays lapsed, or the tenant would hold two at cap 1"
    );
    assert!(!store.lease_is_held(&late).await.unwrap());
    let mut kept = other;
    assert!(
        store.renew_lease(&mut kept, TTL).await.unwrap(),
        "a live job lease renews"
    );
    store.release_lease(late).await.unwrap();
    store.release_lease(kept).await.unwrap();
});

parity_test!(a_run_records_one_result, |store| {
    let kind = "store.event-retention";
    store
        .ensure_job(&periodic(kind, Duration::ZERO))
        .await
        .unwrap();
    let lease = store
        .acquire_job_lease(kind, "", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            store
                .finish_job(&lease, JobResult::Done { next: None })
                .await,
            Err(Error::InvalidParams(_))
        ),
        "nothing started under this lease"
    );
    store.start_job(&lease, HOUR).await.unwrap().unwrap();
    store
        .finish_job(
            &lease,
            JobResult::Done {
                next: Some(Duration::from_secs(600)),
            },
        )
        .await
        .unwrap();
    for again in [
        JobResult::Done { next: None },
        JobResult::Failed {
            error: "late".to_owned(),
            retry_after: Duration::ZERO,
        },
    ] {
        assert!(
            matches!(
                store.finish_job(&lease, again).await,
                Err(Error::InvalidParams(_))
            ),
            "a finished run records nothing more"
        );
    }
    let done = store.job_status(kind, "").await.unwrap().unwrap();
    assert_about(done.due_in, Duration::from_secs(600), "the first result");
    assert_eq!(done.last_error, None);
    store.release_lease(lease).await.unwrap();

    store
        .ensure_job(&one_shot("test.once", "d", "{}"))
        .await
        .unwrap();
    let d = store
        .acquire_job_lease("test.once", "d", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    store.start_job(&d, HOUR).await.unwrap().unwrap();
    store
        .finish_job(
            &d,
            JobResult::Dead {
                error: "gave up".to_owned(),
            },
        )
        .await
        .unwrap();
    for again in [
        JobResult::Done { next: None },
        JobResult::Failed {
            error: "late".to_owned(),
            retry_after: Duration::ZERO,
        },
        JobResult::Dead {
            error: "again".to_owned(),
        },
    ] {
        assert!(
            matches!(
                store.finish_job(&d, again).await,
                Err(Error::InvalidParams(_))
            ),
            "a dead job records nothing more"
        );
    }
    let dead = store.job_status("test.once", "d").await.unwrap().unwrap();
    assert_eq!(dead.state, JobState::Dead, "kept for diagnostics");
    assert_eq!(dead.last_error.as_deref(), Some("gave up"));
    store.release_lease(d).await.unwrap();
});

parity_test!(job_delays_are_bounded, |store| {
    let kind = "store.event-retention";
    let huge = Duration::MAX;
    for seed in [
        periodic(kind, huge),
        JobSeed {
            period: Some(huge),
            ..periodic(kind, Duration::ZERO)
        },
    ] {
        assert!(matches!(
            store.ensure_job(&seed).await,
            Err(Error::InvalidParams(_))
        ));
    }
    store
        .ensure_job(&periodic(kind, Duration::ZERO))
        .await
        .unwrap();
    let lease = store
        .acquire_job_lease(kind, "", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        store.start_job(&lease, huge).await,
        Err(Error::InvalidParams(_))
    ));
    store.start_job(&lease, HOUR).await.unwrap().unwrap();
    for result in [
        JobResult::Done { next: Some(huge) },
        JobResult::Failed {
            error: "e".to_owned(),
            retry_after: huge,
        },
    ] {
        assert!(matches!(
            store.finish_job(&lease, result).await,
            Err(Error::InvalidParams(_))
        ));
    }
    store
        .finish_job(&lease, JobResult::Done { next: None })
        .await
        .unwrap();
    assert!(store.job_status(kind, "").await.unwrap().is_some());
    store.release_lease(lease).await.unwrap();
});

parity_test!(a_job_keeps_its_one_shot_or_periodic_shape, |store| {
    store
        .ensure_job(&one_shot("test.shape", "a", "{}"))
        .await
        .unwrap();
    store
        .ensure_job(&JobSeed {
            key: "b",
            ..periodic("test.shape", Duration::ZERO)
        })
        .await
        .unwrap();
    assert!(
        matches!(
            store
                .ensure_job(&JobSeed {
                    key: "a",
                    ..periodic("test.shape", Duration::ZERO)
                })
                .await,
            Err(Error::InvalidParams(_))
        ),
        "a one-shot key does not become periodic"
    );
    assert!(
        matches!(
            store.ensure_job(&one_shot("test.shape", "b", "{}")).await,
            Err(Error::InvalidParams(_))
        ),
        "a periodic key does not become one-shot"
    );
    assert_eq!(
        store
            .job_status("test.shape", "a")
            .await
            .unwrap()
            .unwrap()
            .period,
        None
    );
    assert_eq!(
        store
            .job_status("test.shape", "b")
            .await
            .unwrap()
            .unwrap()
            .period,
        Some(HOUR)
    );
});

#[test]
fn the_retry_delay_doubles_from_30_s_up_to_its_cap() {
    let s = Duration::from_secs;
    assert_eq!(job_retry_delay(0, HOUR), s(30));
    assert_eq!(job_retry_delay(1, HOUR), s(30));
    assert_eq!(job_retry_delay(2, HOUR), s(60));
    assert_eq!(job_retry_delay(4, HOUR), s(240));
    assert_eq!(job_retry_delay(8, HOUR), HOUR);
    assert_eq!(job_retry_delay(80, HOUR), HOUR, "no overflow");
    assert_eq!(job_retry_delay(3, s(90)), s(90), "capped");
}

#[test]
fn the_retry_delay_doubles_from_a_custom_base() {
    let s = Duration::from_secs;
    assert_eq!(intent_store::job_retry_delay_from(s(1), 0, HOUR), s(1));
    assert_eq!(intent_store::job_retry_delay_from(s(1), 1, HOUR), s(1));
    assert_eq!(intent_store::job_retry_delay_from(s(1), 2, HOUR), s(2));
    assert_eq!(intent_store::job_retry_delay_from(s(1), 3, HOUR), s(4));
    assert_eq!(intent_store::job_retry_delay_from(s(1), 4, s(5)), s(5));
}

/// A store of `tenant` opened as if by another process named `process`.
async fn open_as_process(db: &TestDb, tenant: &str, process: &str) -> Store {
    Store::open_postgres_as_process(
        db.app.clone(),
        intent_store::postgres::TenantId::new(tenant).unwrap(),
        intent_store::postgres::PostgresOptions::default(),
        process,
        intent_store::OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open tenant store as another process")
}

/// Two processes race for the lease of one due job: exactly one takes it
/// and starts the job. Once that run finished and released the lease, each
/// process takes the lease in turn and finds the job no longer due, so the
/// work ran once. (A runner without the lease never reaches `start_job`;
/// `a_lost_lease_records_nothing` covers a runner that lost it.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_due_job_runs_once_across_two_handles() {
    let Some(db) = crate::harness::test_db(false).await else {
        return;
    };
    let a = open_as_process(&db, "jobs", "process-a").await;
    let b = open_as_process(&db, "jobs", "process-b").await;
    let kind = "store.event-retention";
    a.ensure_job(&periodic(kind, Duration::ZERO)).await.unwrap();
    b.ensure_job(&periodic(kind, Duration::ZERO)).await.unwrap();

    let start = Arc::new(Barrier::new(8));
    let racers: Vec<_> = (0..8)
        .map(|i| {
            let s = if i % 2 == 0 { a.clone() } else { b.clone() };
            let start = Arc::clone(&start);
            tokio::spawn(async move {
                start.wait().await;
                let lease = s.acquire_job_lease(kind, "", TTL, 2).await.unwrap()?;
                let run = s.start_job(&lease, HOUR).await.unwrap();
                Some((s, lease, run))
            })
        })
        .collect();
    let mut won = Vec::new();
    for racer in racers {
        won.extend(racer.await.unwrap());
    }
    assert_eq!(won.len(), 1, "one acquirer wins the job lease");
    let (holder, lease, run) = won.pop().unwrap();
    assert_eq!(run.expect("due").attempt, 1);
    holder
        .finish_job(&lease, JobResult::Done { next: None })
        .await
        .unwrap();
    let token = lease.token();
    holder.release_lease(lease).await.unwrap();

    for s in [&a, &b] {
        let late = s
            .acquire_job_lease(kind, "", TTL, 2)
            .await
            .unwrap()
            .expect("released");
        assert!(
            s.start_job(&late, HOUR).await.unwrap().is_none(),
            "a job another process just ran is no longer due"
        );
        s.release_lease(late).await.unwrap();
    }
    let status = a.job_status(kind, "").await.unwrap().unwrap();
    assert_eq!(status.last_token, Some(token), "one run wrote the row");
    assert_eq!(status.attempt, 0);
    assert_about(status.due_in, HOUR, "moved by the period");
}

/// The cap counts every process's live job leases under the tenant writer
/// lock, so racing acquirers on two handles never exceed it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tenant_cap_holds_across_handles() {
    const KINDS: [&str; 8] = [
        "test.k0", "test.k1", "test.k2", "test.k3", "test.k4", "test.k5", "test.k6", "test.k7",
    ];
    let Some(db) = crate::harness::test_db(false).await else {
        return;
    };
    let a = open_as_process(&db, "jobs", "process-a").await;
    let b = open_as_process(&db, "jobs", "process-b").await;
    let other_tenant = open_as_process(&db, "jobs-other", "process-b").await;
    let start = Arc::new(Barrier::new(KINDS.len()));
    let racers: Vec<_> = KINDS
        .iter()
        .enumerate()
        .map(|(i, kind)| {
            let s = if i % 2 == 0 { a.clone() } else { b.clone() };
            let start = Arc::clone(&start);
            tokio::spawn(async move {
                start.wait().await;
                s.acquire_job_lease(kind, "", TTL, 3)
                    .await
                    .unwrap()
                    .map(|l| (s, l))
            })
        })
        .collect();
    let mut held = Vec::new();
    for racer in racers {
        held.extend(racer.await.unwrap());
    }
    assert_eq!(held.len(), 3, "the cap holds across processes");
    assert!(
        other_tenant
            .acquire_job_lease("test.k0", "", TTL, 1)
            .await
            .unwrap()
            .is_some(),
        "another tenant has its own cap"
    );
    for kind in KINDS {
        assert!(
            a.acquire_job_lease(kind, "", TTL, 3)
                .await
                .unwrap()
                .is_none(),
            "{kind}: at the cap"
        );
    }
    let (s, lease) = held.pop().unwrap();
    s.release_lease(lease).await.unwrap();
    let mut got = Vec::new();
    for kind in KINDS {
        got.extend(b.acquire_job_lease(kind, "", TTL, 3).await.unwrap());
    }
    assert_eq!(
        got.len(),
        1,
        "a released slot is free to any process, and only one"
    );
}

/// A request handle never writes job rows: job writes are owner work.
#[tokio::test]
async fn a_request_handle_writes_no_job_row() {
    let Some(db) = crate::harness::test_db(false).await else {
        return;
    };
    let owner = open_as_process(&db, "jobs", "process-a").await;
    owner
        .ensure_job(&periodic("test.req", Duration::ZERO))
        .await
        .unwrap();
    let request = Store::open_postgres_request_as_process(
        db.app.clone(),
        intent_store::postgres::TenantId::new("jobs").unwrap(),
        intent_store::postgres::PostgresOptions::default(),
        "process-r",
        intent_store::OrchestratorOnly::for_tests(),
    )
    .await
    .unwrap();
    assert!(matches!(
        request
            .ensure_job(&periodic("test.req2", Duration::ZERO))
            .await,
        Err(Error::NotOwner(_))
    ));
    assert!(matches!(
        request.acquire_job_lease("test.req", "", TTL, 2).await,
        Err(Error::NotOwner(_))
    ));
    assert!(matches!(
        request
            .revive_dead_job(&one_shot("test.req", "", "{}"))
            .await,
        Err(Error::NotOwner(_))
    ));
    let lease = owner
        .acquire_job_lease("test.req", "", TTL, 2)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        request.start_job(&lease, HOUR).await,
        Err(Error::NotOwner(_))
    ));
    owner.start_job(&lease, HOUR).await.unwrap().unwrap();
    assert!(matches!(
        request
            .finish_job(&lease, JobResult::Done { next: None })
            .await,
        Err(Error::NotOwner(_))
    ));
    assert_eq!(
        request
            .job_status("test.req", "")
            .await
            .unwrap()
            .unwrap()
            .attempt,
        1,
        "a request handle reads"
    );
    owner.release_lease(lease).await.unwrap();
}

parity_test!(due_jobs_lists_only_the_given_kinds, |store| {
    for key in ["k1", "k2", "k3"] {
        store
            .ensure_job(&JobSeed {
                key,
                ..periodic("test.gone", Duration::ZERO)
            })
            .await
            .unwrap();
    }
    store
        .ensure_job(&periodic("test.kept", SHORT_TTL))
        .await
        .unwrap();
    assert!(
        store.due_jobs(&["test.kept"], 2).await.unwrap().is_empty(),
        "due rows of other kinds take no place in the list"
    );
    let next = store
        .next_job_due_in(&["test.kept"])
        .await
        .unwrap()
        .expect("a scheduled job of the kind");
    assert!(!next.is_zero(), "the other kinds' due rows do not count");
    // timing-guard: the first delay must pass by the store clock; nothing to observe before it
    tokio::time::sleep(SHORT_TTL + PAST).await;
    let due = store.due_jobs(&["test.kept"], 2).await.unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].kind, "test.kept");
    assert_eq!(store.due_jobs(&["test.gone"], 2).await.unwrap().len(), 2);
    assert!(store.due_jobs(&[], 2).await.unwrap().is_empty());
    assert_eq!(store.next_job_due_in(&[]).await.unwrap(), None);
});

parity_test!(
    next_job_lease_expiry_in_reads_the_earliest_live_job_lease,
    |store| {
        // Every lease in this test lapses after this.
        let window = tokio::time::Instant::now();
        assert_eq!(
            store
                .next_job_lease_expiry_in(tokio::time::Instant::now())
                .await
                .unwrap(),
            None
        );

        // A lease of another scope is not a job lease.
        let plain = store
            .acquire_lease("test.short", "", SHORT_TTL)
            .await
            .unwrap()
            .expect("free");
        assert_eq!(
            store
                .next_job_lease_expiry_in(tokio::time::Instant::now())
                .await
                .unwrap(),
            None,
            "only job leases count"
        );
        store.release_lease(plain).await.unwrap();

        let long = store
            .acquire_job_lease("test.long", "", TTL, 4)
            .await
            .unwrap()
            .expect("free");
        let expiry = store
            .next_job_lease_expiry_in(tokio::time::Instant::now())
            .await
            .unwrap()
            .expect("a live job lease");
        assert_about(expiry, TTL, "the long lease's expiry");

        // Leases of every kind count: any lapse may free a place under the cap.
        let short = store
            .acquire_job_lease("test.short", "k", SHORT_TTL, 4)
            .await
            .unwrap()
            .expect("free");
        let expiry = store
            .next_job_lease_expiry_in(tokio::time::Instant::now())
            .await
            .unwrap()
            .expect("live job leases");
        assert!(
            expiry <= SHORT_TTL,
            "the earliest expiry: {expiry:?} > {SHORT_TTL:?}"
        );

        // A released lease no longer counts, even within a lapse window.
        store.release_lease(short).await.unwrap();
        assert_about(
            store
                .next_job_lease_expiry_in(window)
                .await
                .unwrap()
                .expect("the long lease"),
            TTL,
            "a released lease is not a lapsed one",
        );
        assert_about(
            store
                .next_job_lease_expiry_in(tokio::time::Instant::now())
                .await
                .unwrap()
                .expect("the long lease"),
            TTL,
            "a released lease does not count",
        );

        // Nor does a lapsed one.
        store.release_lease(long).await.unwrap();
        let _lapsing = store
            .acquire_job_lease("test.short", "k", SHORT_TTL, 4)
            .await
            .unwrap()
            .expect("released");
        // timing-guard: the lease must lapse by the store clock; nothing to observe before it
        tokio::time::sleep(SHORT_TTL + PAST).await;
        assert_eq!(
            store
                .next_job_lease_expiry_in(tokio::time::Instant::now())
                .await
                .unwrap(),
            None,
            "a lapsed lease does not count"
        );
        // Unless it lapsed within the window the caller asks about: then it
        // lapsed just now (its job may be free).
        assert_eq!(
            store.next_job_lease_expiry_in(window).await.unwrap(),
            Some(Duration::ZERO),
            "a lease that lapsed within the window counts as zero"
        );
    }
);

/// The read is the tenant's own: another tenant's live job lease, in
/// another process, does not count.
#[tokio::test]
async fn next_job_lease_expiry_in_reads_only_the_tenants_leases() {
    let Some(db) = crate::harness::test_db(false).await else {
        return;
    };
    let mine = open_as_process(&db, "jobs", "process-a").await;
    let other = open_as_process(&db, "jobs-other", "process-b").await;
    let held = other
        .acquire_job_lease("test.other", "", TTL, 4)
        .await
        .unwrap()
        .expect("free");
    assert_about(
        other
            .next_job_lease_expiry_in(tokio::time::Instant::now())
            .await
            .unwrap()
            .expect("its own lease"),
        TTL,
        "the holder's tenant sees it",
    );
    assert_eq!(
        mine.next_job_lease_expiry_in(tokio::time::Instant::now())
            .await
            .unwrap(),
        None,
        "another tenant's lease does not count"
    );
    other.release_lease(held).await.unwrap();
}

parity_test!(one_shot_done_with_next_keeps_row_and_reschedules, |store| {
    let kind = "test.once-after";
    let key = "k1";
    store
        .ensure_keyed_job(kind, key, Duration::ZERO, None, Some(r#"{"n":1}"#))
        .await
        .unwrap();
    let lease = store
        .acquire_job_lease(kind, key, TTL, 4)
        .await
        .unwrap()
        .unwrap();
    store.start_job(&lease, HOUR).await.unwrap().unwrap();
    store
        .finish_job(
            &lease,
            JobResult::Done {
                next: Some(Duration::from_secs(120)),
            },
        )
        .await
        .unwrap();
    store.release_lease(lease).await.unwrap();

    let status = store
        .job_status(kind, key)
        .await
        .unwrap()
        .expect("one-shot row kept when Done carries next: Some(d)");
    assert_eq!(status.attempt, 0, "Done resets attempt");
    assert!(status.finished);
    assert_about(status.due_in, Duration::from_secs(120), "rescheduled delay");

    // Once due again, Done { next: None } deletes the one-shot row.
    store.wake_job(kind, key).await.unwrap();
    let lease2 = store
        .acquire_job_lease(kind, key, TTL, 4)
        .await
        .unwrap()
        .unwrap();
    store.start_job(&lease2, HOUR).await.unwrap().unwrap();
    store
        .finish_job(&lease2, JobResult::Done { next: None })
        .await
        .unwrap();
    store.release_lease(lease2).await.unwrap();
    assert!(
        store.job_status(kind, key).await.unwrap().is_none(),
        "Done with next: None deletes one-shot row"
    );
});
