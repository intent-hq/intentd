//! Keyed jobs on both backends (`keyed_job_repo.rs`): rows a resource's
//! write keeps, wakes that a run in flight cannot lose, the due page read per
//! kind, the class caps, `JobResult::Remove` and the reconcile.
//!
//! The parity tests run on `SQLite` and on Postgres (decoy, then subject).

use std::time::Duration;

use intent_store::{
    Error, JobCap, JobLeaseId, JobResult, JobSeed, KeyedKind, KeyedKindSql, KeyedReconcile, Store,
};

use crate::harness::{parity_test, TestDb};

const TTL: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(3600);
/// Slack for the time between a store call and the read that checks it.
const SLACK: Duration = Duration::from_secs(30);

fn periodic(kind: &str) -> JobSeed<'_> {
    JobSeed {
        kind,
        key: "",
        period: Some(HOUR),
        first_delay: Duration::ZERO,
        payload: None,
    }
}

#[track_caller]
fn assert_about(actual: Duration, expected: Duration, what: &str) {
    assert!(
        actual <= expected && actual + SLACK >= expected,
        "{what}: {actual:?} is not about {expected:?}"
    );
}

async fn due_in(store: &Store, kind: &str, key: &str) -> Duration {
    store
        .job_status(kind, key)
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("job {kind}/{key} has a row"))
        .due_in
}

/// A second handle of the same tenant: another leak-trapped Postgres
/// handle, a clone on `SQLite` (one process per database file).
async fn second_handle(store: &Store, tenant: &str, db: Option<&TestDb>) -> Store {
    match db {
        Some(db) => crate::harness::open_trapped(db, tenant).await,
        None => store.clone(),
    }
}

// A wake between `start_job` and `finish_job` is not lost: the finish makes
// the row due now, not after the period. Without a wake it is due after
// the period.
parity_test!(a_wake_during_a_run_is_not_lost, |store| {
    for kind in ["test.woken", "test.quiet"] {
        store.ensure_job(&periodic(kind)).await.unwrap();
    }
    for kind in ["test.woken", "test.quiet"] {
        let lease = store
            .acquire_job_lease(kind, "", TTL, 8)
            .await
            .unwrap()
            .unwrap();
        store.start_job(&lease, HOUR).await.unwrap().unwrap();
        if kind == "test.woken" {
            assert!(store.wake_job(kind, "").await.unwrap(), "the row exists");
        }
        store
            .finish_job(&lease, JobResult::Done { next: None })
            .await
            .unwrap();
        store.release_lease(lease).await.unwrap();
    }
    assert_eq!(
        due_in(&store, "test.woken", "").await,
        Duration::ZERO,
        "the wake during the run makes the row due at once"
    );
    assert_about(
        due_in(&store, "test.quiet", "").await,
        HOUR,
        "no wake: due after the period",
    );
    // The next run is a plain one: the wake it already served does not
    // carry over.
    let lease = store
        .acquire_job_lease("test.woken", "", TTL, 8)
        .await
        .unwrap()
        .unwrap();
    store.start_job(&lease, HOUR).await.unwrap().unwrap();
    store
        .finish_job(&lease, JobResult::Done { next: None })
        .await
        .unwrap();
    store.release_lease(lease).await.unwrap();
    assert_about(
        due_in(&store, "test.woken", "").await,
        HOUR,
        "a served wake is spent",
    );
    // A failed run woken during the run is due now too, not at its retry.
    let lease = store
        .acquire_job_lease("test.quiet", "", TTL, 8)
        .await
        .unwrap()
        .unwrap();
    store
        .pull_job_due("test.quiet", "", Duration::ZERO)
        .await
        .unwrap();
    store.start_job(&lease, HOUR).await.unwrap().unwrap();
    store.wake_job("test.quiet", "").await.unwrap();
    store
        .finish_job(
            &lease,
            JobResult::Failed {
                error: "boom".into(),
                retry_after: HOUR,
            },
        )
        .await
        .unwrap();
    store.release_lease(lease).await.unwrap();
    assert_eq!(due_in(&store, "test.quiet", "").await, Duration::ZERO);
});

parity_test!(wake_and_pull_only_move_a_row_earlier, |store| {
    assert!(
        !store.wake_job("test.none", "k").await.unwrap(),
        "no row: nothing to wake"
    );
    assert!(!store
        .pull_job_due("test.none", "k", Duration::ZERO)
        .await
        .unwrap());
    store
        .ensure_keyed_job("test.keyed", "k", HOUR, Some(HOUR), None)
        .await
        .unwrap();
    assert_about(due_in(&store, "test.keyed", "k").await, HOUR, "created");
    assert!(store
        .pull_job_due("test.keyed", "k", Duration::from_secs(600))
        .await
        .unwrap());
    assert_about(
        due_in(&store, "test.keyed", "k").await,
        Duration::from_secs(600),
        "pulled earlier",
    );
    store
        .pull_job_due("test.keyed", "k", HOUR * 2)
        .await
        .unwrap();
    assert_about(
        due_in(&store, "test.keyed", "k").await,
        Duration::from_secs(600),
        "a pull never moves a row later",
    );
    assert!(store.wake_job("test.keyed", "k").await.unwrap());
    assert_eq!(due_in(&store, "test.keyed", "k").await, Duration::ZERO);
});

parity_test!(a_keyed_row_is_created_moved_earlier_and_deleted, |store| {
    store
        .ensure_keyed_job("test.keyed", "a", HOUR, Some(HOUR), None)
        .await
        .unwrap();
    store
        .ensure_keyed_job("test.keyed", "a", HOUR * 3, Some(HOUR * 2), None)
        .await
        .unwrap();
    let status = store.job_status("test.keyed", "a").await.unwrap().unwrap();
    assert_about(status.due_in, HOUR, "an ensure never moves a row later");
    assert_eq!(status.period, Some(HOUR * 2), "the period follows");
    store
        .ensure_keyed_job("test.keyed", "a", Duration::ZERO, Some(HOUR), None)
        .await
        .unwrap();
    assert_eq!(due_in(&store, "test.keyed", "a").await, Duration::ZERO);
    assert!(store.delete_keyed_job("test.keyed", "a").await.unwrap());
    assert!(!store.delete_keyed_job("test.keyed", "a").await.unwrap());
    assert!(store.job_status("test.keyed", "a").await.unwrap().is_none());
});

// `Remove` deletes the run's row, periodic or not, and only for the run
// that started it.
parity_test!(remove_deletes_the_runs_row, |store| {
    store
        .ensure_keyed_job("test.keyed", "gone", Duration::ZERO, Some(HOUR), None)
        .await
        .unwrap();
    let lease = store
        .acquire_job_lease("test.keyed", "gone", TTL, 8)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            store.finish_job(&lease, JobResult::Remove).await,
            Err(Error::InvalidParams(_))
        ),
        "no run started under the lease"
    );
    store.start_job(&lease, HOUR).await.unwrap().unwrap();
    store.finish_job(&lease, JobResult::Remove).await.unwrap();
    store.release_lease(lease).await.unwrap();
    assert!(
        store
            .job_status("test.keyed", "gone")
            .await
            .unwrap()
            .is_none(),
        "the row goes"
    );
});

// The due page is read per kind: a kind with many overdue rows takes at
// most `per_kind` places, and the kinds come in turn.
parity_test!(the_fair_due_page_takes_each_kind_in_turn, |store| {
    for n in 0..20 {
        store
            .ensure_keyed_job(
                "test.backlog",
                &format!("k{n:02}"),
                Duration::ZERO,
                Some(HOUR),
                None,
            )
            .await
            .unwrap();
    }
    // timing-guard: the backlog must be due before the other kinds (SQLite due times are in ms)
    tokio::time::sleep(Duration::from_millis(20)).await;
    store
        .ensure_keyed_job("test.hook", "h", Duration::ZERO, Some(HOUR), None)
        .await
        .unwrap();
    store.ensure_job(&periodic("test.upkeep")).await.unwrap();
    store
        .ensure_keyed_job("test.later", "l", HOUR, Some(HOUR), None)
        .await
        .unwrap();
    let kinds = ["test.backlog", "test.hook", "test.upkeep", "test.later"];
    let page = store.due_jobs_fair(&kinds, 2).await.unwrap();
    let got: Vec<(&str, &str)> = page
        .iter()
        .map(|j| (j.kind.as_str(), j.key.as_str()))
        .collect();
    assert_eq!(
        got,
        [
            ("test.backlog", "k00"),
            ("test.hook", "h"),
            ("test.upkeep", ""),
            ("test.backlog", "k01"),
        ],
        "round robin over the kinds, oldest first in each"
    );
    assert!(store.due_jobs_fair(&[], 2).await.unwrap().is_empty());
    assert!(store.due_jobs_fair(&kinds, 0).await.unwrap().is_empty());
});

// A class cap counts the live leases of the class's kinds only, across
// handles: forge 2 and hook 4 are separate places.
parity_test!(class_caps_hold_across_handles, |store, tenant, db| {
    let forge: &[&str] = &["test.forge-a", "test.forge-b"];
    let hook: &[&str] = &["test.hook"];
    let forge_cap = JobCap {
        kinds: forge,
        cap: 2,
    };
    let hook_cap = JobCap {
        kinds: hook,
        cap: 4,
    };
    let other = second_handle(&store, tenant, db).await;
    let handles = [&store, &other];
    let mut held = Vec::new();
    for (n, kind) in ["test.forge-a", "test.forge-b"].iter().enumerate() {
        let s = handles[n % 2];
        let lease = s
            .acquire_class_job_lease(kind, "k", TTL, forge_cap)
            .await
            .unwrap()
            .expect("under the forge cap");
        held.push((s, lease));
    }
    for n in 0..3 {
        let s = handles[n % 2];
        let lease = s
            .acquire_class_job_lease("test.hook", &format!("h{n}"), TTL, hook_cap)
            .await
            .unwrap()
            .expect("under the hook cap");
        held.push((s, lease));
    }
    for s in handles {
        assert!(
            s.acquire_class_job_lease("test.forge-a", "other", TTL, forge_cap)
                .await
                .unwrap()
                .is_none(),
            "the forge class is full on every handle"
        );
    }
    let fourth = other
        .acquire_class_job_lease("test.hook", "h3", TTL, hook_cap)
        .await
        .unwrap()
        .expect("a full forge class does not block a hook");
    assert!(
        store
            .acquire_class_job_lease("test.hook", "h4", TTL, hook_cap)
            .await
            .unwrap()
            .is_none(),
        "four live hook leases fill the hook class"
    );
    assert!(
        matches!(
            store
                .acquire_class_job_lease("test.other", "k", TTL, hook_cap)
                .await,
            Err(Error::InvalidParams(_))
        ),
        "a kind outside its class's list is refused"
    );
    other.release_lease(fourth).await.unwrap();
    for (s, lease) in held {
        s.release_lease(lease).await.unwrap();
    }
    assert!(store
        .acquire_class_job_lease("test.forge-a", "other", TTL, forge_cap)
        .await
        .unwrap()
        .is_some());
});

// A lease acquired under a caller-chosen id is released by that id alone
// (a runner cut short before its keeper knows the token): another id,
// an acquire that committed nothing, or a later acquire of the key under
// a new id is never freed by it.
parity_test!(
    a_job_lease_is_released_by_its_acquire_id,
    |store, tenant, db| {
        let kinds: &[&str] = &["test.cut"];
        let cap = JobCap { kinds, cap: 4 };
        let other = second_handle(&store, tenant, db).await;
        let never = JobLeaseId::new();
        store
            .release_job_lease_by_id("test.cut", "k", &never)
            .await
            .expect("an id that acquired nothing releases nothing");

        let id = JobLeaseId::new();
        store
            .acquire_class_job_lease_as("test.cut", "k", TTL, cap, &id)
            .await
            .unwrap()
            .expect("the key is free");
        other
            .release_job_lease_by_id("test.cut", "k", &JobLeaseId::new())
            .await
            .unwrap();
        assert!(
            other
                .acquire_class_job_lease("test.cut", "k", TTL, cap)
                .await
                .unwrap()
                .is_none(),
            "another id does not free the lease"
        );

        store
            .release_job_lease_by_id("test.cut", "k", &id)
            .await
            .unwrap();
        let successor = other
            .acquire_class_job_lease("test.cut", "k", TTL, cap)
            .await
            .unwrap()
            .expect("its id frees the lease at once");

        store
            .release_job_lease_by_id("test.cut", "k", &id)
            .await
            .unwrap();
        assert!(
            store
                .acquire_class_job_lease("test.cut", "k", TTL, cap)
                .await
                .unwrap()
                .is_none(),
            "an old id does not free the key's next lease"
        );
        other.release_lease(successor).await.unwrap();
    }
);

// A run-now call dropped after it started a run (before the run) frees the
// lease by the acquire's id: another handle takes the key at once, the row
// keeps the started attempt and its retry time, and the dropped call's
// lease records nothing more.
parity_test!(
    a_started_runs_lease_is_released_by_its_acquire_id,
    |store, tenant, db| {
        let kinds: &[&str] = &["test.run-now"];
        let cap = JobCap { kinds, cap: 4 };
        let other = second_handle(&store, tenant, db).await;
        store
            .ensure_keyed_job("test.run-now", "k", Duration::ZERO, Some(HOUR), None)
            .await
            .unwrap();
        let id = JobLeaseId::new();
        let lease = store
            .acquire_class_job_lease_as("test.run-now", "k", TTL, cap, &id)
            .await
            .unwrap()
            .expect("the key is free");
        store
            .start_job(&lease, HOUR)
            .await
            .unwrap()
            .expect("the row is due");

        store
            .release_job_lease_by_id("test.run-now", "k", &id)
            .await
            .unwrap();
        let successor = other
            .acquire_class_job_lease("test.run-now", "k", TTL, cap)
            .await
            .unwrap()
            .expect("the released key is free at once");
        let status = other
            .job_status("test.run-now", "k")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.attempt, 1, "the start's attempt stays");
        assert_about(status.due_in, HOUR, "due at the started run's retry time");
        let finished = store
            .finish_job(&lease, JobResult::Done { next: None })
            .await;
        assert!(
            matches!(finished, Err(Error::LeaseLost(_))),
            "the released lease records nothing: {finished:?}"
        );
        other.release_lease(successor).await.unwrap();
    }
);

/// A keyed kind over test resources: each `test.resource` row (an ordinary
/// job row, standing in for a resource table) keeps a `test.keyed` row of
/// the same key.
const TEST_KEYED: KeyedKind = KeyedKind {
    kind: "test.keyed",
    sqlite: KeyedKindSql {
        insert_missing: "INSERT INTO job (kind, job_key, period_ms, due_at, created_at) \
             SELECT 'test.keyed', r.job_key, 3600000, ?1, ?1 FROM job r \
             WHERE r.kind = 'test.resource' \
             ON CONFLICT (kind, job_key) DO NOTHING",
        delete_orphans: "DELETE FROM job WHERE kind = 'test.keyed' AND NOT EXISTS \
             (SELECT 1 FROM job r WHERE r.kind = 'test.resource' AND r.job_key = job.job_key)",
    },
    postgres: KeyedKindSql {
        insert_missing: "INSERT INTO job (tenant_id, kind, job_key, period_ms, due_at) \
             SELECT $1, 'test.keyed', r.job_key, 3600000, clock_timestamp() FROM job r \
             WHERE r.tenant_id = $1 AND r.kind = 'test.resource' \
             ON CONFLICT (tenant_id, kind, job_key) DO NOTHING",
        delete_orphans: "DELETE FROM job WHERE tenant_id = $1 AND kind = 'test.keyed' \
             AND NOT EXISTS (SELECT 1 FROM job r WHERE r.tenant_id = $1 \
             AND r.kind = 'test.resource' AND r.job_key = job.job_key)",
    },
};

parity_test!(
    reconcile_creates_missing_rows_and_deletes_orphans,
    |store| {
        for key in ["a", "b"] {
            store
                .ensure_job(&JobSeed {
                    key,
                    ..periodic("test.resource")
                })
                .await
                .unwrap();
        }
        store
            .ensure_keyed_job("test.keyed", "a", HOUR, Some(HOUR), None)
            .await
            .unwrap();
        store
            .ensure_keyed_job("test.keyed", "orphan", HOUR, Some(HOUR), None)
            .await
            .unwrap();
        assert_eq!(
            store.reconcile_keyed_jobs(&TEST_KEYED).await.unwrap(),
            KeyedReconcile {
                inserted: 1,
                deleted: 1
            }
        );
        assert_about(
            due_in(&store, "test.keyed", "a").await,
            HOUR,
            "an existing row keeps its due time",
        );
        assert_eq!(due_in(&store, "test.keyed", "b").await, Duration::ZERO);
        assert!(store
            .job_status("test.keyed", "orphan")
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            store.reconcile_keyed_jobs(&TEST_KEYED).await.unwrap(),
            KeyedReconcile::default(),
            "a second reconcile finds nothing to do"
        );
    }
);

/// Starts a run of (`kind`, `key`): its lease, after the start.
async fn started(store: &Store, kind: &str, key: &str) -> intent_store::Lease {
    let lease = store
        .acquire_job_lease(kind, key, TTL, 8)
        .await
        .unwrap()
        .unwrap();
    store.start_job(&lease, HOUR).await.unwrap().unwrap();
    lease
}

async fn finished(store: &Store, lease: intent_store::Lease, result: JobResult) {
    store.finish_job(&lease, result).await.unwrap();
    store.release_lease(lease).await.unwrap();
}

// A wake during a one-shot keyed run keeps the row, due now, instead of
// letting the success delete it.
parity_test!(a_wake_during_a_one_shot_run_is_not_lost, |store| {
    store
        .ensure_keyed_job("test.once", "k", Duration::ZERO, None, None)
        .await
        .unwrap();
    let lease = started(&store, "test.once", "k").await;
    assert!(store.wake_job("test.once", "k").await.unwrap());
    finished(&store, lease, JobResult::Done { next: None }).await;
    let status = store
        .job_status("test.once", "k")
        .await
        .unwrap()
        .expect("the woken one-shot row stays");
    assert_eq!(status.due_in, Duration::ZERO);
    assert_eq!(status.attempt, 0, "the run succeeded");
    // The next run, not woken, ends the one-shot row.
    let lease = started(&store, "test.once", "k").await;
    finished(&store, lease, JobResult::Done { next: None }).await;
    assert!(store.job_status("test.once", "k").await.unwrap().is_none());
});

// A resource write (ensure) or a pull that moves a running row earlier is
// kept through the finish: the finish never moves the row later than they
// asked.
parity_test!(an_ensure_or_pull_during_a_run_is_not_lost, |store| {
    for key in ["ensured", "pulled", "failed"] {
        store
            .ensure_keyed_job("test.keyed", key, Duration::ZERO, Some(HOUR), None)
            .await
            .unwrap();
    }
    let ensured = started(&store, "test.keyed", "ensured").await;
    let pulled = started(&store, "test.keyed", "pulled").await;
    let failed = started(&store, "test.keyed", "failed").await;
    store
        .ensure_keyed_job("test.keyed", "ensured", Duration::ZERO, Some(HOUR), None)
        .await
        .unwrap();
    store
        .pull_job_due("test.keyed", "pulled", Duration::from_secs(600))
        .await
        .unwrap();
    store
        .ensure_keyed_job(
            "test.keyed",
            "failed",
            Duration::from_secs(60),
            Some(HOUR),
            None,
        )
        .await
        .unwrap();
    finished(&store, ensured, JobResult::Done { next: None }).await;
    finished(
        &store,
        pulled,
        JobResult::Done {
            next: Some(HOUR * 2),
        },
    )
    .await;
    finished(
        &store,
        failed,
        JobResult::Failed {
            error: "boom".into(),
            retry_after: HOUR,
        },
    )
    .await;
    assert_eq!(
        due_in(&store, "test.keyed", "ensured").await,
        Duration::ZERO
    );
    assert_about(
        due_in(&store, "test.keyed", "pulled").await,
        Duration::from_secs(600),
        "the pull bounds the next delay",
    );
    assert_about(
        due_in(&store, "test.keyed", "failed").await,
        Duration::from_secs(60),
        "the ensure bounds the retry",
    );
});

// A run that returns `Remove` while its resource was written again (a
// resource recreated under the same key, or a wake) keeps the row, due as
// asked: the next run re-reads the resource.
parity_test!(remove_keeps_a_row_written_during_the_run, |store| {
    store
        .ensure_keyed_job("test.keyed", "back", Duration::ZERO, Some(HOUR), None)
        .await
        .unwrap();
    let lease = started(&store, "test.keyed", "back").await;
    store
        .ensure_keyed_job("test.keyed", "back", Duration::ZERO, Some(HOUR), None)
        .await
        .unwrap();
    finished(&store, lease, JobResult::Remove).await;
    assert_eq!(
        due_in(&store, "test.keyed", "back").await,
        Duration::ZERO,
        "the recreated resource keeps its row"
    );
});

// A resource deleted during its run deleted the row with it: the finish
// reports `NotFound`, not a run it cannot match.
parity_test!(
    a_finish_after_the_resource_deleted_the_row_is_not_found,
    |store| {
        store
            .ensure_keyed_job("test.keyed", "gone", Duration::ZERO, Some(HOUR), None)
            .await
            .unwrap();
        let lease = started(&store, "test.keyed", "gone").await;
        assert!(store.delete_keyed_job("test.keyed", "gone").await.unwrap());
        assert!(matches!(
            store.finish_job(&lease, JobResult::Remove).await,
            Err(Error::NotFound(_))
        ));
        store.release_lease(lease).await.unwrap();
    }
);

// `ensure_keyed_job` stores a payload and replaces it on conflict; a write
// during a run keeps the row due with the new payload for the next run.
parity_test!(ensure_keyed_job_stores_and_replaces_payload, |store| {
    store
        .ensure_keyed_job(
            "test.payload",
            "k1",
            Duration::ZERO,
            None,
            Some(r#"{"v":1}"#),
        )
        .await
        .unwrap();
    let lease = store
        .acquire_job_lease("test.payload", "k1", TTL, 8)
        .await
        .unwrap()
        .unwrap();
    let run = store.start_job(&lease, HOUR).await.unwrap().unwrap();
    assert_eq!(run.payload.as_deref(), Some(r#"{"v":1}"#));

    // A newer event arrives during the run: payload is replaced and the row
    // stays due after finish.
    store
        .ensure_keyed_job(
            "test.payload",
            "k1",
            Duration::ZERO,
            None,
            Some(r#"{"v":2}"#),
        )
        .await
        .unwrap();
    store
        .finish_job(&lease, JobResult::Done { next: None })
        .await
        .unwrap();
    store.release_lease(lease).await.unwrap();

    let lease2 = store
        .acquire_job_lease("test.payload", "k1", TTL, 8)
        .await
        .unwrap()
        .unwrap();
    let run2 = store.start_job(&lease2, HOUR).await.unwrap().unwrap();
    assert_eq!(run2.payload.as_deref(), Some(r#"{"v":2}"#));

    // Passing `None` on conflict clears the payload.
    store
        .ensure_keyed_job("test.payload", "k1", Duration::ZERO, None, None)
        .await
        .unwrap();
    store
        .finish_job(&lease2, JobResult::Done { next: None })
        .await
        .unwrap();
    store.release_lease(lease2).await.unwrap();

    let lease3 = store
        .acquire_job_lease("test.payload", "k1", TTL, 8)
        .await
        .unwrap()
        .unwrap();
    let run3 = store.start_job(&lease3, HOUR).await.unwrap().unwrap();
    assert_eq!(run3.payload, None);
    store
        .finish_job(&lease3, JobResult::Done { next: None })
        .await
        .unwrap();
    store.release_lease(lease3).await.unwrap();
});

// `ensure_keyed_job_add_member` creates a one-shot due-now row with a JSON
// string-array payload, unions new members preserving order without
// duplicates, handles quotes/backslashes, and keeps the row due if called
// while a run is in flight.
parity_test!(
    ensure_keyed_job_add_member_unions_preserving_order,
    |store| {
        assert!(matches!(
            store.ensure_keyed_job_add_member("", "ws-1", "a").await,
            Err(Error::InvalidParams(_))
        ));

        let tricky = r#"agent-"q"\b"#;
        store
            .ensure_keyed_job_add_member("git.auto-commit", "ws-1", "agent-1")
            .await
            .unwrap();
        store
            .ensure_keyed_job_add_member("git.auto-commit", "ws-1", "agent-2")
            .await
            .unwrap();
        store
            .ensure_keyed_job_add_member("git.auto-commit", "ws-1", "agent-1")
            .await
            .unwrap();
        store
            .ensure_keyed_job_add_member("git.auto-commit", "ws-1", tricky)
            .await
            .unwrap();

        let lease = store
            .acquire_job_lease("git.auto-commit", "ws-1", TTL, 8)
            .await
            .unwrap()
            .unwrap();
        let run = store.start_job(&lease, HOUR).await.unwrap().unwrap();
        assert_eq!(run.period, None, "one-shot job");
        let members: Vec<String> =
            serde_json::from_str(run.payload.as_deref().expect("payload")).unwrap();
        assert_eq!(members, vec!["agent-1", "agent-2", tricky]);

        // A member added during the run keeps the one-shot row due after Done.
        store
            .ensure_keyed_job_add_member("git.auto-commit", "ws-1", "agent-3")
            .await
            .unwrap();
        store
            .finish_job(&lease, JobResult::Done { next: None })
            .await
            .unwrap();
        store.release_lease(lease).await.unwrap();

        assert_eq!(
            due_in(&store, "git.auto-commit", "ws-1").await,
            Duration::ZERO,
            "member added during run keeps the row due"
        );
        let lease2 = store
            .acquire_job_lease("git.auto-commit", "ws-1", TTL, 8)
            .await
            .unwrap()
            .unwrap();
        let run2 = store.start_job(&lease2, HOUR).await.unwrap().unwrap();
        let members2: Vec<String> =
            serde_json::from_str(run2.payload.as_deref().expect("payload")).unwrap();
        assert_eq!(members2, vec!["agent-1", "agent-2", tricky, "agent-3"]);
        store
            .finish_job(&lease2, JobResult::Done { next: None })
            .await
            .unwrap();
        store.release_lease(lease2).await.unwrap();

        // Non-array, NULL, and malformed JSON existing payloads are replaced
        // cleanly without erroring, and a dead one-shot row is revived.
        for (key, seed_payload) in [
            ("ws-null", None),
            ("ws-obj", Some(r#"{"a":1}"#)),
            ("ws-bad", Some("not-json")),
        ] {
            store
                .ensure_keyed_job("git.auto-commit", key, Duration::ZERO, None, seed_payload)
                .await
                .unwrap();
            store
                .ensure_keyed_job_add_member("git.auto-commit", key, "agent-x")
                .await
                .unwrap();
            let l = store
                .acquire_job_lease("git.auto-commit", key, TTL, 8)
                .await
                .unwrap()
                .unwrap();
            let r = store.start_job(&l, HOUR).await.unwrap().unwrap();
            let m: Vec<String> =
                serde_json::from_str(r.payload.as_deref().expect("payload")).unwrap();
            assert_eq!(m, vec!["agent-x"], "recovered payload for {key}");
            if key == "ws-bad" {
                store
                    .finish_job(
                        &l,
                        JobResult::Dead {
                            error: "dead".into(),
                        },
                    )
                    .await
                    .unwrap();
            } else {
                store
                    .finish_job(&l, JobResult::Done { next: None })
                    .await
                    .unwrap();
            }
            store.release_lease(l).await.unwrap();
        }
        // Reviving the dead row via `ensure_keyed_job_add_member` schedules it again.
        store
            .ensure_keyed_job_add_member("git.auto-commit", "ws-bad", "agent-y")
            .await
            .unwrap();
        let revived = store
            .job_status("git.auto-commit", "ws-bad")
            .await
            .unwrap()
            .expect("revived row");
        assert_eq!(revived.state, intent_store::JobState::Scheduled);
        assert_eq!(revived.attempt, 0);
        assert_eq!(revived.due_in, Duration::ZERO);
    }
);

// `remove_keyed_job_members` strips handled members from a running row's JSON
// array payload while keeping members added during the run in insertion order,
// ignores non-running rows, and handles quotes/backslashes.
parity_test!(
    remove_keyed_job_members_keeps_concurrent_additions_in_order,
    |store| {
        assert!(matches!(
            store.remove_keyed_job_members("", "ws-1", &["a"]).await,
            Err(Error::InvalidParams(_))
        ));
        assert!(!store
            .remove_keyed_job_members("git.auto-commit", "ws-1", &[])
            .await
            .unwrap());

        let tricky = r#"agent-"q"\b"#;
        for m in ["agent-1", tricky, "agent-2"] {
            store
                .ensure_keyed_job_add_member("git.auto-commit", "ws-1", m)
                .await
                .unwrap();
        }
        // Not running yet → no-op.
        assert!(!store
            .remove_keyed_job_members("git.auto-commit", "ws-1", &["agent-1"])
            .await
            .unwrap());

        let lease = store
            .acquire_job_lease("git.auto-commit", "ws-1", TTL, 8)
            .await
            .unwrap()
            .unwrap();
        let run = store.start_job(&lease, HOUR).await.unwrap().unwrap();
        let initial: Vec<String> =
            serde_json::from_str(run.payload.as_deref().expect("payload")).unwrap();
        assert_eq!(initial, vec!["agent-1", tricky, "agent-2"]);

        // While unwoken, removing a subset strips only those members in order.
        assert!(store
            .remove_keyed_job_members("git.auto-commit", "ws-1", &["agent-1", tricky])
            .await
            .unwrap());

        // Two new members arrive while the run is in flight (`wake_due_at` set).
        // Because `wake_due_at` is now non-null, a subsequent removal is a
        // no-op so a re-added member is never dropped before the next run.
        store
            .ensure_keyed_job_add_member("git.auto-commit", "ws-1", "agent-3")
            .await
            .unwrap();
        store
            .ensure_keyed_job_add_member("git.auto-commit", "ws-1", "agent-4")
            .await
            .unwrap();
        assert!(!store
            .remove_keyed_job_members("git.auto-commit", "ws-1", &["agent-2"])
            .await
            .unwrap());
        store
            .finish_job(&lease, JobResult::Done { next: None })
            .await
            .unwrap();
        store.release_lease(lease).await.unwrap();

        // Row stays due because `wake_due_at` was set by the concurrent additions,
        // keeping `agent-2` (unremoved after wake) plus `agent-3`, `agent-4` in order.
        assert_eq!(
            due_in(&store, "git.auto-commit", "ws-1").await,
            Duration::ZERO
        );
        let lease2 = store
            .acquire_job_lease("git.auto-commit", "ws-1", TTL, 8)
            .await
            .unwrap()
            .unwrap();
        let run2 = store.start_job(&lease2, HOUR).await.unwrap().unwrap();
        let remaining: Vec<String> =
            serde_json::from_str(run2.payload.as_deref().expect("payload")).unwrap();
        assert_eq!(remaining, vec!["agent-2", "agent-3", "agent-4"]);

        // Removing every remaining member while unwoken leaves an empty array
        // and finishes cleanly.
        assert!(store
            .remove_keyed_job_members(
                "git.auto-commit",
                "ws-1",
                &["agent-2", "agent-3", "agent-4"]
            )
            .await
            .unwrap());
        store
            .finish_job(&lease2, JobResult::Done { next: None })
            .await
            .unwrap();
        store.release_lease(lease2).await.unwrap();
        assert!(store
            .job_status("git.auto-commit", "ws-1")
            .await
            .unwrap()
            .is_none());

        // NULL, malformed JSON, and non-array payloads return `Ok(false)` on
        // both SQLite and Postgres without raising a JSON syntax error.
        for (key, seed_payload) in [
            ("ws-rm-null", None),
            ("ws-rm-obj", Some(r#"{"a":1}"#)),
            ("ws-rm-bad", Some("not-json")),
        ] {
            store
                .ensure_keyed_job("git.auto-commit", key, Duration::ZERO, None, seed_payload)
                .await
                .unwrap();
            let l = store
                .acquire_job_lease("git.auto-commit", key, TTL, 8)
                .await
                .unwrap()
                .unwrap();
            let _ = store.start_job(&l, HOUR).await.unwrap().unwrap();
            assert!(
                !store
                    .remove_keyed_job_members("git.auto-commit", key, &["agent-1"])
                    .await
                    .unwrap(),
                "non-array/malformed payload for {key} must be a safe no-op"
            );
            store
                .finish_job(&l, JobResult::Done { next: None })
                .await
                .unwrap();
            store.release_lease(l).await.unwrap();
        }
    }
);

// `job_rows_exist` returns the subset of requested keys that currently have
// a `scheduled` row of `kind`, excluding missing, dead and other-kind rows.
parity_test!(
    job_rows_exist_filters_scheduled_rows_by_kind_and_keys,
    |store| {
        assert!(matches!(
            store.job_rows_exist("", &["a"]).await,
            Err(Error::InvalidParams(_))
        ));
        assert!(store
            .job_rows_exist("agent.resume", &[])
            .await
            .unwrap()
            .is_empty());

        store
            .ensure_keyed_job("agent.resume", "live-1", Duration::ZERO, None, None)
            .await
            .unwrap();
        store
            .ensure_keyed_job("agent.resume", "live-2", HOUR, None, None)
            .await
            .unwrap();
        store
            .ensure_keyed_job("agent.resume", "dead-1", Duration::ZERO, None, None)
            .await
            .unwrap();
        store
            .ensure_keyed_job("other.kind", "other-1", Duration::ZERO, None, None)
            .await
            .unwrap();

        // Mark `dead-1` dead so `job_rows_exist` must exclude it.
        let lease = store
            .acquire_job_lease("agent.resume", "dead-1", TTL, 8)
            .await
            .unwrap()
            .unwrap();
        store.start_job(&lease, HOUR).await.unwrap().unwrap();
        store
            .finish_job(
                &lease,
                JobResult::Dead {
                    error: "gave up".into(),
                },
            )
            .await
            .unwrap();
        store.release_lease(lease).await.unwrap();

        let found = store
            .job_rows_exist(
                "agent.resume",
                &["live-1", "live-2", "dead-1", "other-1", "missing"],
            )
            .await
            .unwrap();
        assert_eq!(
            found,
            std::collections::HashSet::from(["live-1".to_owned(), "live-2".to_owned()])
        );
    }
);

// The `agent` job class cap (4) holds across store handles, while leaving
// other classes' places untouched.
parity_test!(agent_class_cap_holds_across_handles, |store, tenant, db| {
    let other = second_handle(&store, tenant, db).await;
    let agent_kinds = ["completion.child", "agent.resume"];
    let agent_cap = JobCap {
        kinds: &agent_kinds,
        cap: 4,
    };
    let upkeep_kinds = ["store.event-retention"];
    let upkeep_cap = JobCap {
        kinds: &upkeep_kinds,
        cap: 2,
    };

    let mut held = Vec::new();
    for (handle, kind, key) in [
        (&store, "completion.child", "c1"),
        (&other, "completion.child", "c2"),
        (&store, "agent.resume", "a1"),
        (&other, "agent.resume", "a2"),
    ] {
        let lease = handle
            .acquire_class_job_lease(kind, key, TTL, agent_cap)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("slot for {kind}/{key}"));
        held.push((handle, lease));
    }
    assert!(
        store
            .acquire_class_job_lease("completion.child", "c3", TTL, agent_cap)
            .await
            .unwrap()
            .is_none(),
        "5th agent lease is refused on handle A"
    );
    assert!(
        other
            .acquire_class_job_lease("agent.resume", "a3", TTL, agent_cap)
            .await
            .unwrap()
            .is_none(),
        "5th agent lease is refused on handle B"
    );
    let upkeep = other
        .acquire_class_job_lease("store.event-retention", "", TTL, upkeep_cap)
        .await
        .unwrap()
        .expect("full agent class does not block upkeep");
    other.release_lease(upkeep).await.unwrap();

    // Releasing one frees a slot for the other handle.
    let (h, l) = held.pop().unwrap();
    h.release_lease(l).await.unwrap();
    let fifth = store
        .acquire_class_job_lease("completion.child", "c3", TTL, agent_cap)
        .await
        .unwrap()
        .expect("slot freed across handles");
    store.release_lease(fifth).await.unwrap();
    for (h, l) in held {
        h.release_lease(l).await.unwrap();
    }
});

parity_test!(
    ensure_completion_child_live_job_preserves_recovery_origin,
    |store| {
        let child = "child-rec";
        let seed_payload =
            r#"{"origin":"recovery","watchIds":["w-1","w-2"],"fallbackWorkspaceId":"ws-1"}"#;
        store
            .ensure_keyed_job(
                intent_store::COMPLETION_CHILD_JOB_KIND,
                child,
                Duration::ZERO,
                None,
                Some(seed_payload),
            )
            .await
            .unwrap();
        let event_json = r#"{"id":"ev-1","eventType":"agent:idle","data":{"agentId":"child-rec"}}"#;
        store
            .ensure_completion_child_live_job(child, Duration::ZERO, event_json)
            .await
            .unwrap();
        // A pending-redelivery ensure must preserve the existing scheduled recovery+live payload.
        store
            .ensure_completion_child_pending_job(child, Duration::ZERO)
            .await
            .unwrap();
        // A freshly inserted, never-started row (last_started_at IS NULL) must not
        // accept set_job_payload_if_unwoken.
        assert!(
            !store
                .set_job_payload_if_unwoken(
                    intent_store::COMPLETION_CHILD_JOB_KIND,
                    child,
                    r#"{"origin":"never_started"}"#,
                )
                .await
                .unwrap(),
            "never-started row must not be overwritten by set_job_payload_if_unwoken"
        );

        let lease = store
            .acquire_job_lease(intent_store::COMPLETION_CHILD_JOB_KIND, child, TTL, 4)
            .await
            .unwrap()
            .unwrap();
        let run = store.start_job(&lease, HOUR).await.unwrap().unwrap();
        let parsed: serde_json::Value =
            serde_json::from_str(run.payload.as_deref().expect("payload")).unwrap();
        assert_eq!(
            parsed["origin"], "recovery",
            "live event must not downgrade recovery"
        );
        assert_eq!(parsed["watchIds"], serde_json::json!(["w-1", "w-2"]));
        assert_eq!(parsed["event"]["id"], "ev-1");

        // Updating payload while unwoken succeeds; after a wake arrives, it no-ops.
        let updated = r#"{"origin":"pending_redelivery","deferAttempt":1}"#;
        assert!(
            store
                .set_job_payload_if_unwoken(intent_store::COMPLETION_CHILD_JOB_KIND, child, updated)
                .await
                .unwrap(),
            "unwoken running row accepts payload update"
        );
        let newer_event =
            r#"{"id":"ev-2","eventType":"agent:failed","data":{"agentId":"child-rec"}}"#;
        store
            .ensure_completion_child_live_job(child, Duration::ZERO, newer_event)
            .await
            .unwrap();
        assert!(
            !store
                .set_job_payload_if_unwoken(
                    intent_store::COMPLETION_CHILD_JOB_KIND,
                    child,
                    r#"{"origin":"stale"}"#
                )
                .await
                .unwrap(),
            "woken row must not be overwritten by stale defer update"
        );
        store
            .finish_job(&lease, JobResult::Done { next: None })
            .await
            .unwrap();
        store.release_lease(lease).await.unwrap();

        // The wake kept the row due with the newer live event.
        let lease2 = store
            .acquire_job_lease(intent_store::COMPLETION_CHILD_JOB_KIND, child, TTL, 4)
            .await
            .unwrap()
            .unwrap();
        let run2 = store.start_job(&lease2, HOUR).await.unwrap().unwrap();
        let parsed2: serde_json::Value =
            serde_json::from_str(run2.payload.as_deref().expect("payload2")).unwrap();
        assert_eq!(parsed2["origin"], "live");
        assert_eq!(parsed2["event"]["id"], "ev-2");
        store
            .finish_job(&lease2, JobResult::Done { next: None })
            .await
            .unwrap();
        store.release_lease(lease2).await.unwrap();

        // ensure_completion_child_pending_job inserts {"origin":"pending_redelivery"}
        // when no row exists, and preserves an existing scheduled group recovery payload.
        store
            .ensure_completion_child_pending_job("child-fresh-pending", Duration::ZERO)
            .await
            .unwrap();
        let lease_p = store
            .acquire_job_lease(
                intent_store::COMPLETION_CHILD_JOB_KIND,
                "child-fresh-pending",
                TTL,
                4,
            )
            .await
            .unwrap()
            .unwrap();
        let run_p = store.start_job(&lease_p, HOUR).await.unwrap().unwrap();
        let parsed_p: serde_json::Value =
            serde_json::from_str(run_p.payload.as_deref().expect("pending payload")).unwrap();
        assert_eq!(parsed_p["origin"], "pending_redelivery");
        // A concurrent wake-only update sets wake_due_at while keeping
        // origin="pending_redelivery"; set_completion_child_retry_payload must
        // STILL succeed.
        assert!(store
            .wake_job(
                intent_store::COMPLETION_CHILD_JOB_KIND,
                "child-fresh-pending"
            )
            .await
            .unwrap());
        assert!(
            store
                .set_completion_child_retry_payload(
                    "child-fresh-pending",
                    r#"{"origin":"live","event":{"id":"ev-synth"}}"#,
                )
                .await
                .unwrap(),
            "wake-only update must not block persisting synthesized retry payload"
        );
        // Once origin is "live" (superseding event), a stale retry-payload
        // save returns false and does not overwrite it.
        assert!(
            !store
                .set_completion_child_retry_payload(
                    "child-fresh-pending",
                    r#"{"origin":"live","event":{"id":"ev-stale"}}"#,
                )
                .await
                .unwrap(),
            "superseding live payload must not be overwritten by pending_redelivery retry save"
        );
        store
            .finish_job(&lease_p, JobResult::Done { next: None })
            .await
            .unwrap();
        store.release_lease(lease_p).await.unwrap();
        // The wake kept the row due with the synthesized live event.
        let lease_p2 = store
            .acquire_job_lease(
                intent_store::COMPLETION_CHILD_JOB_KIND,
                "child-fresh-pending",
                TTL,
                4,
            )
            .await
            .unwrap()
            .unwrap();
        let run_p2 = store.start_job(&lease_p2, HOUR).await.unwrap().unwrap();
        let parsed_p2: serde_json::Value =
            serde_json::from_str(run_p2.payload.as_deref().expect("synth payload")).unwrap();
        assert_eq!(parsed_p2["origin"], "live");
        assert_eq!(parsed_p2["event"]["id"], "ev-synth");
        store
            .finish_job(&lease_p2, JobResult::Done { next: None })
            .await
            .unwrap();
        store.release_lease(lease_p2).await.unwrap();

        store
            .ensure_completion_group_job("group-rec", Duration::ZERO, true)
            .await
            .unwrap();
        store
            .ensure_completion_group_job("group-rec", Duration::ZERO, false)
            .await
            .unwrap();
        let lease_g = store
            .acquire_job_lease(intent_store::COMPLETION_GROUP_JOB_KIND, "group-rec", TTL, 4)
            .await
            .unwrap()
            .unwrap();
        let run_g = store.start_job(&lease_g, HOUR).await.unwrap().unwrap();
        let parsed_g: serde_json::Value =
            serde_json::from_str(run_g.payload.as_deref().expect("group payload")).unwrap();
        assert_eq!(
            parsed_g["origin"], "recovery",
            "live group ensure must not downgrade scheduled recovery payload"
        );
        store
            .finish_job(&lease_g, JobResult::Done { next: None })
            .await
            .unwrap();
        store.release_lease(lease_g).await.unwrap();
    }
);

parity_test!(completion_keyed_kinds_reconcile_deletes_orphans, |store| {
    // Non-orphan completion.child and completion.group rows backed by active
    // watch/group records are retained by reconcile.
    let now = intent_core::now_iso();
    store
        .insert_workspace(&intent_core::Workspace {
            id: intent_core::WorkspaceId::from("ws-keep"),
            title: "Keep".into(),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    store
        .upsert_completion_watch(&intent_store::PersistedCompletionWatch {
            id: "watch-keep".into(),
            parent_workspace_id: intent_core::WorkspaceId::from("ws-keep"),
            child_workspace_id: intent_core::WorkspaceId::from("ws-keep"),
            parent_agent_id: intent_core::AgentId::from("parent-keep"),
            parent_agent_name: "Parent".into(),
            child_agent_id: intent_core::AgentId::from("child-keep"),
            group_id: None,
            report_delivered: false,
            wake_on_attention: false,
            completion_only: false,
            created_at: now.clone(),
        })
        .await
        .unwrap();
    store
        .upsert_delegation_group(&intent_store::PersistedDelegationGroup {
            group_id: "group-keep".into(),
            workspace_id: intent_core::WorkspaceId::from("ws-keep"),
            parent_agent_id: intent_core::AgentId::from("parent-keep"),
            await_mode: "after_all".into(),
            expected_agent_ids: vec![intent_core::AgentId::from("child-keep")],
            completed_agent_ids: vec![],
            deleted_agent_ids: vec![],
            sealed: true,
            delivered: false,
            event_summaries: vec![],
            raw_events_json: vec![],
            created_at: now.clone(),
            updated_at: now,
        })
        .await
        .unwrap();
    store
        .ensure_keyed_job(
            intent_store::COMPLETION_CHILD_JOB_KIND,
            "child-keep",
            Duration::ZERO,
            None,
            Some(r#"{"origin":"live"}"#),
        )
        .await
        .unwrap();
    store
        .ensure_completion_group_job("group-keep", Duration::ZERO, false)
        .await
        .unwrap();

    // Orphan completion.child and completion.group rows with no watch/group
    // are deleted by reconcile; insert_missing is empty (inserts 0).
    store
        .ensure_keyed_job(
            intent_store::COMPLETION_CHILD_JOB_KIND,
            "orphan-child",
            Duration::ZERO,
            None,
            Some(r#"{"origin":"live"}"#),
        )
        .await
        .unwrap();
    store
        .ensure_completion_group_job("orphan-group", Duration::ZERO, true)
        .await
        .unwrap();

    let child_rec = store
        .reconcile_keyed_jobs(&intent_store::COMPLETION_CHILD_KEYED_KIND)
        .await
        .unwrap();
    assert_eq!(child_rec.inserted, 0);
    assert_eq!(child_rec.deleted, 1);
    assert!(store
        .job_status(intent_store::COMPLETION_CHILD_JOB_KIND, "orphan-child")
        .await
        .unwrap()
        .is_none());
    assert!(store
        .job_status(intent_store::COMPLETION_CHILD_JOB_KIND, "child-keep")
        .await
        .unwrap()
        .is_some());

    let group_rec = store
        .reconcile_keyed_jobs(&intent_store::COMPLETION_GROUP_KEYED_KIND)
        .await
        .unwrap();
    assert_eq!(group_rec.inserted, 0);
    assert_eq!(group_rec.deleted, 1);
    assert!(store
        .job_status(intent_store::COMPLETION_GROUP_JOB_KIND, "orphan-group")
        .await
        .unwrap()
        .is_none());
    assert!(store
        .job_status(intent_store::COMPLETION_GROUP_JOB_KIND, "group-keep")
        .await
        .unwrap()
        .is_some());
});

parity_test!(
    delete_keyed_jobs_by_kind_clears_only_matching_kind,
    |store| {
        store
            .ensure_keyed_job(
                intent_store::AGENT_RESUME_JOB_KIND,
                "agent-1",
                Duration::ZERO,
                None,
                None,
            )
            .await
            .unwrap();
        store
            .ensure_keyed_job(
                intent_store::AGENT_RESUME_JOB_KIND,
                "agent-2",
                Duration::ZERO,
                None,
                None,
            )
            .await
            .unwrap();
        store
            .ensure_keyed_job(
                intent_store::COMPLETION_CHILD_JOB_KIND,
                "child-1",
                Duration::ZERO,
                None,
                Some(r#"{"origin":"live"}"#),
            )
            .await
            .unwrap();

        let deleted = store
            .delete_keyed_jobs_by_kind(intent_store::AGENT_RESUME_JOB_KIND)
            .await
            .unwrap();
        assert_eq!(deleted, 2);
        assert!(store
            .job_rows_exist(intent_store::AGENT_RESUME_JOB_KIND, &["agent-1", "agent-2"])
            .await
            .unwrap()
            .is_empty());
        assert!(store
            .job_status(intent_store::COMPLETION_CHILD_JOB_KIND, "child-1")
            .await
            .unwrap()
            .is_some());
    }
);

parity_test!(
    has_pending_completion_recovery_jobs_checks_recovery_origin_only,
    |store| {
        assert!(!store.has_pending_completion_recovery_jobs().await.unwrap());

        // Live completion.child and non-recovery completion.group do not count.
        store
            .ensure_keyed_job(
                intent_store::COMPLETION_CHILD_JOB_KIND,
                "child-live",
                Duration::ZERO,
                None,
                Some(r#"{"origin":"live"}"#),
            )
            .await
            .unwrap();
        store
            .ensure_completion_group_job("group-live", Duration::ZERO, false)
            .await
            .unwrap();
        assert!(!store.has_pending_completion_recovery_jobs().await.unwrap());

        // Malformed JSON payloads must be ignored without throwing a cast error.
        store
            .ensure_keyed_job(
                intent_store::COMPLETION_CHILD_JOB_KIND,
                "child-malformed",
                Duration::ZERO,
                None,
                Some("{not-valid-json"),
            )
            .await
            .unwrap();
        assert!(!store.has_pending_completion_recovery_jobs().await.unwrap());

        // Recovery completion.child counts.
        store
            .ensure_keyed_job(
                intent_store::COMPLETION_CHILD_JOB_KIND,
                "child-rec",
                Duration::ZERO,
                None,
                Some(r#"{"origin":"recovery","watchIds":["w1"]}"#),
            )
            .await
            .unwrap();
        assert!(store.has_pending_completion_recovery_jobs().await.unwrap());

        // Deleting it clears the check.
        assert!(store
            .delete_keyed_job(intent_store::COMPLETION_CHILD_JOB_KIND, "child-rec")
            .await
            .unwrap());
        assert!(!store.has_pending_completion_recovery_jobs().await.unwrap());

        // Recovery completion.group also counts.
        store
            .ensure_completion_group_job("group-rec", Duration::ZERO, true)
            .await
            .unwrap();
        assert!(store.has_pending_completion_recovery_jobs().await.unwrap());

        assert!(store
            .delete_keyed_job(intent_store::COMPLETION_GROUP_JOB_KIND, "group-rec")
            .await
            .unwrap());
        assert!(!store.has_pending_completion_recovery_jobs().await.unwrap());
    }
);

parity_test!(
    reconcile_keyed_jobs_deletes_orphan_agent_resume_rows,
    |store| {
        let ws = intent_core::WorkspaceId::new();
        let now = intent_core::now_iso();
        store
            .insert_workspace(&intent_core::Workspace {
                id: ws.clone(),
                title: "Agent Resume Reconcile".into(),
                created_at: now.clone(),
                updated_at: now.clone(),
                ..Default::default()
            })
            .await
            .unwrap();

        let pending_agent = intent_core::AgentId::from("agent-pending");
        let resolved_agent = intent_core::AgentId::from("agent-resolved");
        for id in [&pending_agent, &resolved_agent] {
            store
                .insert_agent_session(&intent_core::AgentSession {
                    id: id.clone(),
                    workspace_id: ws.clone(),
                    name: id.0.clone(),
                    provider: Some("mock".into()),
                    status: intent_core::AgentStatus::RuntimeIdle,
                    created_at: now.clone(),
                    updated_at: now.clone(),
                    ..Default::default()
                })
                .await
                .unwrap();
            store
                .insert_interrupted_agent(id, &ws, "active", &now)
                .await
                .unwrap();
        }
        assert!(store
            .set_interrupted_resolution(&resolved_agent, "resumed", &now)
            .await
            .unwrap());

        // Seed rows for pending, resolved, and non-existent agents.
        for key in [
            pending_agent.0.as_str(),
            resolved_agent.0.as_str(),
            "agent-gone",
        ] {
            store
                .ensure_keyed_job(
                    intent_store::AGENT_RESUME_JOB_KIND,
                    key,
                    Duration::ZERO,
                    None,
                    None,
                )
                .await
                .unwrap();
        }

        let rec = store
            .reconcile_keyed_jobs(&intent_store::AGENT_RESUME_KEYED_KIND)
            .await
            .unwrap();
        assert_eq!(rec.inserted, 0, "agent.resume never auto-inserts");
        assert_eq!(rec.deleted, 2, "resolved and missing agents are pruned");
        let remaining = store
            .job_rows_exist(
                intent_store::AGENT_RESUME_JOB_KIND,
                &[
                    pending_agent.0.as_str(),
                    resolved_agent.0.as_str(),
                    "agent-gone",
                ],
            )
            .await
            .unwrap();
        assert_eq!(
            remaining,
            std::collections::HashSet::from([pending_agent.0])
        );
    }
);

parity_test!(
    job_test_clock_advances_tokio_and_all_jobs_together,
    |store| {
        let kind_a = "test.clock_a";
        let kind_b = "test.clock_b";
        let kinds = &[kind_a, kind_b];
        store
            .ensure_keyed_job(kind_a, "k1", Duration::from_secs(60), Some(HOUR), None)
            .await
            .unwrap();
        store
            .ensure_keyed_job(kind_b, "k2", Duration::from_secs(120), Some(HOUR), None)
            .await
            .unwrap();
        // Run and finish a third job so `last_finished_at` (`since_finished`) is set.
        store
            .ensure_keyed_job(kind_a, "done", Duration::ZERO, Some(HOUR), None)
            .await
            .unwrap();
        let lease = store
            .acquire_job_lease(kind_a, "done", TTL, 4)
            .await
            .unwrap()
            .unwrap();
        store.start_job(&lease, HOUR).await.unwrap().unwrap();
        store
            .finish_job(&lease, JobResult::Done { next: Some(HOUR) })
            .await
            .unwrap();
        store.release_lease(lease).await.unwrap();

        // Start a fourth job and schedule a future wake (`wake_due_at`) on it.
        store
            .ensure_keyed_job(kind_b, "woken", Duration::ZERO, None, None)
            .await
            .unwrap();
        let wlease = store
            .acquire_job_lease(kind_b, "woken", HOUR, 4)
            .await
            .unwrap()
            .unwrap();
        store.start_job(&wlease, HOUR).await.unwrap().unwrap();
        assert!(store
            .pull_job_due(kind_b, "woken", Duration::from_secs(90))
            .await
            .unwrap());

        let clock = intent_store::JobTestClock::start(store.clone());
        let t0 = tokio::time::Instant::now();
        assert_eq!(clock.advance(Duration::ZERO).await.unwrap(), 0);
        assert!(store.due_jobs(kinds, 10).await.unwrap().is_empty());

        let shifted = clock.advance(Duration::from_secs(65)).await.unwrap();
        assert!(
            shifted >= 4,
            "expected at least 4 job rows shifted, got {shifted}"
        );
        assert_eq!(
            tokio::time::Instant::now().saturating_duration_since(t0),
            Duration::from_secs(65)
        );
        let due = store.due_jobs(kinds, 10).await.unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!((due[0].kind.as_str(), due[0].key.as_str()), (kind_a, "k1"));

        let done_status = store.job_status(kind_a, "done").await.unwrap().unwrap();
        assert!(
            done_status.since_finished.unwrap() >= Duration::from_secs(60),
            "last_finished_at advanced with clock: {:?}",
            done_status.since_finished
        );

        clock.advance(Duration::from_secs(60)).await.unwrap();
        assert_eq!(
            tokio::time::Instant::now().saturating_duration_since(t0),
            Duration::from_secs(125)
        );
        // Finish the running woken job now that 125s passed: its `wake_due_at`
        // (originally +90s) was shifted with the clock so the row is immediately due.
        store
            .finish_job(&wlease, JobResult::Done { next: None })
            .await
            .unwrap();
        store.release_lease(wlease).await.unwrap();
        let woken_status = store.job_status(kind_b, "woken").await.unwrap().unwrap();
        assert_eq!(
            woken_status.due_in,
            Duration::ZERO,
            "wake_due_at shifted with clock"
        );

        let due = store.due_jobs(kinds, 10).await.unwrap();
        let due_keys: Vec<(&str, &str)> = due
            .iter()
            .map(|d| (d.kind.as_str(), d.key.as_str()))
            .collect();
        assert!(due_keys.contains(&(kind_a, "k1")));
        assert!(due_keys.contains(&(kind_b, "k2")));
        assert!(due_keys.contains(&(kind_b, "woken")));
        drop(clock);
    }
);

parity_test!(
    make_job_due_before_and_in_order_override_key_sort_order,
    |store| {
        let kind = "test.order";
        let kind_b = "test.order_b";
        for key in ["aaa", "mmm", "zzz"] {
            store
                .ensure_keyed_job(kind, key, Duration::ZERO, Some(HOUR), None)
                .await
                .unwrap();
        }
        // Make "zzz" strictly due before "aaa" despite lexicographic key order.
        store
            .make_job_due_before((kind, "zzz"), (kind, "aaa"))
            .await
            .unwrap();
        let due = store.due_jobs(&[kind], 10).await.unwrap();
        let pos = |k: &str| due.iter().position(|d| d.key == k).unwrap();
        assert!(pos("zzz") < pos("aaa"), "zzz must run before aaa: {due:?}");

        // Order all three opposite to lexicographic key order.
        store
            .make_jobs_due_in_order(&[(kind, "zzz"), (kind, "mmm"), (kind, "aaa")])
            .await
            .unwrap();
        let ordered: Vec<String> = store
            .due_jobs(&[kind], 10)
            .await
            .unwrap()
            .into_iter()
            .map(|d| d.key)
            .collect();
        assert_eq!(ordered, vec!["zzz", "mmm", "aaa"]);
        let fair: Vec<String> = store
            .due_jobs_fair(&[kind], 10)
            .await
            .unwrap()
            .into_iter()
            .map(|d| d.key)
            .collect();
        assert_eq!(fair, vec!["zzz", "mmm", "aaa"]);

        // Future job ordered before an earlier future job moves only `earlier`.
        store
            .ensure_keyed_job(kind_b, "later", Duration::from_secs(30), Some(HOUR), None)
            .await
            .unwrap();
        store
            .ensure_keyed_job(
                kind_b,
                "earlier",
                Duration::from_secs(120),
                Some(HOUR),
                None,
            )
            .await
            .unwrap();
        store
            .make_job_due_before((kind_b, "earlier"), (kind_b, "later"))
            .await
            .unwrap();
        let later_st = store.job_status(kind_b, "later").await.unwrap().unwrap();
        let earlier_st = store.job_status(kind_b, "earlier").await.unwrap().unwrap();
        assert!(
            earlier_st.due_in < later_st.due_in,
            "earlier ({:?}) must be due before later ({:?})",
            earlier_st.due_in,
            later_st.due_in
        );
        assert!(
            later_st.due_in > Duration::from_secs(15),
            "later job was not pushed back: {:?}",
            later_st.due_in
        );

        // Error cases: self-ordering, duplicates, missing rows.
        assert!(matches!(
            store
                .make_job_due_before((kind, "aaa"), (kind, "aaa"))
                .await,
            Err(intent_core::Error::InvalidParams(_))
        ));
        assert!(matches!(
            store
                .make_jobs_due_in_order(&[(kind, "aaa"), (kind, "mmm"), (kind, "aaa")])
                .await,
            Err(intent_core::Error::InvalidParams(_))
        ));
        assert!(matches!(
            store
                .make_job_due_before((kind, "missing"), (kind, "aaa"))
                .await,
            Err(intent_core::Error::NotFound(_))
        ));
        assert!(matches!(
            store
                .make_job_due_before((kind, "aaa"), (kind, "missing"))
                .await,
            Err(intent_core::Error::NotFound(_))
        ));
    }
);

#[tokio::test(start_paused = true)]
async fn job_test_clock_from_paused_advances_both_clocks() {
    let dir = tempfile::tempdir().unwrap();
    // Keep paused Tokio time from auto-advancing past sqlx's acquire timeout
    // while SQLite opens on a blocking thread before the clock is attached.
    let open_guard = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });
    let store = Store::open(&dir.path().join("store.db")).await.unwrap();
    // The clock's keeper takes over from `open_guard` before the first store
    // call: a write in between waits on SQLite with the runtime idle, and the
    // jump to the acquire timeout fails it under load.
    let clock = intent_store::JobTestClock::from_paused(store.clone());
    open_guard.abort();
    store
        .ensure_keyed_job(
            "test.paused",
            "k",
            Duration::from_secs(30),
            Some(HOUR),
            None,
        )
        .await
        .unwrap();
    let t0 = tokio::time::Instant::now();
    clock.advance(Duration::from_secs(35)).await.unwrap();
    assert_eq!(
        tokio::time::Instant::now().saturating_duration_since(t0),
        Duration::from_secs(35)
    );
    let due = store.due_jobs(&["test.paused"], 10).await.unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].key, "k");
}

#[tokio::test]
async fn job_test_clock_and_order_are_tenant_isolated() {
    let Some(db) = crate::harness::test_db(false).await else {
        return;
    };
    let store_a = crate::harness::open(&db, "tenant-a").await;
    let store_b = crate::harness::open(&db, "tenant-b").await;
    for store in [&store_a, &store_b] {
        store
            .ensure_keyed_job("test.iso", "first", HOUR, Some(HOUR), None)
            .await
            .unwrap();
        store
            .ensure_keyed_job("test.iso", "second", HOUR, Some(HOUR), None)
            .await
            .unwrap();
    }
    let clock_a = intent_store::JobTestClock::start(store_a.clone());
    clock_a
        .make_due_before(("test.iso", "second"), ("test.iso", "first"))
        .await
        .unwrap();
    clock_a
        .advance(HOUR + Duration::from_secs(5))
        .await
        .unwrap();
    drop(clock_a);

    let due_a: Vec<String> = store_a
        .due_jobs(&["test.iso"], 10)
        .await
        .unwrap()
        .into_iter()
        .map(|d| d.key)
        .collect();
    assert_eq!(due_a, vec!["second", "first"]);
    assert!(
        store_b
            .due_jobs(&["test.iso"], 10)
            .await
            .unwrap()
            .is_empty(),
        "tenant B's jobs must remain untouched"
    );
    let b_status = store_b
        .job_status("test.iso", "first")
        .await
        .unwrap()
        .unwrap();
    assert!(
        b_status.due_in > Duration::from_secs(3000),
        "tenant B's due_in must stay near HOUR, got {:?}",
        b_status.due_in
    );
}
