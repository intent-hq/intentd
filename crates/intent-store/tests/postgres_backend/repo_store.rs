//! Postgres tests for the repository service tables and CAS ref store
//! (`repo_store.rs`, A3d-R3).

use std::time::Duration;

use intent_core::Error;
use intent_store::postgres::{
    tenant_placement_kind, CommitPushOutcome, CreateRepoWithStateOutcome, EnsureRepository,
    EnsureRepositoryOutcome, InsertPackOutcome, NewRepositoryPack, PlacementKind, PostgresOptions,
    RefConflict, RefExpectation, RefUpdate, RefUpdateOutcome, RepositoryState, RepositoryStore,
    TenantId, REPOSITORY_SERVICE_GRANTS,
};
use intent_store::{OrchestratorOnly, Store};

use crate::harness::test_db;

fn tid(tenant: &str) -> TenantId {
    TenantId::new(tenant).unwrap()
}

#[track_caller]
fn assert_denied<T: std::fmt::Debug>(res: Result<T, sqlx::Error>, what: &str) {
    match res {
        Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some("42501") => {}
        other => panic!("expected 42501 insufficient_privilege for {what}, got {other:?}"),
    }
}

fn sample_repo(repo_id: &str, hub_key: &str) -> EnsureRepository {
    EnsureRepository {
        repo_id: repo_id.to_owned(),
        provider: "github".to_owned(),
        host: "github.com".to_owned(),
        owner: "intent-hq".to_owned(),
        name: "intent".to_owned(),
        hub_key: hub_key.to_owned(),
        remote_url: "https://github.com/intent-hq/intent.git".to_owned(),
        default_branch: Some("main".to_owned()),
    }
}

async fn claim_tenant_epoch(
    db: &crate::harness::TestDb,
    tenant: &TenantId,
    instance: &str,
) -> (Store, i64) {
    let (store, lease) = Store::open_postgres_owned(
        db.app.clone(),
        tenant.clone(),
        PostgresOptions::default(),
        instance,
        Duration::from_secs(60),
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("claim tenant");
    (store, lease.epoch)
}

#[tokio::test]
async fn ensure_repository_is_idempotent_by_tenant_and_hub_key() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let store = RepositoryStore::new(db.app.clone());
    let tenant = tid("trepo00000001");

    let first = store
        .ensure_repository(&tenant, &sample_repo("repo-1", "hub-abc"), None)
        .await
        .expect("create repository");
    let EnsureRepositoryOutcome::Created(created) = first else {
        panic!("expected Created, got {first:?}");
    };
    assert_eq!(created.tenant_id, tenant.as_str());
    assert_eq!(created.repo_id, "repo-1");
    assert_eq!(created.hub_key, "hub-abc");
    assert_eq!(created.bytes_stored, 0);
    assert_eq!(created.state, RepositoryState::Ready);

    // Calling ensure again with the same hub_key returns the existing row
    // even if a fresh random repo_id is proposed.
    let second = store
        .ensure_repository(&tenant, &sample_repo("repo-2", "hub-abc"), None)
        .await
        .expect("ensure existing");
    let EnsureRepositoryOutcome::Existing(existing) = second else {
        panic!("expected Existing, got {second:?}");
    };
    assert_eq!(existing.repo_id, "repo-1");
    assert_eq!(existing.hub_key, "hub-abc");

    let by_id = store
        .get_repository(&tenant, "repo-1")
        .await
        .expect("get_repository")
        .expect("exists");
    assert_eq!(by_id.repo_id, "repo-1");

    let by_hub = store
        .get_repository_by_hub_key(&tenant, "hub-abc")
        .await
        .expect("get_repository_by_hub_key")
        .expect("exists");
    assert_eq!(by_hub.repo_id, "repo-1");
}

#[tokio::test]
async fn list_insert_and_retire_packs_updates_bytes_stored() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let store = RepositoryStore::new(db.app.clone());
    let tenant = tid("trepopack0001");
    store
        .ensure_repository(&tenant, &sample_repo("repo-1", "hub-1"), None)
        .await
        .unwrap();

    let p1 = NewRepositoryPack {
        pack_sha: "aaaa1111".to_owned(),
        bytes: 1_000,
        objects: 10,
        generation: 0,
    };
    let p2 = NewRepositoryPack {
        pack_sha: "bbbb2222".to_owned(),
        bytes: 2_500,
        objects: 25,
        generation: 0,
    };

    assert!(matches!(
        store
            .insert_pack(&tenant, "repo-1", &p1, None)
            .await
            .unwrap(),
        InsertPackOutcome::Inserted(_)
    ));
    // Re-inserting the same pack_sha is idempotent and does not double-count bytes.
    assert!(matches!(
        store
            .insert_pack(&tenant, "repo-1", &p1, None)
            .await
            .unwrap(),
        InsertPackOutcome::AlreadyExists(_)
    ));
    assert!(matches!(
        store
            .insert_pack(&tenant, "repo-1", &p2, None)
            .await
            .unwrap(),
        InsertPackOutcome::Inserted(_)
    ));

    let live = store.list_live_packs(&tenant, "repo-1").await.unwrap();
    assert_eq!(live.len(), 2);
    assert_eq!(
        store
            .get_repository(&tenant, "repo-1")
            .await
            .unwrap()
            .unwrap()
            .bytes_stored,
        3_500
    );

    // Compact p1 + p2 into p3 atomically.
    let p3 = NewRepositoryPack {
        pack_sha: "cccc3333".to_owned(),
        bytes: 3_000,
        objects: 32,
        generation: 1,
    };
    let retired = store
        .retire_packs(
            &tenant,
            "repo-1",
            &["aaaa1111".to_owned(), "bbbb2222".to_owned()],
            Some(&p3),
        )
        .await
        .unwrap();
    assert_eq!(retired, 2);

    let live_after = store.list_live_packs(&tenant, "repo-1").await.unwrap();
    assert_eq!(live_after.len(), 1);
    assert_eq!(live_after[0].pack_sha, "cccc3333");
    assert_eq!(
        store
            .get_repository(&tenant, "repo-1")
            .await
            .unwrap()
            .unwrap()
            .bytes_stored,
        3_000
    );
}

#[tokio::test]
async fn cas_conflict_and_create_only_on_existing_ref() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let store = RepositoryStore::new(db.app.clone());
    let tenant = tid("trepocas00001");
    let (_owned, epoch) = claim_tenant_epoch(&db, &tenant, "srv-1").await;
    store
        .ensure_repository(&tenant, &sample_repo("repo-1", "hub-1"), None)
        .await
        .unwrap();

    // Create-only succeeds when absent.
    let created = store
        .update_refs(
            &tenant,
            "repo-1",
            epoch,
            &[RefUpdate {
                name: "refs/heads/main".to_owned(),
                expected: RefExpectation::Absent,
                new_target: Some("1111111111111111111111111111111111111111".to_owned()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(created, RefUpdateOutcome::Applied);

    // Create-only on existing ref conflicts and preserves the current target.
    let dup = store
        .update_refs(
            &tenant,
            "repo-1",
            epoch,
            &[RefUpdate {
                name: "refs/heads/main".to_owned(),
                expected: RefExpectation::Absent,
                new_target: Some("2222222222222222222222222222222222222222".to_owned()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        dup,
        RefUpdateOutcome::Conflict(RefConflict {
            name: "refs/heads/main".to_owned(),
            expected: RefExpectation::Absent,
            actual: Some("1111111111111111111111111111111111111111".to_owned()),
        })
    );

    // Exact CAS mismatch conflicts and writes nothing.
    let mismatch = store
        .update_refs(
            &tenant,
            "repo-1",
            epoch,
            &[RefUpdate {
                name: "refs/heads/main".to_owned(),
                expected: RefExpectation::Exact(
                    "9999999999999999999999999999999999999999".to_owned(),
                ),
                new_target: Some("3333333333333333333333333333333333333333".to_owned()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        mismatch,
        RefUpdateOutcome::Conflict(RefConflict {
            name: "refs/heads/main".to_owned(),
            expected: RefExpectation::Exact("9999999999999999999999999999999999999999".to_owned(),),
            actual: Some("1111111111111111111111111111111111111111".to_owned()),
        })
    );

    // Exact CAS match updates the ref.
    let ok = store
        .update_refs(
            &tenant,
            "repo-1",
            epoch,
            &[RefUpdate {
                name: "refs/heads/main".to_owned(),
                expected: RefExpectation::Exact(
                    "1111111111111111111111111111111111111111".to_owned(),
                ),
                new_target: Some("2222222222222222222222222222222222222222".to_owned()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(ok, RefUpdateOutcome::Applied);

    let refs = store
        .list_refs_by_prefix(&tenant, "repo-1", "refs/heads/")
        .await
        .unwrap();
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].target, "2222222222222222222222222222222222222222");
}

#[tokio::test]
async fn multi_ref_update_is_all_or_nothing_on_conflict() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let store = RepositoryStore::new(db.app.clone());
    let tenant = tid("trepoatom0001");
    let (_owned, epoch) = claim_tenant_epoch(&db, &tenant, "srv-1").await;

    // verify_lease succeeds for the active epoch and rejects a stale epoch.
    store.verify_lease(&tenant, epoch).await.unwrap();
    let stale_err = store.verify_lease(&tenant, epoch - 1).await.unwrap_err();
    assert!(matches!(stale_err, Error::NotOwner(_)), "got {stale_err:?}");
    store
        .ensure_repository(&tenant, &sample_repo("repo-1", "hub-1"), None)
        .await
        .unwrap();

    // Seed home/head.
    assert_eq!(
        store
            .update_refs(
                &tenant,
                "repo-1",
                epoch,
                &[RefUpdate {
                    name: "refs/intent/ws/w1/home/head".to_owned(),
                    expected: RefExpectation::Absent,
                    new_target: Some("aaaa".to_owned()),
                }],
            )
            .await
            .unwrap(),
        RefUpdateOutcome::Applied
    );

    // Batch: create a new pin (would succeed) AND CAS home/head with wrong expected oid.
    let outcome = store
        .update_refs(
            &tenant,
            "repo-1",
            epoch,
            &[
                RefUpdate {
                    name: "refs/intent/ws/w1/home/rewritten/aaaa".to_owned(),
                    expected: RefExpectation::Absent,
                    new_target: Some("aaaa".to_owned()),
                },
                RefUpdate {
                    name: "refs/intent/ws/w1/home/head".to_owned(),
                    expected: RefExpectation::Exact("stale".to_owned()),
                    new_target: Some("bbbb".to_owned()),
                },
            ],
        )
        .await
        .unwrap();
    assert!(matches!(outcome, RefUpdateOutcome::Conflict(_)));

    // Neither ref changed!
    let refs = store
        .list_refs_by_prefix(&tenant, "repo-1", "refs/intent/ws/w1/")
        .await
        .unwrap();
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].name, "refs/intent/ws/w1/home/head");
    assert_eq!(refs[0].target, "aaaa");

    // Now with the right expectation, both commit together.
    let applied = store
        .update_refs(
            &tenant,
            "repo-1",
            epoch,
            &[
                RefUpdate {
                    name: "refs/intent/ws/w1/home/rewritten/aaaa".to_owned(),
                    expected: RefExpectation::Absent,
                    new_target: Some("aaaa".to_owned()),
                },
                RefUpdate {
                    name: "refs/intent/ws/w1/home/head".to_owned(),
                    expected: RefExpectation::Exact("aaaa".to_owned()),
                    new_target: Some("bbbb".to_owned()),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(applied, RefUpdateOutcome::Applied);

    let deleted = store
        .delete_refs_by_prefix(&tenant, "repo-1", "refs/intent/ws/w1/", Some(epoch))
        .await
        .unwrap();
    assert_eq!(deleted, 2);
    assert!(store
        .list_refs_by_prefix(&tenant, "repo-1", "refs/intent/ws/w1/")
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn stale_or_released_tenant_lease_fence_is_refused() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let store = RepositoryStore::new(db.app.clone());
    let tenant = tid("trepofence001");
    store
        .ensure_repository(&tenant, &sample_repo("repo-1", "hub-1"), None)
        .await
        .unwrap();

    // Unclaimed tenant: epoch 1 is refused with NotOwner.
    let err = store
        .update_refs(
            &tenant,
            "repo-1",
            1,
            &[RefUpdate {
                name: "refs/heads/main".to_owned(),
                expected: RefExpectation::Any,
                new_target: Some("aaaa".to_owned()),
            }],
        )
        .await
        .expect_err("unclaimed tenant must refuse");
    assert!(matches!(err, Error::NotOwner(_)), "got {err:?}");

    // Claim at epoch 1, then release and let srv-2 claim at epoch 2.
    let (owned1, epoch1) = claim_tenant_epoch(&db, &tenant, "srv-1").await;
    assert_eq!(epoch1, 1);
    assert_eq!(
        store
            .update_refs(
                &tenant,
                "repo-1",
                epoch1,
                &[RefUpdate {
                    name: "refs/heads/main".to_owned(),
                    expected: RefExpectation::Absent,
                    new_target: Some("aaaa".to_owned()),
                }],
            )
            .await
            .unwrap(),
        RefUpdateOutcome::Applied
    );

    owned1.tenant_fence().expect("claimed").fire("stopping");
    owned1.release_tenant_lease(epoch1).await.unwrap();

    // Released lease: epoch1 is refused even before a new holder claims.
    let err_released = store
        .update_refs(
            &tenant,
            "repo-1",
            epoch1,
            &[RefUpdate {
                name: "refs/heads/main".to_owned(),
                expected: RefExpectation::Exact("aaaa".to_owned()),
                new_target: Some("bbbb".to_owned()),
            }],
        )
        .await
        .expect_err("released lease must refuse");
    assert!(
        matches!(err_released, Error::NotOwner(_)),
        "got {err_released:?}"
    );

    // srv-2 claims epoch 2; stale epoch 1 is still refused, epoch 2 succeeds.
    let (_owned2, epoch2) = claim_tenant_epoch(&db, &tenant, "srv-2").await;
    assert_eq!(epoch2, 2);

    let err_stale = store
        .update_refs(
            &tenant,
            "repo-1",
            epoch1,
            &[RefUpdate {
                name: "refs/heads/main".to_owned(),
                expected: RefExpectation::Exact("aaaa".to_owned()),
                new_target: Some("bbbb".to_owned()),
            }],
        )
        .await
        .expect_err("stale epoch must refuse");
    assert!(matches!(err_stale, Error::NotOwner(_)), "got {err_stale:?}");

    assert_eq!(
        store
            .update_refs(
                &tenant,
                "repo-1",
                epoch2,
                &[RefUpdate {
                    name: "refs/heads/main".to_owned(),
                    expected: RefExpectation::Exact("aaaa".to_owned()),
                    new_target: Some("bbbb".to_owned()),
                }],
            )
            .await
            .unwrap(),
        RefUpdateOutcome::Applied
    );

    // Expired lease: epoch2 is refused once expires_at <= clock_timestamp().
    sqlx::query(
        "UPDATE lease SET expires_at = clock_timestamp() - interval '1 second' \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
    )
    .bind(tenant.as_str())
    .execute(&db.admin)
    .await
    .unwrap();
    let err_expired = store
        .update_refs(
            &tenant,
            "repo-1",
            epoch2,
            &[RefUpdate {
                name: "refs/heads/main".to_owned(),
                expected: RefExpectation::Exact("bbbb".to_owned()),
                new_target: Some("cccc".to_owned()),
            }],
        )
        .await
        .expect_err("expired lease must refuse");
    assert!(
        matches!(err_expired, Error::NotOwner(_)),
        "got {err_expired:?}"
    );
}

#[tokio::test]
async fn cross_tenant_isolation_hides_and_protects_other_tenants_repos() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let store = RepositoryStore::new(db.app.clone());
    let t1 = tid("trepoiso00001");
    let t2 = tid("trepoiso00002");
    let (_owned1, epoch1) = claim_tenant_epoch(&db, &t1, "srv-1").await;
    let (_owned2, epoch2) = claim_tenant_epoch(&db, &t2, "srv-1").await;

    store
        .ensure_repository(&t1, &sample_repo("shared-id", "hub-same"), None)
        .await
        .unwrap();
    store
        .insert_pack(
            &t1,
            "shared-id",
            &NewRepositoryPack {
                pack_sha: "pack-t1".to_owned(),
                bytes: 512,
                objects: 5,
                generation: 0,
            },
            None,
        )
        .await
        .unwrap();
    store
        .update_refs(
            &t1,
            "shared-id",
            epoch1,
            &[RefUpdate {
                name: "refs/heads/main".to_owned(),
                expected: RefExpectation::Absent,
                new_target: Some("t1-sha".to_owned()),
            }],
        )
        .await
        .unwrap();

    // Tenant 2 sees nothing for tenant 1's repo_id or hub_key.
    assert!(store
        .get_repository(&t2, "shared-id")
        .await
        .unwrap()
        .is_none());
    assert!(store
        .get_repository_by_hub_key(&t2, "hub-same")
        .await
        .unwrap()
        .is_none());
    assert!(store
        .list_live_packs(&t2, "shared-id")
        .await
        .unwrap()
        .is_empty());
    assert!(store
        .list_refs_by_prefix(&t2, "shared-id", "")
        .await
        .unwrap()
        .is_empty());

    // Tenant 2 cannot update refs on tenant 1's repo_id.
    let err = store
        .update_refs(
            &t2,
            "shared-id",
            epoch2,
            &[RefUpdate {
                name: "refs/heads/main".to_owned(),
                expected: RefExpectation::Any,
                new_target: Some("t2-evil".to_owned()),
            }],
        )
        .await
        .expect_err("cross-tenant update must fail");
    assert!(matches!(err, Error::NotFound(_)), "got {err:?}");

    // Tenant 2 can create its own repo with the same repo_id and hub_key without colliding.
    let created_t2 = store
        .ensure_repository(&t2, &sample_repo("shared-id", "hub-same"), None)
        .await
        .unwrap();
    assert!(matches!(created_t2, EnsureRepositoryOutcome::Created(_)));

    // Deleting refs in tenant 2 leaves tenant 1 untouched.
    assert_eq!(
        store
            .delete_refs_by_prefix(&t2, "shared-id", "refs/", Some(epoch2))
            .await
            .unwrap(),
        0
    );
    let t1_refs = store
        .list_refs_by_prefix(&t1, "shared-id", "refs/")
        .await
        .unwrap();
    assert_eq!(t1_refs.len(), 1);
    assert_eq!(t1_refs[0].target, "t1-sha");
}

#[tokio::test]
async fn quota_lock_enforces_repo_count_and_byte_caps_under_concurrency() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let store = RepositoryStore::new(db.app.clone());
    let tenant = tid("trepoquota001");

    // Concurrent ensure_repository calls racing at cap = 2.
    let mut set = tokio::task::JoinSet::new();
    for i in 0..5 {
        let s = store.clone();
        let t = tenant.clone();
        set.spawn(async move {
            s.ensure_repository(
                &t,
                &sample_repo(&format!("repo-{i}"), &format!("hub-{i}")),
                Some(2),
            )
            .await
            .unwrap()
        });
    }
    let mut results = Vec::new();
    while let Some(res) = set.join_next().await {
        results.push(res.unwrap());
    }
    let created = results
        .iter()
        .filter(|r| matches!(r, EnsureRepositoryOutcome::Created(_)))
        .count();
    let refused = results
        .iter()
        .filter(|r| matches!(r, EnsureRepositoryOutcome::QuotaExceeded { .. }))
        .count();
    assert_eq!(created, 2);
    assert_eq!(refused, 3);

    // Concurrent insert_pack calls racing at byte cap = 2_000 (each pack 1_000 bytes).
    let winner_repo_id = results
        .iter()
        .find_map(|r| match r {
            EnsureRepositoryOutcome::Created(rec) => Some(rec.repo_id.clone()),
            _ => None,
        })
        .unwrap();

    let mut pack_set = tokio::task::JoinSet::new();
    for i in 0..5 {
        let s = store.clone();
        let t = tenant.clone();
        let rid = winner_repo_id.clone();
        pack_set.spawn(async move {
            s.insert_pack(
                &t,
                &rid,
                &NewRepositoryPack {
                    pack_sha: format!("pack-{i:04}"),
                    bytes: 1_000,
                    objects: 10,
                    generation: 0,
                },
                Some(2_000),
            )
            .await
            .unwrap()
        });
    }
    let mut pack_results = Vec::new();
    while let Some(res) = pack_set.join_next().await {
        pack_results.push(res.unwrap());
    }
    let inserted = pack_results
        .iter()
        .filter(|r| matches!(r, InsertPackOutcome::Inserted(_)))
        .count();
    let pack_refused = pack_results
        .iter()
        .filter(|r| matches!(r, InsertPackOutcome::QuotaExceeded { .. }))
        .count();
    assert_eq!(inserted, 2);
    assert_eq!(pack_refused, 3);

    let usage = store.quota_usage(&tenant).await.unwrap();
    assert_eq!(usage.active_repos, 2);
    assert_eq!(usage.used_bytes, 2_000);
}

#[tokio::test]
async fn the_documented_grants_are_enough_for_repository_store_and_deny_other_tables() {
    let Some(db) = test_db(false).await else {
        return;
    };
    sqlx::raw_sql(
        "DO $$ BEGIN CREATE ROLE intent_store_test_repos NOSUPERUSER NOLOGIN; \
         EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$",
    )
    .execute(&db.admin)
    .await
    .unwrap();
    let grants = REPOSITORY_SERVICE_GRANTS.join(" TO intent_store_test_repos; ");
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "GRANT USAGE ON SCHEMA public TO intent_store_test_repos; \
         {grants} TO intent_store_test_repos;"
    )))
    .execute(&db.admin)
    .await
    .unwrap();

    let narrow = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::raw_sql("SET ROLE intent_store_test_repos")
                    .execute(&mut *conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&db.url)
        .await
        .unwrap();

    let tenant = tid("trepogrant001");
    let (_owned, epoch) = claim_tenant_epoch(&db, &tenant, "srv-1").await;
    let store = RepositoryStore::new(narrow.clone());

    assert!(matches!(
        store
            .ensure_repository(&tenant, &sample_repo("repo-1", "hub-1"), Some(10))
            .await
            .unwrap(),
        EnsureRepositoryOutcome::Created(_)
    ));
    assert!(matches!(
        store
            .insert_pack(
                &tenant,
                "repo-1",
                &NewRepositoryPack {
                    pack_sha: "pack-1".to_owned(),
                    bytes: 400,
                    objects: 4,
                    generation: 0,
                },
                Some(10_000),
            )
            .await
            .unwrap(),
        InsertPackOutcome::Inserted(_)
    ));
    assert_eq!(
        store
            .update_refs(
                &tenant,
                "repo-1",
                epoch,
                &[RefUpdate {
                    name: "refs/heads/main".to_owned(),
                    expected: RefExpectation::Absent,
                    new_target: Some("aaaa".to_owned()),
                }],
            )
            .await
            .unwrap(),
        RefUpdateOutcome::Applied
    );
    assert_eq!(
        store
            .list_refs_by_prefix(&tenant, "repo-1", "refs/")
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store
            .retire_packs(&tenant, "repo-1", &["pack-1".to_owned()], None)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .delete_refs_by_prefix(&tenant, "repo-1", "refs/", Some(epoch))
            .await
            .unwrap(),
        1
    );
    assert_eq!(store.quota_usage(&tenant).await.unwrap().active_repos, 1);

    // The narrow role must be denied access with SQLSTATE 42501
    // (insufficient_privilege) on sensitive tables and non-granted lease writes.
    assert_denied(
        sqlx::query("SELECT 1 FROM tenant_secrets LIMIT 1")
            .fetch_optional(&narrow)
            .await,
        "SELECT tenant_secrets",
    );
    assert_denied(
        sqlx::query("SELECT 1 FROM tenant_writer LIMIT 1")
            .fetch_optional(&narrow)
            .await,
        "SELECT tenant_writer",
    );
    assert_denied(
        sqlx::query("SELECT 1 FROM workspace LIMIT 1")
            .fetch_optional(&narrow)
            .await,
        "SELECT workspace",
    );
    assert_denied(
        sqlx::query("SELECT acquired_at FROM lease LIMIT 1")
            .fetch_optional(&narrow)
            .await,
        "SELECT lease.acquired_at",
    );
    assert_denied(
        sqlx::query(
            "UPDATE lease SET holder = 'evil' WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
        )
        .bind(tenant.as_str())
        .execute(&narrow)
        .await,
        "UPDATE lease",
    );
}

#[tokio::test]
async fn edge_cases_retire_packs_deleting_repo_and_ref_expectations() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let store = RepositoryStore::new(db.app.clone());
    let tenant = tid("trepoedge0001");
    let (_owned, epoch) = claim_tenant_epoch(&db, &tenant, "srv-1").await;
    store
        .ensure_repository(&tenant, &sample_repo("repo-1", "hub-1"), None)
        .await
        .unwrap();

    // Negative pack counts and missing repo are rejected.
    assert!(matches!(
        store
            .insert_pack(
                &tenant,
                "repo-1",
                &NewRepositoryPack {
                    pack_sha: "bad".to_owned(),
                    bytes: -1,
                    objects: 1,
                    generation: 0,
                },
                None,
            )
            .await,
        Err(Error::InvalidParams(_))
    ));
    assert!(matches!(
        store
            .insert_pack(
                &tenant,
                "missing-repo",
                &NewRepositoryPack {
                    pack_sha: "p1".to_owned(),
                    bytes: 10,
                    objects: 1,
                    generation: 0,
                },
                None,
            )
            .await,
        Err(Error::NotFound(_))
    ));

    // Seed p1, then retire it.
    let p1 = NewRepositoryPack {
        pack_sha: "p1".to_owned(),
        bytes: 100,
        objects: 2,
        generation: 0,
    };
    store
        .insert_pack(&tenant, "repo-1", &p1, None)
        .await
        .unwrap();

    // Replacement cannot also be in pack_shas to retire.
    assert!(matches!(
        store
            .retire_packs(&tenant, "repo-1", &["p1".to_owned()], Some(&p1))
            .await,
        Err(Error::InvalidParams(_))
    ));

    // Retire p1, then attempt to use the already-retired p1 as replacement.
    assert_eq!(
        store
            .retire_packs(&tenant, "repo-1", &["p1".to_owned()], None)
            .await
            .unwrap(),
        1
    );
    assert!(matches!(
        store.retire_packs(&tenant, "repo-1", &[], Some(&p1)).await,
        Err(Error::InvalidParams(_))
    ));

    // update_refs edge cases: duplicate names, non-positive epoch, Exact on
    // absent ref, Any upsert/delete, Exact delete, empty batch.
    assert!(matches!(
        store
            .update_refs(
                &tenant,
                "repo-1",
                epoch,
                &[
                    RefUpdate {
                        name: "refs/heads/a".to_owned(),
                        expected: RefExpectation::Any,
                        new_target: Some("1111".to_owned()),
                    },
                    RefUpdate {
                        name: "refs/heads/a".to_owned(),
                        expected: RefExpectation::Any,
                        new_target: Some("2222".to_owned()),
                    },
                ],
            )
            .await,
        Err(Error::InvalidParams(_))
    ));
    assert!(matches!(
        store.update_refs(&tenant, "repo-1", 0, &[]).await,
        Err(Error::NotOwner(_))
    ));
    assert_eq!(
        store
            .update_refs(&tenant, "repo-1", epoch, &[])
            .await
            .unwrap(),
        RefUpdateOutcome::Applied
    );
    assert_eq!(
        store
            .update_refs(
                &tenant,
                "repo-1",
                epoch,
                &[RefUpdate {
                    name: "refs/heads/missing".to_owned(),
                    expected: RefExpectation::Exact("aaaa".to_owned()),
                    new_target: Some("bbbb".to_owned()),
                }],
            )
            .await
            .unwrap(),
        RefUpdateOutcome::Conflict(RefConflict {
            name: "refs/heads/missing".to_owned(),
            expected: RefExpectation::Exact("aaaa".to_owned()),
            actual: None,
        })
    );
    assert_eq!(
        store
            .update_refs(
                &tenant,
                "repo-1",
                epoch,
                &[RefUpdate {
                    name: "refs/heads/tmp".to_owned(),
                    expected: RefExpectation::Any,
                    new_target: Some("aaaa".to_owned()),
                }],
            )
            .await
            .unwrap(),
        RefUpdateOutcome::Applied
    );
    assert_eq!(
        store
            .update_refs(
                &tenant,
                "repo-1",
                epoch,
                &[RefUpdate {
                    name: "refs/heads/tmp".to_owned(),
                    expected: RefExpectation::Exact("aaaa".to_owned()),
                    new_target: None,
                }],
            )
            .await
            .unwrap(),
        RefUpdateOutcome::Applied
    );
    assert!(store
        .list_refs_by_prefix(&tenant, "repo-1", "refs/heads/tmp")
        .await
        .unwrap()
        .is_empty());

    // delete_refs_by_prefix refuses stale fence and allows None (background job).
    assert!(matches!(
        store
            .delete_refs_by_prefix(&tenant, "repo-1", "refs/", Some(epoch + 99))
            .await,
        Err(Error::NotOwner(_))
    ));
    assert_eq!(
        store
            .delete_refs_by_prefix(&tenant, "repo-1", "refs/", None)
            .await
            .unwrap(),
        0
    );

    // A repository in state 'deleting' refuses new packs and ref updates.
    sqlx::query(
        "UPDATE repository SET state = 'deleting' WHERE tenant_id = $1 AND repo_id = 'repo-1'",
    )
    .bind(tenant.as_str())
    .execute(&db.admin)
    .await
    .unwrap();
    assert!(matches!(
        store
            .insert_pack(
                &tenant,
                "repo-1",
                &NewRepositoryPack {
                    pack_sha: "p-new".to_owned(),
                    bytes: 10,
                    objects: 1,
                    generation: 0,
                },
                None,
            )
            .await,
        Err(Error::InvalidParams(_))
    ));
    assert!(matches!(
        store.update_refs(&tenant, "repo-1", epoch, &[]).await,
        Err(Error::InvalidParams(_))
    ));
}

#[tokio::test]
async fn takeover_serializes_with_in_flight_old_epoch_ref_write() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let observer = intent_store::postgres::connect(&db.url, 4)
        .await
        .expect("observer pool");
    let store = RepositoryStore::new(db.app.clone());
    let tenant = tid("trepotakeov01");
    let (_owned1, epoch1) = claim_tenant_epoch(&db, &tenant, "srv-1").await;
    assert_eq!(epoch1, 1);

    store
        .ensure_repository(&tenant, &sample_repo("repo-1", "hub-1"), None)
        .await
        .unwrap();
    assert_eq!(
        store
            .update_refs(
                &tenant,
                "repo-1",
                epoch1,
                &[RefUpdate {
                    name: "refs/heads/main".to_owned(),
                    expected: RefExpectation::Absent,
                    new_target: Some("aaaa".to_owned()),
                }],
            )
            .await
            .unwrap(),
        RefUpdateOutcome::Applied
    );

    // Case A: An in-flight old-epoch update_refs holds FOR SHARE on `lease`
    // while blocked on a `repository_ref` row lock. Meanwhile the lease is
    // expired and srv-2 attempts to claim epoch 2. srv-2's takeover MUST wait
    // until the old-epoch transaction ends, so epoch 2 cannot become live while
    // epoch 1's write is in flight.
    let mut ref_blocker = observer.begin().await.unwrap();
    sqlx::query(
        "SELECT 1 FROM repository_ref \
         WHERE tenant_id = $1 AND repo_id = 'repo-1' AND name = 'refs/heads/main' FOR UPDATE",
    )
    .bind(tenant.as_str())
    .fetch_one(&mut *ref_blocker)
    .await
    .unwrap();

    let store_old = store.clone();
    let t_old = tenant.clone();
    let mut old_write = tokio::spawn(async move {
        store_old
            .update_refs(
                &t_old,
                "repo-1",
                epoch1,
                &[RefUpdate {
                    name: "refs/heads/main".to_owned(),
                    expected: RefExpectation::Any,
                    new_target: Some("stale-overwrite".to_owned()),
                }],
            )
            .await
    });

    // Wait until old_write is blocked on the repository_ref row lock (which
    // means it has already acquired FOR SHARE on the tenant's lease row).
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                let waiting: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND wait_event_type = 'Lock' \
                   AND query LIKE '%repository_ref%'",
                )
                .fetch_one(&observer)
                .await
                .unwrap();
                if waiting > 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        },
    )
    .await
    .expect("old_write should reach repository_ref lock wait");

    // Force-expire epoch 1's lease in a separate admin connection so srv-2 can
    // attempt takeover. Note: UPDATE lease on expires_at itself waits on
    // old_write's FOR SHARE lock! That proves takeover cannot even touch the
    // lease row while old_write is in flight.
    let admin_takeover = db.admin.clone();
    let app_takeover = db.app.clone();
    let t_takeover = tenant.clone();
    let mut takeover = tokio::spawn(async move {
        sqlx::query(
            "UPDATE lease SET expires_at = clock_timestamp() - interval '1 second' \
             WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
        )
        .bind(t_takeover.as_str())
        .execute(&admin_takeover)
        .await
        .unwrap();
        Store::open_postgres_owned(
            app_takeover,
            t_takeover,
            PostgresOptions::default(),
            "srv-2",
            Duration::from_secs(60),
            OrchestratorOnly::for_tests(),
        )
        .await
        .expect("srv-2 claims epoch 2 after old_write finishes")
    });

    // Wait until takeover is blocked on the lease row lock held FOR SHARE by old_write.
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                let waiting: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND wait_event_type = 'Lock' \
                   AND query LIKE '%UPDATE lease SET expires_at%'",
                )
                .fetch_one(&observer)
                .await
                .unwrap();
                if waiting > 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        },
    )
    .await
    .expect("takeover must block on old_write's FOR SHARE lease lock");

    // Neither task can have finished yet.
    assert!(!takeover.is_finished(), "takeover must wait for old_write");
    assert!(
        !old_write.is_finished(),
        "old_write is blocked on ref_blocker"
    );

    // Release ref_blocker: old_write commits strictly BEFORE takeover runs, and
    // then takeover acquires epoch 2.
    ref_blocker.commit().await.unwrap();
    assert_eq!(
        (&mut old_write).await.unwrap().unwrap(),
        RefUpdateOutcome::Applied
    );
    let (_owned2, lease2) = (&mut takeover).await.unwrap();
    assert_eq!(lease2.epoch, 2);

    // Case B: Once a takeover transaction holds the lock on `lease` and commits
    // epoch 3, a concurrent old-epoch (epoch 2) `RefExpectation::Any` write
    // waiting on `FOR SHARE` wakes up after the commit, sees epoch 3 != 2, and
    // fails with NotOwner without overwriting the new holder's refs.
    let mut lease_blocker = observer.begin().await.unwrap();
    sqlx::query(
        "UPDATE lease SET holder = 'srv-3', lease_id = 'lease-3', token = token + 1, \
         expires_at = clock_timestamp() + interval '60 seconds' \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
    )
    .bind(tenant.as_str())
    .execute(&mut *lease_blocker)
    .await
    .unwrap();

    let store_stale = store.clone();
    let t_stale = tenant.clone();
    let stale_write = tokio::spawn(async move {
        store_stale
            .update_refs(
                &t_stale,
                "repo-1",
                lease2.epoch,
                &[RefUpdate {
                    name: "refs/heads/main".to_owned(),
                    expected: RefExpectation::Any,
                    new_target: Some("evil-epoch-2".to_owned()),
                }],
            )
            .await
    });

    // Wait until stale_write is blocked on the lease row lock.
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                let waiting: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() \
                   AND wait_event_type = 'Lock' \
                   AND query LIKE '%intent_lock_tenant_lease_share%'",
                )
                .fetch_one(&observer)
                .await
                .unwrap();
                if waiting > 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        },
    )
    .await
    .expect("stale_write must block on lease_blocker");

    // Commit epoch 3; stale_write wakes up, sees epoch 3, and fails NotOwner.
    lease_blocker.commit().await.unwrap();
    let err = stale_write
        .await
        .unwrap()
        .expect_err("stale epoch 2 write must fail after epoch 3 commits");
    assert!(matches!(err, Error::NotOwner(_)), "got {err:?}");

    // Confirm refs/heads/main was NOT overwritten by evil-epoch-2.
    let refs = store
        .list_refs_by_prefix(&tenant, "repo-1", "refs/heads/")
        .await
        .unwrap();
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].target, "stale-overwrite");
}

#[tokio::test]
async fn workspace_repo_id_column_is_nullable() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = tid("trepows000001");
    let (_owned, _epoch) = claim_tenant_epoch(&db, &tenant, "srv-1").await;

    let repo_id: Option<String> = sqlx::query_scalar(
        "SELECT repo_id FROM workspace WHERE tenant_id = $1 AND id = '__chief__'",
    )
    .bind(tenant.as_str())
    .fetch_one(&db.app)
    .await
    .expect("workspace.repo_id column must exist");
    assert!(repo_id.is_none());
}

#[tokio::test]
async fn create_repository_with_initial_state_and_commit_push_are_atomic() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let store = RepositoryStore::new(db.app.clone());
    let tenant = tid("trepoatom0001");
    let (_owned, epoch) = claim_tenant_epoch(&db, &tenant, "srv-1").await;

    // verify_lease succeeds for the active epoch and rejects a stale epoch.
    store.verify_lease(&tenant, epoch).await.unwrap();
    let stale_err = store.verify_lease(&tenant, epoch - 1).await.unwrap_err();
    assert!(matches!(stale_err, Error::NotOwner(_)), "got {stale_err:?}");

    let pack1 = NewRepositoryPack {
        pack_sha: "1".repeat(40),
        bytes: 512,
        objects: 3,
        generation: 0,
    };
    let initial_refs = vec![("refs/heads/main".to_owned(), "a".repeat(40))];

    // 1. Stale lease fails without creating a repository row.
    let err = store
        .create_repository_with_initial_state(
            &tenant,
            &sample_repo("repo-fenced", "hub-fenced"),
            Some(10),
            epoch - 1,
            std::slice::from_ref(&pack1),
            Some(1024),
            &initial_refs,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::NotOwner(_)), "got {err:?}");
    assert!(store
        .get_repository_by_hub_key(&tenant, "hub-fenced")
        .await
        .unwrap()
        .is_none());

    // 2. Byte quota exceeded rolls back repository creation too.
    let outcome = store
        .create_repository_with_initial_state(
            &tenant,
            &sample_repo("repo-quota", "hub-quota"),
            Some(10),
            epoch,
            std::slice::from_ref(&pack1),
            Some(100),
            &initial_refs,
        )
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        CreateRepoWithStateOutcome::ByteQuotaExceeded { used_bytes: 0 }
    ));
    assert!(store
        .get_repository_by_hub_key(&tenant, "hub-quota")
        .await
        .unwrap()
        .is_none());

    // 3. Succeeding call publishes repo, packs, and refs together.
    let created = store
        .create_repository_with_initial_state(
            &tenant,
            &sample_repo("repo-ok", "hub-ok"),
            Some(10),
            epoch,
            std::slice::from_ref(&pack1),
            Some(2048),
            &initial_refs,
        )
        .await
        .unwrap();
    match created {
        CreateRepoWithStateOutcome::Created(rec) => assert_eq!(rec.bytes_stored, 512),
        other => panic!("expected Created, got {other:?}"),
    }

    // 4. commit_push rolls back pack insertion on ref CAS conflict.
    let pack2 = NewRepositoryPack {
        pack_sha: "2".repeat(40),
        bytes: 256,
        objects: 2,
        generation: 0,
    };
    let conflict = store
        .commit_push(
            &tenant,
            "repo-ok",
            epoch,
            std::slice::from_ref(&pack2),
            Some(2048),
            &[RefUpdate {
                name: "refs/heads/main".to_owned(),
                expected: RefExpectation::Exact("b".repeat(40)),
                new_target: Some("c".repeat(40)),
            }],
        )
        .await
        .unwrap();
    assert!(matches!(conflict, CommitPushOutcome::Conflict(_)));
    let live_packs = store.list_live_packs(&tenant, "repo-ok").await.unwrap();
    assert_eq!(live_packs.len(), 1, "pack2 must roll back on ref conflict");

    // 5. commit_push with matching expectation commits pack and ref atomically.
    let applied = store
        .commit_push(
            &tenant,
            "repo-ok",
            epoch,
            std::slice::from_ref(&pack2),
            Some(2048),
            &[RefUpdate {
                name: "refs/heads/main".to_owned(),
                expected: RefExpectation::Exact("a".repeat(40)),
                new_target: Some("c".repeat(40)),
            }],
        )
        .await
        .unwrap();
    assert_eq!(applied, CommitPushOutcome::Applied);
    let live_packs = store.list_live_packs(&tenant, "repo-ok").await.unwrap();
    assert_eq!(live_packs.len(), 2);
}

#[tokio::test]
async fn repos_narrow_role_leases_are_scoped_and_guard_compaction() {
    let Some(db) = test_db(false).await else {
        return;
    };
    sqlx::raw_sql(
        "DO $$ BEGIN CREATE ROLE intent_store_test_repos NOSUPERUSER NOLOGIN; \
         EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$",
    )
    .execute(&db.admin)
    .await
    .unwrap();
    let grants = REPOSITORY_SERVICE_GRANTS.join(" TO intent_store_test_repos; ");
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "GRANT USAGE ON SCHEMA public TO intent_store_test_repos; \
         {grants} TO intent_store_test_repos;"
    )))
    .execute(&db.admin)
    .await
    .unwrap();

    let narrow = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::raw_sql("SET ROLE intent_store_test_repos")
                    .execute(&mut *conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&db.url)
        .await
        .unwrap();

    let tenant = tid("trepolease001");
    let deleted_tenant = tid("trepolease002");
    sqlx::query(
        "INSERT INTO tenant_placement (tenant, kind, status) VALUES ($1, 'cloud', 'active'), ($2, 'cloud', 'deleted') \
         ON CONFLICT (tenant) DO UPDATE SET status = EXCLUDED.status",
    )
    .bind(tenant.as_str())
    .bind(deleted_tenant.as_str())
    .execute(&db.admin)
    .await
    .unwrap();

    let store = RepositoryStore::new(narrow.clone());
    // Narrow intentd-repos role has SELECT (tenant, kind, status) on
    // tenant_placement; both list_placed_tenants and tenant_placement_kind
    // must succeed under it.
    let placed = store.list_placed_tenants().await.unwrap();
    assert!(placed
        .iter()
        .any(|p| p.tenant_id == tenant.as_str() && p.status == "active"));
    assert!(placed
        .iter()
        .any(|p| p.tenant_id == deleted_tenant.as_str() && p.status == "deleted"));
    assert_eq!(
        tenant_placement_kind(&narrow, &tenant).await.unwrap(),
        Some(PlacementKind::Cloud)
    );
    assert_eq!(
        tenant_placement_kind(&narrow, &deleted_tenant)
            .await
            .unwrap(),
        Some(PlacementKind::Cloud)
    );
    assert_eq!(
        tenant_placement_kind(&narrow, &tid("trepolease999"))
            .await
            .unwrap(),
        None
    );

    store
        .ensure_repository(&tenant, &sample_repo("repo-1", "hub-1"), None)
        .await
        .unwrap();

    // Non-repos.* scopes are refused at both Rust and SQL boundaries.
    let err = store
        .acquire_repo_lease(&tenant, "tenant", "", "replica-a", Duration::from_secs(30))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidParams(_)), "got {err:?}");
    let sql_err = sqlx::query_scalar::<_, Option<i64>>(
        "SELECT intent_repos_lease_acquire($1, 'tenant', '', 'replica-a', 'lid-1', 30000)",
    )
    .bind(tenant.as_str())
    .fetch_one(&narrow)
    .await
    .unwrap_err();
    assert!(
        sql_err.to_string().contains("repos."),
        "expected repos.* scope rejection, got {sql_err}"
    );

    // Acquire, mutual exclusion, renew, release, re-acquire with monotonic token.
    let lease_a = store
        .acquire_repo_lease(
            &tenant,
            "repos.compact",
            "repo-1",
            "replica-a",
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .expect("replica-a acquires lease");
    assert_eq!(lease_a.token, 1);

    let contended = store
        .acquire_repo_lease(
            &tenant,
            "repos.compact",
            "repo-1",
            "replica-b",
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert!(
        contended.is_none(),
        "second replica must not acquire held lease"
    );

    assert!(store
        .renew_repo_lease(&lease_a, Duration::from_secs(30))
        .await
        .unwrap());

    // Insert packs and compact with valid lease_a.
    let p1 = NewRepositoryPack {
        pack_sha: "11".repeat(20),
        bytes: 100,
        objects: 2,
        generation: 0,
    };
    let p2 = NewRepositoryPack {
        pack_sha: "22".repeat(20),
        bytes: 200,
        objects: 3,
        generation: 0,
    };
    let merged = NewRepositoryPack {
        pack_sha: "33".repeat(20),
        bytes: 250,
        objects: 5,
        generation: 1,
    };
    store
        .insert_pack(&tenant, "repo-1", &p1, None)
        .await
        .unwrap();
    store
        .insert_pack(&tenant, "repo-1", &p2, None)
        .await
        .unwrap();

    let retired = store
        .retire_packs_guarded(
            &tenant,
            "repo-1",
            &[p1.pack_sha.clone(), p2.pack_sha.clone()],
            Some(&merged),
            Some(&lease_a),
        )
        .await
        .unwrap();
    assert_eq!(retired, 2);

    // Release lease_a; replica-b acquires with token 2; stale lease_a fails LeaseLost.
    store.release_repo_lease(&lease_a).await.unwrap();
    let lease_b = store
        .acquire_repo_lease(
            &tenant,
            "repos.compact",
            "repo-1",
            "replica-b",
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .expect("replica-b acquires after release");
    assert_eq!(lease_b.token, 2);

    let stale = store
        .retire_packs_guarded(
            &tenant,
            "repo-1",
            std::slice::from_ref(&merged.pack_sha),
            None,
            Some(&lease_a),
        )
        .await
        .unwrap_err();
    assert!(matches!(stale, Error::LeaseLost(_)), "got {stale:?}");
    assert_eq!(
        store
            .list_live_packs(&tenant, "repo-1")
            .await
            .unwrap()
            .len(),
        1
    );
    store.release_repo_lease(&lease_b).await.unwrap();
}

#[tokio::test]
async fn retention_unused_repo_deletion_and_quota_reconciliation() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let store = RepositoryStore::new(db.app.clone());
    let tenant = tid("trepomaint001");
    let (_owned, epoch) = claim_tenant_epoch(&db, &tenant, "srv-1").await;

    store
        .ensure_repository(&tenant, &sample_repo("repo-1", "hub-1"), None)
        .await
        .unwrap();
    let p_live = NewRepositoryPack {
        pack_sha: "aa".repeat(20),
        bytes: 500,
        objects: 5,
        generation: 0,
    };
    let p_ret = NewRepositoryPack {
        pack_sha: "bb".repeat(20),
        bytes: 300,
        objects: 3,
        generation: 0,
    };
    store
        .insert_pack(&tenant, "repo-1", &p_live, None)
        .await
        .unwrap();
    store
        .insert_pack(&tenant, "repo-1", &p_ret, None)
        .await
        .unwrap();
    store
        .retire_packs(
            &tenant,
            "repo-1",
            std::slice::from_ref(&p_ret.pack_sha),
            None,
        )
        .await
        .unwrap();

    // Recently retired pack is not expired for a 7-day window, but is expired for 0s.
    assert!(store
        .list_expired_retired_packs(&tenant, Duration::from_secs(7 * 86_400), 100)
        .await
        .unwrap()
        .is_empty());
    let expired = store
        .list_expired_retired_packs(&tenant, Duration::ZERO, 100)
        .await
        .unwrap();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].pack_sha, p_ret.pack_sha);

    // Deleting a live pack row is refused (returns false); retired pack row deletes.
    assert!(!store
        .delete_retired_pack_row(&tenant, "repo-1", &p_live.pack_sha)
        .await
        .unwrap());
    assert!(store
        .delete_retired_pack_row(&tenant, "repo-1", &p_ret.pack_sha)
        .await
        .unwrap());

    // Simulate bytes_stored drift and verify reconcile_quota_counters repairs it.
    sqlx::query(
        "UPDATE repository SET bytes_stored = 999999 WHERE tenant_id = $1 AND repo_id = 'repo-1'",
    )
    .bind(tenant.as_str())
    .execute(&db.admin)
    .await
    .unwrap();
    let repaired = store.reconcile_quota_counters(&tenant).await.unwrap();
    assert_eq!(repaired, 1);
    assert_eq!(
        store
            .get_repository(&tenant, "repo-1")
            .await
            .unwrap()
            .unwrap()
            .bytes_stored,
        500
    );

    // Unused repository tracking: with a workspace ref, unused_since stays None.
    store
        .update_refs(
            &tenant,
            "repo-1",
            epoch,
            &[
                RefUpdate {
                    name: "refs/heads/main".to_owned(),
                    expected: RefExpectation::Absent,
                    new_target: Some("1".repeat(40)),
                },
                RefUpdate {
                    name: "refs/intent/ws/w1/home/head".to_owned(),
                    expected: RefExpectation::Absent,
                    new_target: Some("1".repeat(40)),
                },
            ],
        )
        .await
        .unwrap();
    assert!(store
        .refresh_unused_status(&tenant, "repo-1")
        .await
        .unwrap()
        .is_none());

    // Delete workspace refs -> refresh_unused_status stamps unused_since.
    store
        .delete_refs_by_prefix(&tenant, "repo-1", "refs/intent/ws/w1/", Some(epoch))
        .await
        .unwrap();
    let stamped = store
        .refresh_unused_status(&tenant, "repo-1")
        .await
        .unwrap();
    assert!(stamped.is_some());

    // Not eligible for 30d window yet, eligible for 0s window.
    assert!(store
        .list_unused_repositories(&tenant, Duration::from_secs(30 * 86_400))
        .await
        .unwrap()
        .is_empty());
    let due = store
        .list_unused_repositories(&tenant, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].repo_id, "repo-1");

    // Mark deleting and remove row.
    assert!(store
        .mark_repository_deleting(&tenant, "repo-1")
        .await
        .unwrap());
    assert!(store
        .delete_repository_row(&tenant, "repo-1")
        .await
        .unwrap());
    assert!(store
        .get_repository(&tenant, "repo-1")
        .await
        .unwrap()
        .is_none());
}
