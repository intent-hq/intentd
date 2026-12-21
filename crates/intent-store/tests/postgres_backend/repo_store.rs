//! Postgres tests for the repository service tables and CAS ref store
//! (`repo_store.rs`, A3d-R3).

use std::time::Duration;

use intent_core::Error;
use intent_store::postgres::{
    EnsureRepository, EnsureRepositoryOutcome, InsertPackOutcome, NewRepositoryPack,
    PostgresOptions, RefConflict, RefExpectation, RefUpdate, RefUpdateOutcome, RepositoryState,
    RepositoryStore, TenantId, REPOSITORY_SERVICE_GRANTS,
};
use intent_store::{OrchestratorOnly, Store};

use crate::harness::test_db;

fn tid(tenant: &str) -> TenantId {
    TenantId::new(tenant).unwrap()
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

    // The narrow role must NOT be able to read secrets or write to lease.
    let secret_read = sqlx::query("SELECT 1 FROM tenant_secret LIMIT 1")
        .fetch_optional(&narrow)
        .await;
    assert!(
        secret_read.is_err(),
        "narrow role must not read tenant_secret"
    );

    let lease_write = sqlx::query(
        "UPDATE lease SET holder = 'evil' WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
    )
    .bind(tenant.as_str())
    .execute(&narrow)
    .await;
    assert!(lease_write.is_err(), "narrow role must not update lease");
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
