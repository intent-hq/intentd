//! Two-process (two-replica) job tests (J4 style) for `intentd-repos` (A3d-R8).
//!
//! Runs two independent `MaintenanceRunner` instances (separate Postgres pools,
//! separate local pack caches, distinct holder IDs) against one shared Postgres
//! database and one shared object store (`MinIO` S3 when available, FS fallback
//! when `MinIO` is absent and `INTENTD_REQUIRE_MINIO` is unset).

#![cfg(feature = "postgres")]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use intent_object_store::packs::{pack_key, put_pack, PackKind};
use intent_object_store::{
    FsObjectStore, ObjectKind, ObjectStore, PutBody, PutOptions, TenantId, TenantStore,
};
use intent_repo_engine::scratch::collect_packs;
use intent_repo_engine::{
    CompactionConfig, EngineConfig, EngineError, EnsureRequest, NewRepositoryPack,
    PostgresRefStore, RefExpectation, RefStore as _, RefUpdate, RepoEngine, RetentionConfig,
    ValidatedRemoteUrl,
};
use intent_store::postgres::{
    add_tenant_placement, connect_with, migrate, PlacementKind, PoolSettings, PostgresOptions,
    RepositoryStore, TenantId as PgTenantId,
};
use intent_store::{OrchestratorOnly, Store};
use intentd_repos::jobs::{
    MaintenanceConfig, MaintenanceRunner, SCOPE_COMPACT, SCOPE_DELETE_UNUSED, SCOPE_ORPHAN_SWEEP,
    SCOPE_QUOTA_UPKEEP, SCOPE_RETENTION,
};
use intentd_repos::metrics::ReposMetrics;

#[track_caller]
fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn create_bare_repo_with_commit(root: &Path) -> (PathBuf, PathBuf) {
    let bare = root.join("origin.git");
    std::fs::create_dir_all(&bare).unwrap();
    git(&bare, &["init", "--bare", "--initial-branch=main"]);

    let work = root.join("work");
    std::fs::create_dir_all(&work).unwrap();
    git(&work, &["init", "--initial-branch=main"]);
    std::fs::write(work.join("README.md"), "hello two-process jobs\n").unwrap();
    git(&work, &["add", "README.md"]);
    git(&work, &["commit", "-m", "initial"]);
    git(
        &work,
        &["remote", "add", "origin", bare.to_str().expect("utf-8")],
    );
    git(&work, &["push", "origin", "main"]);
    (bare, work)
}

#[cfg(unix)]
async fn setup_object_store(
    fallback_dir: &Path,
) -> (
    Arc<dyn ObjectStore>,
    Option<intentd_test_support::minio::MinioServer>,
) {
    use intent_object_store::{S3ObjectStore, S3ObjectStoreConfig, StaticCredentials};
    use intentd_test_support::minio::MinioServer;

    if let Some(minio) = MinioServer::start().await {
        let mut config = S3ObjectStoreConfig::new("intent-repos-two-proc");
        config.region = Some("us-east-2".to_owned());
        config.endpoint_url = Some(minio.endpoint_url());
        config.force_path_style = true;
        config.static_credentials = Some(StaticCredentials {
            access_key_id: minio.access_key().to_owned(),
            secret_access_key: minio.secret_key().to_owned(),
            session_token: None,
        });
        let s3 = S3ObjectStore::new(config)
            .await
            .expect("init S3ObjectStore");
        s3.ensure_bucket().await.expect("create MinIO bucket");
        return (Arc::new(s3), Some(minio));
    }
    (Arc::new(FsObjectStore::new(fallback_dir)), None)
}

#[cfg(not(unix))]
async fn setup_object_store(fallback_dir: &Path) -> (Arc<dyn ObjectStore>, Option<()>) {
    (Arc::new(FsObjectStore::new(fallback_dir)), None)
}

#[tokio::test]
async fn two_replicas_compaction_single_runner_and_lease_takeover() {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").is_err(),
            "INTENT_STORE_REQUIRE_PG is set but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping two_process_jobs: INTENT_STORE_TEST_PG_URL not set");
        return;
    };

    let admin_pool = connect_with(&url, PoolSettings::new(8))
        .await
        .expect("connect to test Postgres");
    migrate(&admin_pool).await.expect("migrate Postgres schema");

    // Two independent pools (two replicas) sharing one Postgres database.
    let pool_a = connect_with(&url, PoolSettings::new(4))
        .await
        .expect("connect replica A pool");
    let pool_b = connect_with(&url, PoolSettings::new(4))
        .await
        .expect("connect replica B pool");

    let tenant_str = format!("t-2p-comp-{}", uuid::Uuid::new_v4().simple());
    let pg_tenant = PgTenantId::new(&tenant_str).unwrap();
    let obj_tenant = TenantId::new(&tenant_str).unwrap();

    let (_owned, epoch) = {
        let (store, lease) = Store::open_postgres_owned(
            admin_pool.clone(),
            pg_tenant.clone(),
            PostgresOptions::default(),
            "srv-holder",
            Duration::from_secs(60),
            OrchestratorOnly::for_tests(),
        )
        .await
        .expect("claim tenant");
        (store, lease.epoch)
    };
    add_tenant_placement(&admin_pool, &pg_tenant, PlacementKind::Cloud)
        .await
        .unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let (bare, work) = create_bare_repo_with_commit(tmp.path());
    let (object_store, _minio_guard) = setup_object_store(&tmp.path().join("objects")).await;
    let tenant_store = TenantStore::new(Arc::clone(&object_store), obj_tenant.clone());

    let store_a = Arc::new(PostgresRefStore::new(RepositoryStore::new(pool_a)));
    let store_b = Arc::new(PostgresRefStore::new(RepositoryStore::new(pool_b)));

    let mut cfg_a = EngineConfig::new(tmp.path().join("cache-a"), tmp.path().join("unused"));
    cfg_a.allow_file_protocol_for_tests = true;
    let mut cfg_b = EngineConfig::new(tmp.path().join("cache-b"), tmp.path().join("unused"));
    cfg_b.allow_file_protocol_for_tests = true;

    let engine_a = Arc::new(RepoEngine::new(Arc::clone(&store_a), cfg_a).unwrap());
    let engine_b = Arc::new(RepoEngine::new(Arc::clone(&store_b), cfg_b).unwrap());

    let ensured = engine_a
        .ensure(
            &tenant_store,
            EnsureRequest {
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "two-proc".into(),
                hub_key: "hub-two-proc".into(),
                remote_url: ValidatedRemoteUrl::parse_file_for_tests(&format!(
                    "file://{}",
                    bare.display()
                ))
                .unwrap(),
                tenant_lease_epoch: epoch,
            },
            None,
        )
        .await
        .unwrap();

    // Push 4 more packs so compaction with max_live_packs = 3 triggers.
    let empty_hooks = tmp.path().join("empty-hooks");
    std::fs::create_dir_all(&empty_hooks).unwrap();
    for i in 0..4 {
        std::fs::write(work.join(format!("p{i}.txt")), format!("v{i}\n")).unwrap();
        git(&work, &["add", "."]);
        git(&work, &["commit", "-m", &format!("c{i}")]);
        let commit = git(&work, &["rev-parse", "HEAD"]);
        let pack_tmp = tempfile::tempdir().unwrap();
        let pack_dir = pack_tmp.path().join("pack");
        std::fs::create_dir_all(&pack_dir).unwrap();
        let pack_prefix = pack_dir.join("pack");
        let rev = Command::new("git")
            .current_dir(&work)
            .args(["rev-list", "--objects", "-n", "1", &commit])
            .output()
            .unwrap();
        let mut packer = Command::new("git")
            .current_dir(&work)
            .args(["pack-objects", "--quiet", "--non-empty"])
            .arg(&pack_prefix)
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        {
            use std::io::Write as _;
            let mut stdin = packer.stdin.take().unwrap();
            for line in String::from_utf8_lossy(&rev.stdout).lines() {
                if let Some(oid) = line.split_whitespace().next() {
                    writeln!(stdin, "{oid}").unwrap();
                }
            }
        }
        assert!(packer.wait().unwrap().success());
        let collected = collect_packs(&work, pack_tmp.path(), &empty_hooks, None)
            .await
            .unwrap();
        let pack = &collected[0];
        put_pack(
            &tenant_store,
            &ensured.repo_id,
            &pack.pack_sha,
            PutBody::from_file(&pack.pack_path),
            PutBody::from_file(&pack.idx_path),
        )
        .await
        .unwrap();
        store_a
            .commit_push(
                &obj_tenant,
                &ensured.repo_id,
                epoch,
                &[NewRepositoryPack {
                    pack_sha: pack.pack_sha.clone(),
                    bytes: pack.bytes,
                    objects: pack.objects,
                    generation: 0,
                }],
                None,
                &[RefUpdate {
                    name: "refs/intent/ws/w1/home/head".into(),
                    expected: RefExpectation::Any,
                    new_target: Some(commit),
                }],
            )
            .await
            .unwrap();
    }

    let comp_cfg = CompactionConfig {
        max_live_packs: 3,
        ..CompactionConfig::default()
    };
    let runner_b = MaintenanceRunner::new(
        Arc::clone(&engine_b),
        Arc::clone(&object_store),
        Arc::new(ReposMetrics::new()),
        MaintenanceConfig {
            holder_id: "replica-b".into(),
            compaction: comp_cfg.clone(),
            ..MaintenanceConfig::default()
        },
    );

    // 1. Replica A acquires the compaction lease with a long TTL (30 s) so
    //    CI load cannot expire it early. While A holds it, Replica B's
    //    compaction pass MUST skip the repo!
    let lease_a_long = store_a
        .acquire_repo_lease(
            &obj_tenant,
            SCOPE_COMPACT,
            &ensured.repo_id,
            "replica-a",
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .expect("replica-a acquires compaction lease");

    let skipped = runner_b
        .run_compaction_pass(std::slice::from_ref(&obj_tenant))
        .await;
    assert_eq!(skipped.skipped_leased, 1);
    assert_eq!(skipped.compacted_repos, 0);
    assert_eq!(
        store_a
            .list_live_packs(&obj_tenant, &ensured.repo_id)
            .await
            .unwrap()
            .len(),
        5
    );

    // 2. Release long lease and acquire a short-TTL (250 ms) lease without
    //    renewing; once it expires on the DB clock, Replica B takes over and
    //    compacts!
    store_a.release_repo_lease(&lease_a_long).await.unwrap();
    let lease_a = store_a
        .acquire_repo_lease(
            &obj_tenant,
            SCOPE_COMPACT,
            &ensured.repo_id,
            "replica-a",
            Duration::from_millis(250),
        )
        .await
        .unwrap()
        .expect("replica-a acquires short compaction lease");
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                let res = runner_b
                    .run_compaction_pass(std::slice::from_ref(&obj_tenant))
                    .await;
                if res.compacted_repos == 1 {
                    break;
                }
                // timing-guard: wait for 250ms DB lease TTL to expire before retry
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        },
    )
    .await
    .expect("replica-b must take over after replica-a lease expires");

    let live_after = store_b
        .list_live_packs(&obj_tenant, &ensured.repo_id)
        .await
        .unwrap();
    assert!(live_after.len() <= 3, "got {} live packs", live_after.len());

    // 3. Replica A's stale lease_a is fenced: a late retire_packs fails with LeaseLost!
    let stale_err = store_a
        .retire_packs(
            &obj_tenant,
            &ensured.repo_id,
            std::slice::from_ref(&live_after[0].pack_sha),
            None,
            Some(&lease_a),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(stale_err, EngineError::LeaseLost(_)),
        "expected LeaseLost for expired replica-a lease, got {stale_err:?}"
    );
}

#[tokio::test]
async fn two_replicas_daily_sweeps_are_mutually_exclusive_and_end_to_end() {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").is_err(),
            "INTENT_STORE_REQUIRE_PG is set but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping two_process_jobs sweeps: INTENT_STORE_TEST_PG_URL not set");
        return;
    };

    let admin_pool = connect_with(&url, PoolSettings::new(8))
        .await
        .expect("connect to test Postgres");
    migrate(&admin_pool).await.expect("migrate Postgres schema");

    let pool_a = connect_with(&url, PoolSettings::new(4))
        .await
        .expect("connect replica A pool");
    let pool_b = connect_with(&url, PoolSettings::new(4))
        .await
        .expect("connect replica B pool");

    let tenant_str = format!("t-2p-sweep-{}", uuid::Uuid::new_v4().simple());
    let pg_tenant = PgTenantId::new(&tenant_str).unwrap();
    let obj_tenant = TenantId::new(&tenant_str).unwrap();

    let (_owned, _epoch) = {
        let (store, lease) = Store::open_postgres_owned(
            admin_pool.clone(),
            pg_tenant.clone(),
            PostgresOptions::default(),
            "srv-holder",
            Duration::from_secs(60),
            OrchestratorOnly::for_tests(),
        )
        .await
        .expect("claim tenant");
        (store, lease.epoch)
    };
    add_tenant_placement(&admin_pool, &pg_tenant, PlacementKind::Cloud)
        .await
        .unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let (object_store, _minio_guard) = setup_object_store(&tmp.path().join("objects")).await;
    let tenant_store = TenantStore::new(Arc::clone(&object_store), obj_tenant.clone());

    let store_a = Arc::new(PostgresRefStore::new(RepositoryStore::new(pool_a)));
    let store_b = Arc::new(PostgresRefStore::new(RepositoryStore::new(pool_b)));

    let _engine_a = Arc::new(
        RepoEngine::new(
            Arc::clone(&store_a),
            EngineConfig::new(tmp.path().join("cache-a"), tmp.path().join("unused")),
        )
        .unwrap(),
    );
    let engine_b = Arc::new(
        RepoEngine::new(
            Arc::clone(&store_b),
            EngineConfig::new(tmp.path().join("cache-b"), tmp.path().join("unused")),
        )
        .unwrap(),
    );

    let metrics_b = Arc::new(ReposMetrics::new());
    let runner_b = MaintenanceRunner::new(
        Arc::clone(&engine_b),
        Arc::clone(&object_store),
        Arc::clone(&metrics_b),
        MaintenanceConfig {
            holder_id: "replica-b".into(),
            retention: RetentionConfig {
                retired_pack_retention: Duration::ZERO,
                orphan_min_age: Duration::ZERO,
                unused_repo_retention: Duration::ZERO,
                retired_pack_batch_limit: 100,
            },
            ..MaintenanceConfig::default()
        },
    );

    // Seed one repository with a live pack, a retired pack, an orphan pack, and drifted bytes_stored.
    store_a
        .ensure_repository(
            &obj_tenant,
            &intent_repo_engine::EnsureRepository {
                repo_id: "repo-s1".into(),
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "sweep".into(),
                hub_key: "hub-sweep".into(),
                remote_url: "https://github.com/acme/sweep.git".into(),
                default_branch: Some("main".into()),
            },
            None,
        )
        .await
        .unwrap();

    let sha_live = "a".repeat(40);
    let sha_ret = "b".repeat(40);
    let sha_orphan = "c".repeat(40);
    for sha in [&sha_live, &sha_ret, &sha_orphan] {
        put_pack(
            &tenant_store,
            "repo-s1",
            sha,
            PutBody::from_bytes(vec![1u8; 64]),
            PutBody::from_bytes(vec![2u8; 32]),
        )
        .await
        .unwrap();
    }
    for sha in [&sha_live, &sha_ret] {
        store_a
            .insert_pack(
                &obj_tenant,
                "repo-s1",
                &NewRepositoryPack {
                    pack_sha: sha.clone(),
                    bytes: 96,
                    objects: 1,
                    generation: 0,
                },
                None,
            )
            .await
            .unwrap();
    }
    store_a
        .retire_packs(
            &obj_tenant,
            "repo-s1",
            std::slice::from_ref(&sha_ret),
            None,
            None,
        )
        .await
        .unwrap();

    // Non-repos object kind (attachments) must NEVER be touched by sweeps or deletion!
    let att_key = tenant_store
        .key(ObjectKind::Attachments, &["ws-1", "protected.txt"])
        .unwrap();
    tenant_store
        .put(
            &att_key,
            PutBody::from_bytes(b"keep".to_vec()),
            PutOptions::default(),
        )
        .await
        .unwrap();

    // 1. Mutual exclusion: Replica A holds every daily sweep lease -> Replica B skips all 4!
    let mut held = Vec::new();
    for scope in [
        SCOPE_RETENTION,
        SCOPE_ORPHAN_SWEEP,
        SCOPE_DELETE_UNUSED,
        SCOPE_QUOTA_UPKEEP,
    ] {
        let l = store_a
            .acquire_repo_lease(&obj_tenant, scope, "", "replica-a", Duration::from_secs(30))
            .await
            .unwrap()
            .expect("replica-a acquires sweep lease");
        held.push(l);
    }

    assert_eq!(
        runner_b
            .run_retention_pass(std::slice::from_ref(&obj_tenant))
            .await
            .skipped_leased,
        1
    );
    assert_eq!(
        runner_b
            .run_orphan_sweep_pass(std::slice::from_ref(&obj_tenant), SystemTime::now())
            .await
            .skipped_leased,
        1
    );
    assert_eq!(
        runner_b
            .run_unused_repo_deletion_pass(std::slice::from_ref(&obj_tenant))
            .await
            .skipped_leased,
        1
    );
    assert_eq!(
        runner_b
            .run_quota_upkeep_pass(std::slice::from_ref(&obj_tenant))
            .await
            .skipped_leased,
        1
    );

    // 2. Release Replica A's leases -> Replica B executes all 4 sweeps cleanly!
    for l in held {
        store_a.release_repo_lease(&l).await.unwrap();
    }

    let q = runner_b
        .run_quota_upkeep_pass(std::slice::from_ref(&obj_tenant))
        .await;
    assert_eq!(q.leases_acquired, 1);
    assert_eq!(q.errors, 0);
    assert_eq!(
        store_b
            .get_repository(&obj_tenant, "repo-s1")
            .await
            .unwrap()
            .unwrap()
            .bytes_stored,
        96
    );

    let ret = runner_b
        .run_retention_pass(std::slice::from_ref(&obj_tenant))
        .await;
    assert_eq!(ret.items_processed, 1);
    assert!(tenant_store
        .head(&pack_key(&tenant_store, "repo-s1", &sha_ret, PackKind::Pack).unwrap())
        .await
        .is_err());

    let orph = runner_b
        .run_orphan_sweep_pass(
            std::slice::from_ref(&obj_tenant),
            SystemTime::now() + Duration::from_secs(10),
        )
        .await;
    assert_eq!(orph.items_processed, 2);
    assert!(tenant_store
        .head(&pack_key(&tenant_store, "repo-s1", &sha_orphan, PackKind::Pack).unwrap())
        .await
        .is_err());

    let unused = runner_b
        .run_unused_repo_deletion_pass(std::slice::from_ref(&obj_tenant))
        .await;
    assert_eq!(unused.items_processed, 1);
    assert!(store_b
        .get_repository(&obj_tenant, "repo-s1")
        .await
        .unwrap()
        .is_none());

    // Attachment outside `tenants/<t>/repos/` is untouched!
    assert!(tenant_store.head(&att_key).await.is_ok());

    // Prometheus metrics reflect the completed sweeps.
    let prom = metrics_b.render_prometheus();
    assert!(prom.contains("intentd_repos_retired_packs_deleted_total 1"));
    assert!(prom.contains("intentd_repos_orphan_objects_deleted_total 2"));
    assert!(prom.contains("intentd_repos_repos_deleted_total 1"));
    assert!(prom.contains("intentd_repos_quota_repairs_total 0"));
}
