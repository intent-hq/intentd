//! Multi-process conditional writes (R2), O(1) sidecar ranged reads & head (R3),
//! and Postgres `TenantId` round-trip tests (R5) for [`FsObjectStore`].

use std::sync::Arc;

use bytes::Bytes;
use futures_util::TryStreamExt as _;
use intent_object_store::{
    ByteRange, FsObjectStore, ListOptions, ObjectKind, ObjectStoreError, PutBody, PutCondition,
    PutOptions, TenantId, TenantStore,
};

#[tokio::test]
async fn cross_process_if_none_match_any_admits_exactly_one_writer() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let go_file = root.join("go.signal");
    let exe = std::env::current_exe().expect("current_exe");
    let workers = 6usize;

    let mut children = Vec::with_capacity(workers);
    for i in 0..workers {
        let ready_file = root.join(format!("ready-{i}.signal"));
        let result_file = root.join(format!("result-{i}.txt"));
        let log_file = root.join(format!("worker-{i}.log"));
        let out = std::fs::File::create(&log_file).expect("create worker log");
        let mut cmd = std::process::Command::new(&exe);
        cmd.args([
            "--exact",
            "fs_hardening_cross_process_worker",
            "--nocapture",
        ])
        .env("INTENT_FS_RACE_ROOT", root)
        .env("INTENT_FS_RACE_READY", &ready_file)
        .env("INTENT_FS_RACE_RESULT", &result_file)
        .env("INTENT_FS_RACE_GO", &go_file)
        .env("INTENT_FS_RACE_ID", i.to_string())
        .stdout(out.try_clone().expect("clone log"))
        .stderr(out);
        let child = intentd_test_support::GuardedChild::spawn(&mut cmd).expect("spawn race worker");
        children.push((i, child, ready_file, result_file, log_file));
    }

    // Wait until every OS worker process is lined up at the starting gate.
    let ready_deadline = std::time::Instant::now()
        + intentd_test_support::test_timeout(std::time::Duration::from_secs(15));
    for (i, _, ready_file, _, log_file) in &children {
        while !ready_file.exists() {
            assert!(
                std::time::Instant::now() < ready_deadline,
                "worker {i} never signaled ready; log:\n{}",
                std::fs::read_to_string(log_file).unwrap_or_default()
            );
            // timing-guard: short poll interval waiting for child readiness file
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
    std::fs::write(&go_file, b"go").expect("write go signal");

    let mut wins = Vec::new();
    let mut preconditions = 0usize;
    let wait_budget = intentd_test_support::test_timeout(std::time::Duration::from_secs(30));
    for (i, mut child, _, result_file, log_file) in children {
        let status = child
            .wait_with_timeout(wait_budget)
            .expect("wait worker")
            .unwrap_or_else(|| {
                panic!(
                    "worker {i} timed out; log:\n{}",
                    std::fs::read_to_string(&log_file).unwrap_or_default()
                )
            });
        assert!(
            status.success(),
            "worker {i} crashed ({status}); log:\n{}",
            std::fs::read_to_string(&log_file).unwrap_or_default()
        );
        let outcome = std::fs::read_to_string(&result_file).unwrap_or_default();
        match outcome.trim() {
            "WIN" => wins.push(i),
            "PRECONDITION" => preconditions += 1,
            other => panic!("worker {i} produced unexpected outcome: {other:?}"),
        }
    }
    assert_eq!(
        wins.len(),
        1,
        "exactly one OS process must win IfNoneMatchAny"
    );
    assert_eq!(
        preconditions,
        workers - 1,
        "all other OS processes must receive PreconditionFailed"
    );

    let store = TenantStore::new(
        Arc::new(FsObjectStore::new(root)),
        TenantId::new("t-proc-race").unwrap(),
    );
    let key = store
        .key(ObjectKind::Attachments, &["ws1", "proc-race.bin"])
        .unwrap();
    let resp = store.get(&key, None).await.expect("get winning object");
    let chunks: Vec<Bytes> = resp.body.try_collect().await.expect("collect");
    let body: Vec<u8> = chunks.into_iter().flat_map(|b| b.to_vec()).collect();
    assert_eq!(body, format!("proc-worker-{}", wins[0]).into_bytes());
}

#[tokio::test]
async fn fs_hardening_cross_process_worker() {
    let Ok(root) = std::env::var("INTENT_FS_RACE_ROOT") else {
        return;
    };
    let ready_file = std::env::var("INTENT_FS_RACE_READY").expect("ready file env");
    let result_file = std::env::var("INTENT_FS_RACE_RESULT").expect("result file env");
    let go_file = std::env::var("INTENT_FS_RACE_GO").expect("go file env");
    let id = std::env::var("INTENT_FS_RACE_ID").expect("id env");
    std::fs::write(&ready_file, b"ready").expect("write ready signal");

    let deadline = std::time::Instant::now()
        + intentd_test_support::test_timeout(std::time::Duration::from_secs(15));
    while !std::path::Path::new(&go_file).exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for go signal"
        );
        // timing-guard: short poll interval waiting for parent go signal
        std::thread::sleep(std::time::Duration::from_millis(5));
    }

    let store = TenantStore::new(
        Arc::new(FsObjectStore::new(root)),
        TenantId::new("t-proc-race").unwrap(),
    );
    let key = store
        .key(ObjectKind::Attachments, &["ws1", "proc-race.bin"])
        .unwrap();
    let opts = PutOptions {
        condition: PutCondition::IfNoneMatchAny,
        ..Default::default()
    };
    let outcome = match store
        .put(
            &key,
            PutBody::Bytes(Bytes::from(format!("proc-worker-{id}"))),
            opts,
        )
        .await
    {
        Ok(_) => "WIN",
        Err(ObjectStoreError::PreconditionFailed { .. }) => "PRECONDITION",
        Err(other) => panic!("unexpected worker error: {other:?}"),
    };
    std::fs::write(&result_file, outcome).expect("write outcome");
}

#[tokio::test]
async fn multi_process_if_none_match_any_admits_exactly_one_writer() {
    let dir = tempfile::tempdir().expect("tempdir");
    // Spawn 6 independent `FsObjectStore` handles concurrently (and verify via
    // separate processes when invoked as worker) racing on the same key with
    // `PutCondition::IfNoneMatchAny`.
    let root = dir.path().to_path_buf();
    let workers = 8usize;
    let mut handles = Vec::with_capacity(workers);
    for i in 0..workers {
        let root = root.clone();
        handles.push(tokio::spawn(async move {
            let store = TenantStore::new(
                Arc::new(FsObjectStore::new(root)),
                TenantId::new("t-race").unwrap(),
            );
            let key = store
                .key(ObjectKind::Attachments, &["ws1", "att1"])
                .unwrap();
            let opts = PutOptions {
                condition: PutCondition::IfNoneMatchAny,
                ..Default::default()
            };
            store
                .put(
                    &key,
                    PutBody::Bytes(Bytes::from(format!("worker-{i}"))),
                    opts,
                )
                .await
        }));
    }

    let mut wins = 0usize;
    let mut preconditions = 0usize;
    for h in handles {
        match h.await.expect("join") {
            Ok(_) => wins += 1,
            Err(ObjectStoreError::PreconditionFailed { .. }) => preconditions += 1,
            Err(other) => panic!("unexpected error in IfNoneMatchAny race: {other:?}"),
        }
    }
    assert_eq!(wins, 1, "exactly one writer must win IfNoneMatchAny");
    assert_eq!(
        preconditions,
        workers - 1,
        "all other writers must get PreconditionFailed"
    );
}

#[tokio::test]
async fn same_size_overwrite_invalidates_sidecar_and_updates_etag() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = TenantStore::new(
        Arc::new(FsObjectStore::new(dir.path())),
        TenantId::new("t-sidecar").unwrap(),
    );
    let key = store
        .key(ObjectKind::Attachments, &["ws1", "same-size.bin"])
        .unwrap();

    let first = store
        .put(
            &key,
            PutBody::Bytes(Bytes::from_static(b"AAAAAAAA")),
            PutOptions::default(),
        )
        .await
        .expect("put 1");
    let head1 = store.head(&key).await.expect("head 1");
    assert_eq!(head1.etag, first.etag);

    // Same-size overwrite immediately (likely within the same mtime tick).
    let second = store
        .put(
            &key,
            PutBody::Bytes(Bytes::from_static(b"BBBBBBBB")),
            PutOptions {
                condition: PutCondition::IfMatch(first.etag.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("put 2 with IfMatch");
    assert_ne!(first.etag, second.etag);

    let head2 = store.head(&key).await.expect("head 2");
    assert_eq!(head2.etag, second.etag);
    assert_eq!(head2.sha256, Some(second.sha256));

    // Ranged read returns the new bytes and new etag.
    let resp = store
        .get(
            &key,
            Some(ByteRange {
                start: 2,
                end_inclusive: 5,
            }),
        )
        .await
        .expect("ranged get");
    assert_eq!(resp.meta.etag, second.etag);
    assert_eq!(resp.meta.size, 4);
    let chunks: Vec<Bytes> = resp.body.try_collect().await.expect("collect");
    let body: Vec<u8> = chunks.into_iter().flat_map(|b| b.to_vec()).collect();
    assert_eq!(body, b"BBBB");

    // Stale IfMatch must fail.
    let err = store
        .put(
            &key,
            PutBody::Bytes(Bytes::from_static(b"CCCCCCCC")),
            PutOptions {
                condition: PutCondition::IfMatch(first.etag),
                ..Default::default()
            },
        )
        .await
        .expect_err("stale IfMatch must fail");
    assert!(matches!(err, ObjectStoreError::PreconditionFailed { .. }));
}

#[tokio::test]
async fn dot_internal_files_are_excluded_from_list_and_delete_prefix_count() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = TenantStore::new(
        Arc::new(FsObjectStore::new(dir.path())),
        TenantId::new("t-dots").unwrap(),
    );
    let k1 = store
        .key(ObjectKind::Repos, &["r1", "packs", "a.pack"])
        .unwrap();
    let k2 = store
        .key(ObjectKind::Repos, &["r1", "packs", "a.idx"])
        .unwrap();
    store
        .put(
            &k1,
            PutBody::Bytes(Bytes::from_static(b"pack")),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .put(
            &k2,
            PutBody::Bytes(Bytes::from_static(b"idx")),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let prefix = store.prefix(ObjectKind::Repos, &["r1"]).unwrap();
    let listed = store.list(&prefix, ListOptions::default()).await.unwrap();
    assert_eq!(
        listed.objects.len(),
        2,
        "sidecars/locks must not appear in list"
    );

    let deleted = store.delete_prefix(&prefix).await.unwrap();
    assert_eq!(
        deleted, 2,
        "delete_prefix must count only user objects, not sidecars/locks"
    );

    // Deleting a missing tenant/prefix creates zero directories or lock files.
    let missing_tenant = TenantStore::new(
        Arc::new(FsObjectStore::new(dir.path())),
        TenantId::new("t-never-created").unwrap(),
    );
    let missing_prefix = missing_tenant.prefix(ObjectKind::Attachments, &[]).unwrap();
    assert_eq!(
        missing_tenant.delete_prefix(&missing_prefix).await.unwrap(),
        0
    );
    assert!(
        !dir.path().join("tenants").join("t-never-created").exists(),
        "delete_prefix on missing tenant must not create tenant dir or lock file"
    );
}

#[tokio::test]
async fn postgres_tenant_id_with_colon_round_trips_through_fs_store_preserving_raw_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let raw = "org:team.sub";
    let tenant = TenantId::from_postgres_tenant(raw).expect("valid pg tenant");
    assert_eq!(tenant.raw_id(), raw);
    assert!(tenant.key_segment().starts_with("=h="));

    let store = TenantStore::new(Arc::new(FsObjectStore::new(dir.path())), tenant.clone());
    let key = store
        .key(ObjectKind::Repos, &["repo-1", "packs", "p.pack"])
        .unwrap();
    store
        .put(
            &key,
            PutBody::Bytes(Bytes::from_static(b"git-pack")),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let prefix = store.prefix(ObjectKind::Repos, &["repo-1"]).unwrap();
    let page = store.list(&prefix, ListOptions::default()).await.unwrap();
    assert_eq!(page.objects.len(), 1);
    assert_eq!(page.objects[0].key.tenant().raw_id(), raw);
    assert_eq!(
        page.objects[0].key.tenant().key_segment(),
        tenant.key_segment()
    );
    assert_eq!(store.head(&key).await.unwrap().size, 8);
    assert_eq!(store.delete_prefix(&prefix).await.unwrap(), 1);
}
