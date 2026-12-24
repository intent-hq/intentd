//! Multi-process conditional writes (R2), O(1) sidecar ranged reads & head (R3),
//! and Postgres `TenantId` round-trip tests (R5) for [`FsObjectStore`].

use std::sync::Arc;

use bytes::Bytes;
use futures_util::TryStreamExt as _;
use intent_object_store::{
    ByteRange, FsObjectStore, ListOptions, ObjectKind, ObjectStoreError, PutBody, PutCondition,
    PutOptions, TenantId, TenantStore,
};

#[cfg(unix)]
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

#[cfg(unix)]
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

#[tokio::test]
async fn cancelled_put_and_delete_hold_tenant_lock_until_blocking_mutation_finishes() {
    use std::fs::{OpenOptions, TryLockError};

    let dir = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TenantStore::new(
        Arc::new(FsObjectStore::new(dir.path())),
        TenantId::new("t-cancel").unwrap(),
    ));
    let seed_key = store
        .key(ObjectKind::Attachments, &["ws1", "seed.bin"])
        .unwrap();
    store
        .put(
            &seed_key,
            PutBody::Bytes(Bytes::from_static(b"seed")),
            PutOptions::default(),
        )
        .await
        .expect("seed put");

    let tenant_lock_path = dir
        .path()
        .join("tenants")
        .join("t-cancel")
        .join(".tenant-lock");
    let parent_dir = dir
        .path()
        .join("tenants")
        .join("t-cancel")
        .join("attachments")
        .join("ws1");
    let dir_lock_path = parent_dir.join(".dir-lock");
    let open_rw = |p: &std::path::Path| {
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(p)
            .expect("open lock file")
    };

    // 1. Cancelled `put`: hold `.dir-lock` so the blocking publish pauses after
    //    taking `.tenant-lock` and entering `spawn_blocking`. Dropping the `put`
    //    future must NOT release `.tenant-lock` while the blocking publish is
    //    still in flight, and a concurrent `delete_prefix` must wait until the
    //    blocking publish completes.
    let dir_lock_guard = open_rw(&dir_lock_path);
    dir_lock_guard.lock().expect("lock .dir-lock exclusively");

    let put_key = store
        .key(ObjectKind::Attachments, &["ws1", "inflight.bin"])
        .unwrap();
    let payload = Bytes::from_static(b"inflight-payload");
    let store_put = Arc::clone(&store);
    let key_for_put = put_key.clone();
    let payload_for_put = payload.clone();
    let put_handle = tokio::spawn(async move {
        store_put
            .put(
                &key_for_put,
                PutBody::Bytes(payload_for_put),
                PutOptions::default(),
            )
            .await
    });

    // Wait until `.tmp-*` is written at full size (put has passed streaming and
    // is entering `spawn_blocking` where it blocks on `.dir-lock`).
    let deadline = std::time::Instant::now()
        + intentd_test_support::test_timeout(std::time::Duration::from_secs(10));
    loop {
        let tmp_ready = std::fs::read_dir(&parent_dir)
            .expect("read parent")
            .filter_map(Result::ok)
            .any(|e| {
                e.file_name().to_string_lossy().starts_with(".tmp-")
                    && e.metadata().is_ok_and(|m| m.len() == payload.len() as u64)
            });
        if tmp_ready {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for put temp file"
        );
        // timing-guard: short poll waiting for put to stage its temp file
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    // timing-guard: give put's spawn_blocking task time to enter flock on .dir-lock
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;

    put_handle.abort();
    let cancel_err = put_handle.await.expect_err("put task should be cancelled");
    assert!(cancel_err.is_cancelled());

    let tenant_probe = open_rw(&tenant_lock_path);
    assert!(
        matches!(tenant_probe.try_lock(), Err(TryLockError::WouldBlock)),
        "cancelled put must keep .tenant-lock held while blocking publish is still running"
    );

    let prefix = store.prefix(ObjectKind::Attachments, &["ws1"]).unwrap();
    let store_del_prefix = Arc::clone(&store);
    let prefix_clone = prefix.clone();
    let mut del_prefix_handle =
        tokio::spawn(async move { store_del_prefix.delete_prefix(&prefix_clone).await });

    // While `.dir-lock` is held, `delete_prefix` cannot acquire exclusive `.tenant-lock`.
    assert!(
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_millis(40)),
            &mut del_prefix_handle,
        )
        .await
        .is_err(),
        "delete_prefix must wait for cancelled put's blocking publish to finish"
    );

    drop(dir_lock_guard);
    let deleted = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        del_prefix_handle,
    )
    .await
    .expect("delete_prefix should complete once .dir-lock is released")
    .expect("join delete_prefix")
    .expect("delete_prefix ok");
    assert_eq!(
        deleted, 2,
        "delete_prefix should see both seed.bin and the finished put's inflight.bin"
    );

    // 2. Cancelled `delete`: re-seed, hold `.dir-lock`, cancel `delete` while its
    //    blocking task is waiting on `.dir-lock`, and verify `.tenant-lock` stays
    //    held until the blocking delete completes.
    store
        .put(
            &seed_key,
            PutBody::Bytes(Bytes::from_static(b"seed-2")),
            PutOptions::default(),
        )
        .await
        .expect("re-seed put");

    let dir_lock_guard = open_rw(&dir_lock_path);
    dir_lock_guard.lock().expect("lock .dir-lock exclusively");

    let store_del = Arc::clone(&store);
    let key_for_del = seed_key.clone();
    let del_handle = tokio::spawn(async move { store_del.delete(&key_for_del).await });

    let deadline = std::time::Instant::now()
        + intentd_test_support::test_timeout(std::time::Duration::from_secs(10));
    loop {
        match tenant_probe.try_lock() {
            Err(TryLockError::WouldBlock) => break,
            Ok(()) => {
                tenant_probe.unlock().expect("unlock probe");
            }
            Err(TryLockError::Error(err)) => panic!("unexpected probe try_lock error: {err}"),
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for delete to take .tenant-lock"
        );
        // timing-guard: short poll waiting for delete to acquire .tenant-lock
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    // timing-guard: give delete's spawn_blocking task time to enter flock on .dir-lock
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;

    del_handle.abort();
    let cancel_err = del_handle
        .await
        .expect_err("delete task should be cancelled");
    assert!(cancel_err.is_cancelled());

    assert!(
        matches!(tenant_probe.try_lock(), Err(TryLockError::WouldBlock)),
        "cancelled delete must keep .tenant-lock held while blocking delete is still running"
    );

    drop(dir_lock_guard);
    let deadline = std::time::Instant::now()
        + intentd_test_support::test_timeout(std::time::Duration::from_secs(10));
    loop {
        match tenant_probe.try_lock() {
            Ok(()) => {
                tenant_probe.unlock().expect("unlock probe");
                break;
            }
            Err(TryLockError::WouldBlock) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "timed out waiting for blocking delete to release .tenant-lock"
                );
                // timing-guard: short poll waiting for blocking delete to finish
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            Err(TryLockError::Error(err)) => panic!("unexpected probe try_lock error: {err}"),
        }
    }
    assert!(matches!(
        store.head(&seed_key).await,
        Err(ObjectStoreError::NotFound { .. })
    ));
}

#[tokio::test]
async fn head_and_ranged_get_use_sidecar_and_fall_back_on_mismatch_or_missing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = TenantStore::new(
        Arc::new(FsObjectStore::new(dir.path())),
        TenantId::new("t-r3-sidecar").unwrap(),
    );
    let key = store
        .key(ObjectKind::Repos, &["r1", "packs", "pack-a.pack"])
        .unwrap();
    let payload = b"0123456789abcdef-pack-payload";
    let put = store
        .put(
            &key,
            PutBody::Bytes(Bytes::from_static(payload)),
            PutOptions::default(),
        )
        .await
        .expect("put");

    let meta_path = dir
        .path()
        .join("tenants")
        .join("t-r3-sidecar")
        .join("repos")
        .join("r1")
        .join("packs")
        .join(".meta-pack-a.pack");
    let mut sidecar = std::fs::read(&meta_path).expect("sidecar must exist after put");
    assert_eq!(sidecar.len(), 81, "expected v1 81-byte sidecar");

    // 1. Prove O(1) sidecar path: keep the 49-byte header+stamp untouched and
    //    overwrite only the 32-byte sha256 digest (`[49..81]`). Both `head` and
    //    ranged `get` must trust the fresh stamp and return the sentinel ETag
    //    without hashing the object body.
    let sentinel_sha = [0xABu8; 32];
    let sentinel_etag = format!("\"{}\"", "ab".repeat(32));
    sidecar[49..81].copy_from_slice(&sentinel_sha);
    std::fs::write(&meta_path, &sidecar).expect("write tampered sha sidecar");

    let head_cached = store.head(&key).await.expect("head via sidecar");
    assert_eq!(head_cached.etag, sentinel_etag);
    assert_eq!(head_cached.sha256, Some(sentinel_sha));

    let range = ByteRange {
        start: 4,
        end_inclusive: 9,
    };
    let ranged_cached = store
        .get(&key, Some(range))
        .await
        .expect("ranged get via sidecar");
    assert_eq!(ranged_cached.meta.etag, sentinel_etag);
    assert_eq!(ranged_cached.meta.size, 6);
    let chunks: Vec<Bytes> = ranged_cached.body.try_collect().await.expect("collect");
    let slice: Vec<u8> = chunks.into_iter().flat_map(|b| b.to_vec()).collect();
    assert_eq!(slice, &payload[4..=9]);

    // 2. Prove mismatched-stamp fallback: corrupt the stored size field inside
    //    the stamp (`[17..25]`). Both `head` and ranged `get` must reject the
    //    stale sidecar, hash the open descriptor, and return the real ETag.
    sidecar[17] ^= 0xFF;
    std::fs::write(&meta_path, &sidecar).expect("write mismatched stamp sidecar");

    let head_fallback = store.head(&key).await.expect("head fallback on mismatch");
    assert_eq!(head_fallback.etag, put.etag);
    assert_eq!(head_fallback.sha256, Some(put.sha256));

    let ranged_fallback = store
        .get(&key, Some(range))
        .await
        .expect("ranged get fallback on mismatch");
    assert_eq!(ranged_fallback.meta.etag, put.etag);
    let chunks: Vec<Bytes> = ranged_fallback.body.try_collect().await.expect("collect");
    let slice: Vec<u8> = chunks.into_iter().flat_map(|b| b.to_vec()).collect();
    assert_eq!(slice, &payload[4..=9]);

    // 3. Prove missing-sidecar fallback: remove `.meta-*` completely. Both
    //    `head` and ranged `get` must still succeed with the true ETag.
    std::fs::remove_file(&meta_path).expect("remove sidecar");

    let head_missing = store.head(&key).await.expect("head fallback on missing");
    assert_eq!(head_missing.etag, put.etag);
    assert_eq!(head_missing.sha256, Some(put.sha256));

    let ranged_missing = store
        .get(&key, Some(range))
        .await
        .expect("ranged get fallback on missing");
    assert_eq!(ranged_missing.meta.etag, put.etag);
    let chunks: Vec<Bytes> = ranged_missing.body.try_collect().await.expect("collect");
    let slice: Vec<u8> = chunks.into_iter().flat_map(|b| b.to_vec()).collect();
    assert_eq!(slice, &payload[4..=9]);
}
