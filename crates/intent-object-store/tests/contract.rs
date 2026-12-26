//! Shared contract test suite for [`ObjectStore`] and [`TenantStore`], run
//! against both [`FsObjectStore`] and [`S3ObjectStore`] (backed by a real
//! `minio` process).
//!
//! S3 tests skip with a message when `minio` is not installed, unless
//! `INTENTD_REQUIRE_MINIO=1` (set on CI), where they fail.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures_util::stream::{self, TryStreamExt as _};
use intent_object_store::packs::{self, PackKind};
use intent_object_store::{
    ByteRange, FsObjectStore, ListOptions, ObjectKind, ObjectStore, ObjectStoreError,
    ParallelDownloadConfig, PutBody, PutOptions, TenantId, TenantStore,
};
use sha2::{Digest as _, Sha256};

const SHA_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(data);
    h.finalize().into()
}

fn deterministic_bytes(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| {
            let mixed = i
                .wrapping_mul(31)
                .wrapping_add(i >> 8)
                .wrapping_add(usize::from(seed));
            #[expect(
                clippy::cast_possible_truncation,
                reason = "intentional low-byte projection for deterministic test bytes"
            )]
            {
                mixed as u8
            }
        })
        .collect()
}

/// Full [`ObjectStore`] + [`TenantStore`] contract exercised identically on both backends.
async fn run_contract(backend: Arc<dyn ObjectStore>, expect_presign: bool) {
    let tenant_a = TenantStore::new(Arc::clone(&backend), TenantId::new("tenant-alpha").unwrap());
    let tenant_b = TenantStore::new(backend, TenantId::new("tenant-beta").unwrap());

    let att_prefix_a = tenant_a.prefix(ObjectKind::Attachments, &["ws-1"]).unwrap();
    let att_prefix_b = tenant_b.prefix(ObjectKind::Attachments, &["ws-1"]).unwrap();
    let note_prefix_a = tenant_a.prefix(ObjectKind::NoteAssets, &[]).unwrap();

    // 1. Empty listing on a fresh prefix.
    let empty_page = tenant_a
        .list(&att_prefix_a, ListOptions::default())
        .await
        .expect("list empty");
    assert!(empty_page.objects.is_empty());
    assert!(empty_page.next_continuation_token.is_none());

    // 2. Missing key returns NotFound on head and get.
    let missing_key = tenant_a
        .key(ObjectKind::Attachments, &["ws-1", "missing.bin"])
        .unwrap();
    assert!(matches!(
        tenant_a.head(&missing_key).await,
        Err(ObjectStoreError::NotFound { .. })
    ));
    assert!(matches!(
        tenant_a.get(&missing_key, None).await,
        Err(ObjectStoreError::NotFound { .. })
    ));

    // 3. Put from Bytes + head + streaming get + ranged get + InvalidRange.
    let key1 = tenant_a
        .key(ObjectKind::Attachments, &["ws-1", "doc-1.bin"])
        .unwrap();
    let payload1 = Bytes::from(deterministic_bytes(4096, 1));
    let put1 = tenant_a
        .put(
            &key1,
            PutBody::from_bytes(payload1.clone()),
            PutOptions::default()
                .with_content_length(payload1.len() as u64)
                .with_content_type("application/octet-stream"),
        )
        .await
        .expect("put bytes");
    assert_eq!(put1.bytes, payload1.len() as u64);
    assert_eq!(put1.sha256, sha256_bytes(&payload1));
    assert!(!put1.etag.is_empty());

    // Content-length mismatch is refused.
    let mismatch_key = tenant_a
        .key(ObjectKind::Attachments, &["ws-1", "bad-len.bin"])
        .unwrap();
    assert!(matches!(
        tenant_a
            .put(
                &mismatch_key,
                PutBody::from_bytes(Bytes::from_static(b"abc")),
                PutOptions::default().with_content_length(99),
            )
            .await,
        Err(ObjectStoreError::ChecksumMismatch { .. })
    ));

    let head1 = tenant_a.head(&key1).await.expect("head key1");
    assert_eq!(head1.size, payload1.len() as u64);
    assert_eq!(head1.etag, put1.etag);
    if let Some(sha) = head1.sha256 {
        assert_eq!(sha, put1.sha256);
    }

    let got1 = tenant_a
        .get(&key1, None)
        .await
        .expect("get key1")
        .collect_bytes()
        .await
        .expect("collect key1");
    assert_eq!(got1, payload1);

    let range = ByteRange::new(100, 355).unwrap();
    let got_range = tenant_a
        .get_range(&key1, range)
        .await
        .expect("ranged get")
        .collect_bytes()
        .await
        .expect("collect range");
    assert_eq!(got_range.as_ref(), &payload1[100..=355]);

    let oob_range = ByteRange::new(10_000, 10_100).unwrap();
    assert!(matches!(
        tenant_a.get(&key1, Some(oob_range)).await,
        Err(ObjectStoreError::InvalidRange { .. })
    ));

    // If-Match on a missing key must fail with PreconditionFailed.
    assert!(matches!(
        tenant_a
            .put(
                &missing_key,
                PutBody::from_bytes(Bytes::from_static(b"nope")),
                PutOptions::default().if_match("\"00000000000000000000000000000000\""),
            )
            .await,
        Err(ObjectStoreError::PreconditionFailed { .. })
    ));

    // 0-byte object round-trip: put, head, get, get_range -> InvalidRange, parallel downloads.
    let zero_key = tenant_a
        .key(ObjectKind::NoteAssets, &["note-1", "empty.bin"])
        .unwrap();
    let put_zero = tenant_a
        .put(
            &zero_key,
            PutBody::from_bytes(Bytes::new()),
            PutOptions::default(),
        )
        .await
        .expect("put 0-byte object");
    assert_eq!(put_zero.bytes, 0);
    assert_eq!(put_zero.sha256, sha256_bytes(&[]));
    let head_zero = tenant_a.head(&zero_key).await.expect("head 0-byte object");
    assert_eq!(head_zero.size, 0);
    assert!(tenant_a
        .get(&zero_key, None)
        .await
        .unwrap()
        .collect_bytes()
        .await
        .unwrap()
        .is_empty());
    assert!(matches!(
        tenant_a
            .get_range(&zero_key, ByteRange::new(0, 0).unwrap())
            .await,
        Err(ObjectStoreError::InvalidRange { .. })
    ));
    assert!(tenant_a
        .download_parallel_bytes(&zero_key, ParallelDownloadConfig::default())
        .await
        .unwrap()
        .is_empty());
    let zero_stream: Vec<Bytes> = tenant_a
        .get_parallel_stream(&zero_key, ParallelDownloadConfig::default())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert!(zero_stream.is_empty());
    tenant_a
        .delete(&zero_key)
        .await
        .expect("delete 0-byte object");

    // 4. Conditional puts: If-None-Match: * and If-Match: <etag>.
    let cond_key = tenant_a
        .key(ObjectKind::NoteAssets, &["note-1", "img.png"])
        .unwrap();
    let first_create = tenant_a
        .put(
            &cond_key,
            PutBody::from_bytes(Bytes::from_static(b"v1")),
            PutOptions::default().if_none_match_any(),
        )
        .await
        .expect("create-only succeeds on new key");

    // Second create-only must fail with PreconditionFailed.
    assert!(matches!(
        tenant_a
            .put(
                &cond_key,
                PutBody::from_bytes(Bytes::from_static(b"v2")),
                PutOptions::default().if_none_match_any(),
            )
            .await,
        Err(ObjectStoreError::PreconditionFailed { .. })
    ));

    // If-Match with wrong ETag must fail with PreconditionFailed.
    assert!(matches!(
        tenant_a
            .put(
                &cond_key,
                PutBody::from_bytes(Bytes::from_static(b"v2")),
                PutOptions::default().if_match("\"00000000000000000000000000000000\""),
            )
            .await,
        Err(ObjectStoreError::PreconditionFailed { .. })
    ));

    // If-Match with current ETag succeeds and advances ETag.
    let updated = tenant_a
        .put(
            &cond_key,
            PutBody::from_bytes(Bytes::from_static(b"v2-updated")),
            PutOptions::default().if_match(&first_create.etag),
        )
        .await
        .expect("If-Match with current ETag succeeds");
    assert_ne!(updated.etag, first_create.etag);
    assert_eq!(
        tenant_a
            .get(&cond_key, None)
            .await
            .unwrap()
            .collect_bytes()
            .await
            .unwrap()
            .as_ref(),
        b"v2-updated"
    );

    // Stale ETag now fails.
    assert!(matches!(
        tenant_a
            .put(
                &cond_key,
                PutBody::from_bytes(Bytes::from_static(b"v3")),
                PutOptions::default().if_match(&first_create.etag),
            )
            .await,
        Err(ObjectStoreError::PreconditionFailed { .. })
    ));

    // 5. Streaming put + multipart upload (> 5 MiB) + parallel ranged download (bytes & file).
    let large_len = 6 * 1024 * 1024 + 12_345;
    let large_bytes = deterministic_bytes(large_len, 7);
    let large_key = tenant_a
        .key(ObjectKind::Attachments, &["ws-1", "large-stream.bin"])
        .unwrap();
    let chunks: Vec<intent_object_store::Result<Bytes>> = large_bytes
        .chunks(512 * 1024)
        .map(|c| Ok(Bytes::copy_from_slice(c)))
        .collect();
    let put_large = tenant_a
        .put(
            &large_key,
            PutBody::from_stream(stream::iter(chunks)),
            PutOptions::default().with_content_length(large_len as u64),
        )
        .await
        .expect("streaming multipart put");
    assert_eq!(put_large.bytes, large_len as u64);
    assert_eq!(put_large.sha256, sha256_bytes(&large_bytes));

    // head() on a multipart object must never return a mismatched composite checksum.
    let head_large = tenant_a.head(&large_key).await.expect("head large");
    assert_eq!(head_large.size, large_len as u64);
    if let Some(sha) = head_large.sha256 {
        assert_eq!(sha, sha256_bytes(&large_bytes));
    }

    let dl_cfg = ParallelDownloadConfig {
        chunk_size: 1024 * 1024,
        max_concurrency: 4,
    };
    let got_large = tenant_a
        .download_parallel_bytes(&large_key, dl_cfg)
        .await
        .expect("parallel download bytes");
    assert_eq!(got_large.as_ref(), large_bytes.as_slice());

    let dl_dir = tempfile::tempdir().expect("dl tempdir");
    let dl_file = dl_dir.path().join("large.bin");
    let written = tenant_a
        .download_parallel_to_file(&large_key, &dl_file, dl_cfg)
        .await
        .expect("parallel download file");
    assert_eq!(written, large_len as u64);
    assert_eq!(std::fs::read(&dl_file).unwrap(), large_bytes);

    // Parallel ranged-read stream in byte order.
    let stream_chunks: Vec<Bytes> = tenant_a
        .get_parallel_stream(&large_key, dl_cfg)
        .await
        .expect("parallel stream")
        .try_collect()
        .await
        .expect("collect parallel stream");
    let stream_joined: Vec<u8> = stream_chunks.into_iter().flat_map(|b| b.to_vec()).collect();
    assert_eq!(stream_joined, large_bytes);

    // put_file with a >5 MiB file on disk -> multipart upload with whole-body SHA-256.
    let file_key = tenant_a
        .key(ObjectKind::Attachments, &["ws-file", "upload.bin"])
        .unwrap();
    let put_file_res = tenant_a
        .put_file(&file_key, &dl_file, PutOptions::default())
        .await
        .expect("put_file multipart");
    assert_eq!(put_file_res.bytes, large_len as u64);
    assert_eq!(put_file_res.sha256, sha256_bytes(&large_bytes));
    assert_eq!(
        tenant_a
            .download_parallel_bytes(&file_key, dl_cfg)
            .await
            .unwrap()
            .as_ref(),
        large_bytes.as_slice()
    );
    let file_prefix = tenant_a
        .prefix(ObjectKind::Attachments, &["ws-file"])
        .unwrap();
    assert_eq!(tenant_a.delete_prefix(&file_prefix).await.unwrap(), 1);
    assert!(tenant_a.list_all(&file_prefix).await.unwrap().is_empty());

    // 6. List pagination (`max_keys: Some(2)`) + prefix & tenant isolation + age.
    for i in 0u8..4 {
        let k = tenant_a
            .key(ObjectKind::Attachments, &["ws-1", &format!("page-{i}.bin")])
            .unwrap();
        tenant_a
            .put(
                &k,
                PutBody::from_bytes(Bytes::from(vec![i; 32])),
                PutOptions::default(),
            )
            .await
            .expect("put page item");
    }
    // Put an object in tenant_b under the same relative path to prove tenant isolation.
    let key_b = tenant_b
        .key(ObjectKind::Attachments, &["ws-1", "doc-1.bin"])
        .unwrap();
    tenant_b
        .put(
            &key_b,
            PutBody::from_bytes(Bytes::from_static(b"tenant-b-secret")),
            PutOptions::default(),
        )
        .await
        .expect("put tenant_b");

    let mut collected_keys = Vec::new();
    let mut token = None;
    let mut pages = 0usize;
    loop {
        let page = tenant_a
            .list(
                &att_prefix_a,
                ListOptions {
                    max_keys: Some(2),
                    continuation_token: token,
                },
            )
            .await
            .expect("paginated list");
        pages += 1;
        assert!(page.objects.len() <= 2);
        let future_now = SystemTime::now() + Duration::from_secs(60);
        for obj in &page.objects {
            assert_eq!(obj.key.tenant(), tenant_a.tenant());
            let age = obj.age(future_now);
            assert!(
                age >= Duration::from_secs(30) && age < Duration::from_secs(600),
                "unexpected age {age:?}"
            );
            collected_keys.push(obj.key.as_str().to_owned());
        }
        match page.next_continuation_token {
            Some(next) => token = Some(next),
            None => break,
        }
    }
    assert!(
        pages >= 3,
        "expected >= 3 pages for 6 items with max_keys=2, got {pages}"
    );
    assert_eq!(collected_keys.len(), 6);
    let mut sorted = collected_keys.clone();
    sorted.sort();
    assert_eq!(collected_keys, sorted);
    assert_eq!(tenant_b.list_all(&att_prefix_b).await.unwrap().len(), 1);
    assert_eq!(tenant_a.list_all(&note_prefix_a).await.unwrap().len(), 1);

    // 7. Cross-tenant key refusal on every TenantStore operation.
    assert!(matches!(
        tenant_a
            .put(
                &key_b,
                PutBody::from_bytes(Bytes::from_static(b"x")),
                PutOptions::default()
            )
            .await,
        Err(ObjectStoreError::CrossTenantAccess { .. })
    ));
    assert!(matches!(
        tenant_a.get(&key_b, None).await,
        Err(ObjectStoreError::CrossTenantAccess { .. })
    ));
    assert!(matches!(
        tenant_a.head(&key_b).await,
        Err(ObjectStoreError::CrossTenantAccess { .. })
    ));
    assert!(matches!(
        tenant_a.list(&att_prefix_b, ListOptions::default()).await,
        Err(ObjectStoreError::CrossTenantAccess { .. })
    ));
    assert!(matches!(
        tenant_a.delete(&key_b).await,
        Err(ObjectStoreError::CrossTenantAccess { .. })
    ));
    assert!(matches!(
        tenant_a.delete_prefix(&att_prefix_b).await,
        Err(ObjectStoreError::CrossTenantAccess { .. })
    ));
    assert!(matches!(
        tenant_a.presign_get(&key_b, Duration::from_secs(60)).await,
        Err(ObjectStoreError::CrossTenantAccess { .. })
    ));

    // 8. presign_get behavior.
    match tenant_a.presign_get(&key1, Duration::from_secs(120)).await {
        Ok(presigned) => {
            assert!(expect_presign, "unexpected presign_get support");
            assert!(presigned.expires_at > SystemTime::now());
            #[expect(
                clippy::disallowed_methods,
                reason = "contract test fetching a presigned URL from local test object store"
            )]
            let resp = reqwest::get(&presigned.url)
                .await
                .expect("HTTP GET presigned URL");
            assert!(resp.status().is_success(), "status: {}", resp.status());
            let body = resp.bytes().await.expect("presigned body");
            assert_eq!(body, payload1);
        }
        Err(ObjectStoreError::Unsupported(_)) => {
            assert!(!expect_presign, "S3 backend must support presign_get");
        }
        Err(other) => panic!("unexpected presign_get error: {other:?}"),
    }

    // 9. Pack helpers module on top of TenantStore.
    let pack_res = packs::put_pack(
        &tenant_a,
        "repo-42",
        SHA_A,
        PutBody::from_bytes(Bytes::from_static(b"PACK-DATA")),
        PutBody::from_bytes(Bytes::from_static(b"IDX-DATA")),
    )
    .await
    .expect("packs::put_pack");
    assert_eq!(pack_res.pack.bytes, 9);
    assert_eq!(pack_res.idx.bytes, 8);
    let repo_prefix = packs::repo_packs_prefix(&tenant_a, "repo-42").unwrap();
    assert_eq!(tenant_a.list_all(&repo_prefix).await.unwrap().len(), 2);
    let pkey = packs::pack_key(&tenant_a, "repo-42", SHA_A, PackKind::Pack).unwrap();
    assert_eq!(
        tenant_a
            .get(&pkey, None)
            .await
            .unwrap()
            .collect_bytes()
            .await
            .unwrap()
            .as_ref(),
        b"PACK-DATA"
    );
    packs::delete_pack(&tenant_a, "repo-42", SHA_A)
        .await
        .expect("packs::delete_pack");
    assert!(tenant_a.list_all(&repo_prefix).await.unwrap().is_empty());

    // 10. Delete + idempotent delete of missing key + delete_prefix.
    tenant_a.delete(&key1).await.expect("delete key1");
    assert!(matches!(
        tenant_a.head(&key1).await,
        Err(ObjectStoreError::NotFound { .. })
    ));
    tenant_a
        .delete(&key1)
        .await
        .expect("idempotent second delete");
    tenant_a
        .delete(&missing_key)
        .await
        .expect("idempotent delete missing");

    let deleted_count = tenant_a
        .delete_prefix(&att_prefix_a)
        .await
        .expect("delete_prefix att_prefix_a");
    assert_eq!(deleted_count, 5);
    assert!(tenant_a.list_all(&att_prefix_a).await.unwrap().is_empty());
    // Idempotent second delete_prefix returns 0; other tenant and other kind untouched.
    assert_eq!(tenant_a.delete_prefix(&att_prefix_a).await.unwrap(), 0);
    assert_eq!(tenant_b.list_all(&att_prefix_b).await.unwrap().len(), 1);
    assert_eq!(tenant_a.list_all(&note_prefix_a).await.unwrap().len(), 1);
}

#[tokio::test]
async fn parallel_downloads_reject_overwrite_between_ranges() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use intent_object_store::{
        GetResponse, KeyPrefix, ListPage, ObjectKey, ObjectMeta, PresignedUrl, PutResult,
    };

    /// Wraps an `ObjectStore` and overwrites `target_key` with an equal-sized
    /// replacement immediately after the first ranged GET is served.
    struct OverwriteAfterFirstRange {
        inner: Arc<dyn ObjectStore>,
        target_key: ObjectKey,
        replacement: Bytes,
        ranged_gets: AtomicUsize,
    }

    #[async_trait]
    impl ObjectStore for OverwriteAfterFirstRange {
        async fn put(
            &self,
            key: &ObjectKey,
            body: PutBody,
            opts: PutOptions,
        ) -> intent_object_store::Result<PutResult> {
            self.inner.put(key, body, opts).await
        }

        async fn get(
            &self,
            key: &ObjectKey,
            range: Option<ByteRange>,
        ) -> intent_object_store::Result<GetResponse> {
            let resp = self.inner.get(key, range).await?;
            if range.is_some()
                && key == &self.target_key
                && self.ranged_gets.fetch_add(1, Ordering::SeqCst) == 0
            {
                self.inner
                    .put(
                        &self.target_key,
                        PutBody::from_bytes(self.replacement.clone()),
                        PutOptions::default(),
                    )
                    .await
                    .expect("overwrite between ranges");
            }
            Ok(resp)
        }

        async fn head(&self, key: &ObjectKey) -> intent_object_store::Result<ObjectMeta> {
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &KeyPrefix,
            opts: ListOptions,
        ) -> intent_object_store::Result<ListPage> {
            self.inner.list(prefix, opts).await
        }

        async fn delete(&self, key: &ObjectKey) -> intent_object_store::Result<()> {
            self.inner.delete(key).await
        }

        async fn delete_prefix(&self, prefix: &KeyPrefix) -> intent_object_store::Result<u64> {
            self.inner.delete_prefix(prefix).await
        }

        async fn presign_get(
            &self,
            key: &ObjectKey,
            expires_in: Duration,
        ) -> intent_object_store::Result<PresignedUrl> {
            self.inner.presign_get(key, expires_in).await
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let inner: Arc<dyn ObjectStore> = Arc::new(FsObjectStore::new(dir.path()));
    let tenant_id = TenantId::new("tenant-race").unwrap();
    let base_store = TenantStore::new(Arc::clone(&inner), tenant_id.clone());
    let key = base_store
        .key(ObjectKind::Attachments, &["ws-1", "mutating.bin"])
        .unwrap();

    // 256 KiB object, downloaded in 64 KiB chunks with concurrency 1 so the
    // overwrite between chunk 0 and chunk 1 is 100% deterministic.
    let v1 = Bytes::from(deterministic_bytes(256 * 1024, 1));
    let v2 = Bytes::from(deterministic_bytes(256 * 1024, 2));
    let cfg = ParallelDownloadConfig {
        chunk_size: 64 * 1024,
        max_concurrency: 1,
    };

    // 1. download_parallel_bytes
    base_store
        .put(&key, PutBody::from_bytes(v1.clone()), PutOptions::default())
        .await
        .unwrap();
    let wrapped = TenantStore::new(
        Arc::new(OverwriteAfterFirstRange {
            inner: Arc::clone(&inner),
            target_key: key.clone(),
            replacement: v2.clone(),
            ranged_gets: AtomicUsize::new(0),
        }),
        tenant_id.clone(),
    );
    assert!(matches!(
        wrapped.download_parallel_bytes(&key, cfg).await,
        Err(ObjectStoreError::PreconditionFailed { .. })
    ));

    // 2. download_parallel_to_file (must fail AND not publish a mixed file)
    base_store
        .put(&key, PutBody::from_bytes(v1.clone()), PutOptions::default())
        .await
        .unwrap();
    let wrapped = TenantStore::new(
        Arc::new(OverwriteAfterFirstRange {
            inner: Arc::clone(&inner),
            target_key: key.clone(),
            replacement: v2.clone(),
            ranged_gets: AtomicUsize::new(0),
        }),
        tenant_id.clone(),
    );
    let out_path = dir.path().join("should-not-exist.bin");
    assert!(matches!(
        wrapped
            .download_parallel_to_file(&key, &out_path, cfg)
            .await,
        Err(ObjectStoreError::PreconditionFailed { .. })
    ));
    assert!(
        !out_path.exists(),
        "failed parallel download must not publish partial/mixed destination file"
    );

    // 3. get_parallel_stream
    base_store
        .put(&key, PutBody::from_bytes(v1), PutOptions::default())
        .await
        .unwrap();
    let wrapped = TenantStore::new(
        Arc::new(OverwriteAfterFirstRange {
            inner,
            target_key: key.clone(),
            replacement: v2,
            ranged_gets: AtomicUsize::new(0),
        }),
        tenant_id,
    );
    let stream_res: intent_object_store::Result<Vec<Bytes>> = wrapped
        .get_parallel_stream(&key, cfg)
        .await
        .expect("stream starts")
        .try_collect()
        .await;
    assert!(matches!(
        stream_res,
        Err(ObjectStoreError::PreconditionFailed { .. })
    ));
}

#[tokio::test]
async fn filesystem_backend_passes_contract() {
    let dir = tempfile::tempdir().expect("fs store tempdir");
    let backend: Arc<dyn ObjectStore> = Arc::new(FsObjectStore::new(dir.path()));
    run_contract(backend, false).await;
}

#[cfg(unix)]
#[tokio::test]
async fn s3_backend_passes_contract_against_minio() {
    use intent_object_store::{S3ObjectStore, S3ObjectStoreConfig, StaticCredentials};
    use intentd_test_support::minio::MinioServer;

    let Some(minio) = MinioServer::start().await else {
        return;
    };

    let mut config = S3ObjectStoreConfig::new("intent-objects-test");
    config.region = Some("us-east-2".to_owned());
    config.endpoint_url = Some(minio.endpoint_url());
    config.force_path_style = true;
    config.static_credentials = Some(StaticCredentials {
        access_key_id: minio.access_key().to_owned(),
        secret_access_key: minio.secret_key().to_owned(),
        session_token: None,
    });
    config.multipart_threshold = 5 * 1024 * 1024;
    config.multipart_part_size = 5 * 1024 * 1024;
    config.max_concurrency = 4;

    let store = S3ObjectStore::new(config)
        .await
        .expect("initialize S3ObjectStore");
    store.ensure_bucket().await.expect("create bucket");

    let backend: Arc<dyn ObjectStore> = Arc::new(store);
    run_contract(backend, true).await;
}
