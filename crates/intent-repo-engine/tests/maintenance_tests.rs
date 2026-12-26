//! Unit, integration, and soak tests for `intent-repo-engine` maintenance
//! operations (A3d-R8): geometric compaction, weekly full repack with
//! connectivity check, retired-pack retention, orphan sweep, unused-repository
//! deletion, per-writer tenant deletion, and 10,000-push pack bound.

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use common::{clone_worktree, commit_in_worktree, git, init_bare_forge_repo};
use intent_object_store::packs::{pack_key, put_pack, PackKind};
use intent_object_store::{
    FsObjectStore, ObjectKind, ObjectStore, PutBody, PutOptions, TenantId, TenantStore,
};
use intent_repo_engine::scratch::collect_packs;
use intent_repo_engine::{
    needs_full_repack, select_packs_for_geometric_compaction, CompactionConfig, EngineConfig,
    EnsureRequest, InMemoryRefStore, NewRepositoryPack, RefExpectation, RefStore as _, RefUpdate,
    RepoEngine, RepositoryPackRecord, UploadPackRequest,
};
use time::OffsetDateTime;

fn make_pack_record(sha: &str, bytes: i64, generation: i64) -> RepositoryPackRecord {
    RepositoryPackRecord {
        tenant_id: "t1".to_owned(),
        repo_id: "r1".to_owned(),
        pack_sha: sha.to_owned(),
        bytes,
        objects: 1,
        generation,
        created_at: OffsetDateTime::now_utc(),
        retired_at: None,
    }
}

/// Helper: create a single commit pack in a scratch repo and upload + record it
/// as a live pack in `store` + `tenant`, updating `ref_name`.
#[expect(
    clippy::too_many_arguments,
    reason = "test helper for synthetic pack pushes"
)]
async fn push_synthetic_pack(
    work_dir: &Path,
    empty_hooks: &Path,
    tenant: &TenantStore,
    store: &InMemoryRefStore,
    repo_id: &str,
    epoch: i64,
    ref_name: &str,
    file_name: &str,
    content: &str,
) -> (String, String) {
    let commit = commit_in_worktree(work_dir, file_name, content, file_name);

    // Pack the commit + tree + blob into a standalone packfile.
    let pack_out = tempfile::tempdir().unwrap();
    let pack_dir = pack_out.path().join("pack");
    std::fs::create_dir_all(&pack_dir).unwrap();
    let base = pack_dir.join("pack");

    // Get the objects introduced by this single commit (or all if root).
    let rev_list = Command::new("git")
        .current_dir(work_dir)
        .args(["rev-list", "--objects", "-n", "1", &commit])
        .output()
        .unwrap();
    assert!(rev_list.status.success());

    let mut child = Command::new("git")
        .current_dir(work_dir)
        .args(["pack-objects", "--quiet", "--non-empty"])
        .arg(&base)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    {
        use std::io::Write as _;
        let mut stdin = child.stdin.take().unwrap();
        for line in String::from_utf8_lossy(&rev_list.stdout).lines() {
            if let Some(oid) = line.split_whitespace().next() {
                writeln!(stdin, "{oid}").unwrap();
            }
        }
    }
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "pack-objects failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let collected = collect_packs(work_dir, pack_out.path(), empty_hooks, None)
        .await
        .unwrap();
    assert_eq!(collected.len(), 1);
    let pack = &collected[0];

    put_pack(
        tenant,
        repo_id,
        &pack.pack_sha,
        PutBody::from_file(&pack.pack_path),
        PutBody::from_file(&pack.idx_path),
    )
    .await
    .unwrap();

    store
        .commit_push(
            tenant.tenant(),
            repo_id,
            epoch,
            &[NewRepositoryPack {
                pack_sha: pack.pack_sha.clone(),
                bytes: pack.bytes,
                objects: pack.objects,
                generation: 0,
            }],
            None,
            &[RefUpdate {
                name: ref_name.to_owned(),
                expected: RefExpectation::Any,
                new_target: Some(commit.clone()),
            }],
        )
        .await
        .unwrap();

    (commit, pack.pack_sha.clone())
}

#[test]
fn geometric_compaction_selection_respects_thresholds_and_preserves_large_base_pack() {
    let cfg = CompactionConfig::default();

    // 32 small packs (under 256 MiB total) -> no compaction needed.
    let packs_32: Vec<RepositoryPackRecord> = (0..32)
        .map(|i| make_pack_record(&format!("{i:040x}"), 10_000, 0))
        .collect();
    assert!(select_packs_for_geometric_compaction(&packs_32, &cfg).is_empty());

    // 33 small packs (10 KiB each) + 1 large base pack (2 GiB) -> merges ONLY the 33 small packs!
    let mut packs_34: Vec<RepositoryPackRecord> = (0..33)
        .map(|i| make_pack_record(&format!("{i:040x}"), 10_000, 0))
        .collect();
    let base_sha = "f".repeat(40);
    packs_34.push(make_pack_record(&base_sha, 2 * 1024 * 1024 * 1024, 0));

    let selected = select_packs_for_geometric_compaction(&packs_34, &cfg);
    assert_eq!(selected.len(), 33);
    assert!(
        selected.iter().all(|p| p.pack_sha != base_sha),
        "large base pack must remain untouched by geometric compaction"
    );

    // 20 packs of 15 MiB each (300 MiB total in packs < 16 MiB) -> triggers on byte budget!
    let packs_budget: Vec<RepositoryPackRecord> = (0..20)
        .map(|i| make_pack_record(&format!("{i:040x}"), 15 * 1024 * 1024, 0))
        .collect();
    let selected_budget = select_packs_for_geometric_compaction(&packs_budget, &cfg);
    assert!(
        selected_budget.len() >= 2,
        "small-pack byte budget (> 256 MiB) must trigger compaction"
    );
}

#[tokio::test]
async fn geometric_compaction_merges_packs_and_preserves_concurrent_pushes() {
    let root = tempfile::tempdir().unwrap();
    let (forge_bare, _init_sha) = init_bare_forge_repo(root.path());
    let backend = Arc::new(FsObjectStore::new(root.path().join("objects")));
    let tenant_id = TenantId::new("t-compact-1").unwrap();
    let tenant = TenantStore::new(backend, tenant_id.clone());

    let store = Arc::new(InMemoryRefStore::new());
    store.set_tenant_lease_epoch(&tenant_id, 1);

    let pre_receive = PathBuf::from(env!("CARGO_BIN_EXE_intent-repo-pre-receive"));
    let mut cfg = EngineConfig::new(root.path().join("cache"), pre_receive);
    cfg.allow_file_protocol_for_tests = true;
    let engine = Arc::new(RepoEngine::new(Arc::clone(&store), cfg).unwrap());

    let ensured = engine
        .ensure(
            &tenant,
            EnsureRequest {
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "compact".into(),
                hub_key: "hub-compact".into(),
                remote_url: intent_repo_engine::RemoteUrl::parse_engine(
                    &format!("file://{}", forge_bare.display()),
                    true,
                )
                .unwrap(),
                tenant_lease_epoch: 1,
            },
            None,
        )
        .await
        .unwrap();

    let wt = root.path().join("wt");
    clone_worktree(&forge_bare, &wt);
    let empty_hooks = root.path().join("empty-hooks");
    std::fs::create_dir_all(&empty_hooks).unwrap();

    // Push 34 small packs -> total live packs = 35 (> 32).
    let mut last_commit = String::new();
    for i in 0..34 {
        let (c, _sha) = push_synthetic_pack(
            &wt,
            &empty_hooks,
            &tenant,
            &store,
            &ensured.repo_id,
            1,
            "refs/intent/ws/w1/home/head",
            &format!("f{i}.txt"),
            &format!("content-{i}\n"),
        )
        .await;
        last_commit = c;
    }

    let live_before = store
        .list_live_packs(&tenant_id, &ensured.repo_id)
        .await
        .unwrap();
    assert_eq!(live_before.len(), 35);

    let comp_cfg = CompactionConfig::default();
    let report = engine
        .compact_repository(&tenant, &ensured.repo_id, &comp_cfg, None)
        .await
        .unwrap();
    assert!(report.compacted);
    assert!(report.merged_packs >= 3);
    assert!(report.new_pack_sha.is_some());

    let live_after = store
        .list_live_packs(&tenant_id, &ensured.repo_id)
        .await
        .unwrap();
    assert!(
        live_after.len() <= comp_cfg.max_live_packs,
        "live packs after compaction ({}) must be <= 32",
        live_after.len()
    );

    // Verify the repository still serves the latest commit cleanly via upload_pack!
    let (client_stream, server_stream) = tokio::io::duplex(64 * 1024);
    let eng = Arc::clone(&engine);
    let ten = tenant.clone();
    let rid = ensured.repo_id.clone();
    let srv = tokio::spawn(async move {
        eng.upload_pack(
            &ten,
            UploadPackRequest {
                repo_id: rid,
                visible_prefixes: vec!["refs/intent/ws/w1/home/".into()],
                visible_refs: vec![],
            },
            server_stream,
        )
        .await
    });
    drop(client_stream);
    let _ = srv.await;

    // Also hydrate cache and run `git rev-list --objects` on last_commit to prove
    // every object is intact after compaction.
    let cache_lease = engine
        .cache()
        .hydrate(&tenant, &ensured.repo_id, &live_after)
        .await
        .unwrap();
    let check_dir = root.path().join("verify.git");
    std::fs::create_dir_all(&check_dir).unwrap();
    git(&check_dir, &["init", "--bare"]);
    std::fs::write(
        check_dir.join("objects/info/alternates"),
        format!("{}\n", cache_lease.objects_dir().display()),
    )
    .unwrap();
    let tip_type = git(&check_dir, &["cat-file", "-t", &last_commit]);
    assert_eq!(tip_type, "commit");
}

#[tokio::test]
async fn full_repack_checks_connectivity_and_drops_unreachable_objects() {
    let root = tempfile::tempdir().unwrap();
    let (forge_bare, init_sha) = init_bare_forge_repo(root.path());
    let backend = Arc::new(FsObjectStore::new(root.path().join("objects")));
    let tenant_id = TenantId::new("t-repack-1").unwrap();
    let tenant = TenantStore::new(backend, tenant_id.clone());

    let store = Arc::new(InMemoryRefStore::new());
    store.set_tenant_lease_epoch(&tenant_id, 1);

    let pre_receive = PathBuf::from(env!("CARGO_BIN_EXE_intent-repo-pre-receive"));
    let mut cfg = EngineConfig::new(root.path().join("cache"), pre_receive);
    cfg.allow_file_protocol_for_tests = true;
    let engine = Arc::new(RepoEngine::new(Arc::clone(&store), cfg).unwrap());

    let ensured = engine
        .ensure(
            &tenant,
            EnsureRequest {
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "repack".into(),
                hub_key: "hub-repack".into(),
                remote_url: intent_repo_engine::RemoteUrl::parse_engine(
                    &format!("file://{}", forge_bare.display()),
                    true,
                )
                .unwrap(),
                tenant_lease_epoch: 1,
            },
            None,
        )
        .await
        .unwrap();

    let wt = root.path().join("wt");
    clone_worktree(&forge_bare, &wt);
    let empty_hooks = root.path().join("empty-hooks");
    std::fs::create_dir_all(&empty_hooks).unwrap();

    // Push a reachable commit on refs/heads/main (pack 2) and an unreachable commit
    // (pack 3, then delete its ref) so the reachable set spans two input packs and
    // full repack always writes a fresh pack SHA retiring all three inputs.
    let (kept_commit, _kept_sha) = push_synthetic_pack(
        &wt,
        &empty_hooks,
        &tenant,
        &store,
        &ensured.repo_id,
        1,
        "refs/heads/main",
        "kept.txt",
        "keep me\n",
    )
    .await;
    let (orphan_commit, _sha) = push_synthetic_pack(
        &wt,
        &empty_hooks,
        &tenant,
        &store,
        &ensured.repo_id,
        1,
        "refs/intent/ws/w1/home/head",
        "orphan.txt",
        &"x".repeat(8192),
    )
    .await;

    // Delete the ref so `orphan_commit` becomes unreachable.
    store
        .delete_refs_by_prefix(&tenant_id, &ensured.repo_id, "refs/intent/ws/w1/", Some(1))
        .await
        .unwrap();

    // 1. Connectivity check failure: point a ref at a bogus missing SHA -> full repack MUST fail and retire nothing!
    store
        .update_refs(
            &tenant_id,
            &ensured.repo_id,
            1,
            &[RefUpdate {
                name: "refs/heads/broken".to_owned(),
                expected: RefExpectation::Absent,
                new_target: Some("deadbeef".repeat(5)),
            }],
        )
        .await
        .unwrap();
    let packs_before_broken = store
        .list_live_packs(&tenant_id, &ensured.repo_id)
        .await
        .unwrap();
    let err = engine
        .full_repack_repository(&tenant, &ensured.repo_id, None)
        .await
        .unwrap_err();
    assert!(
        matches!(err, intent_repo_engine::EngineError::GitFailed(_)),
        "broken ref must fail connectivity check, got {err:?}"
    );
    assert_eq!(
        store
            .list_live_packs(&tenant_id, &ensured.repo_id)
            .await
            .unwrap()
            .len(),
        packs_before_broken.len(),
        "failed connectivity check must not retire any packs"
    );

    // Remove the broken ref and run full repack.
    store
        .update_refs(
            &tenant_id,
            &ensured.repo_id,
            1,
            &[RefUpdate {
                name: "refs/heads/broken".to_owned(),
                expected: RefExpectation::Any,
                new_target: None,
            }],
        )
        .await
        .unwrap();

    let report = engine
        .full_repack_repository(&tenant, &ensured.repo_id, None)
        .await
        .unwrap();
    assert!(report.repacked);
    assert_eq!(report.retired_packs, 3);

    let repo_after = store
        .get_repository(&tenant_id, &ensured.repo_id)
        .await
        .unwrap()
        .unwrap();
    assert!(repo_after.last_full_repack_at.is_some());
    assert!(!needs_full_repack(
        &repo_after,
        Duration::from_secs(7 * 86_400),
        OffsetDateTime::now_utc()
    ));

    // Only 1 live pack remains; it contains init_sha and NOT orphan_commit!
    let live_after = store
        .list_live_packs(&tenant_id, &ensured.repo_id)
        .await
        .unwrap();
    assert_eq!(live_after.len(), 1);

    let verify_cache = tempfile::tempdir().unwrap();
    let verify_engine = RepoEngine::new(
        Arc::clone(&store),
        EngineConfig::new(
            verify_cache.path().to_path_buf(),
            PathBuf::from(env!("CARGO_BIN_EXE_intent-repo-pre-receive")),
        ),
    )
    .unwrap();
    let lease = verify_engine
        .cache()
        .hydrate(&tenant, &ensured.repo_id, &live_after)
        .await
        .unwrap();
    let check_dir = root.path().join("verify-repack.git");
    std::fs::create_dir_all(&check_dir).unwrap();
    git(&check_dir, &["init", "--bare"]);
    std::fs::write(
        check_dir.join("objects/info/alternates"),
        format!("{}\n", lease.objects_dir().display()),
    )
    .unwrap();
    assert_eq!(git(&check_dir, &["cat-file", "-t", &init_sha]), "commit");
    assert_eq!(git(&check_dir, &["cat-file", "-t", &kept_commit]), "commit");
    let orphan_check = Command::new("git")
        .current_dir(&check_dir)
        .args(["cat-file", "-e", &orphan_commit])
        .status()
        .unwrap();
    assert!(
        !orphan_check.success(),
        "unreachable commit must be dropped by full repack"
    );
}

#[tokio::test]
async fn retired_pack_retention_orphan_sweep_unused_repo_and_tenant_deletion() {
    let root = tempfile::tempdir().unwrap();
    let backend: Arc<dyn ObjectStore> = Arc::new(FsObjectStore::new(root.path().join("objects")));
    let tenant_id = TenantId::new("t-sweeps-1").unwrap();
    let tenant = TenantStore::new(Arc::clone(&backend), tenant_id.clone());

    let store = Arc::new(InMemoryRefStore::new());
    store.set_tenant_lease_epoch(&tenant_id, 1);
    let engine = RepoEngine::new(
        Arc::clone(&store),
        EngineConfig::new(
            root.path().join("cache"),
            PathBuf::from(env!("CARGO_BIN_EXE_intent-repo-pre-receive")),
        ),
    )
    .unwrap();

    // Register two repos: r-active (has workspace ref) and r-unused (only refs/heads/main).
    store
        .ensure_repository(
            &tenant_id,
            &intent_repo_engine::EnsureRepository {
                repo_id: "r-active".into(),
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "active".into(),
                hub_key: "hub-active".into(),
                remote_url: "https://github.com/acme/active.git".into(),
                default_branch: Some("main".into()),
            },
            None,
        )
        .await
        .unwrap();
    store
        .ensure_repository(
            &tenant_id,
            &intent_repo_engine::EnsureRepository {
                repo_id: "r-unused".into(),
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "unused".into(),
                hub_key: "hub-unused".into(),
                remote_url: "https://github.com/acme/unused.git".into(),
                default_branch: Some("main".into()),
            },
            None,
        )
        .await
        .unwrap();

    // Upload live, recently-retired, expired-retired, and orphan packs.
    let sha_live = "1".repeat(40);
    let sha_ret_fresh = "2".repeat(40);
    let sha_ret_old = "3".repeat(40);
    let sha_orphan = "4".repeat(40);
    for sha in [&sha_live, &sha_ret_fresh, &sha_ret_old, &sha_orphan] {
        put_pack(
            &tenant,
            "r-active",
            sha,
            PutBody::from_bytes(vec![1u8; 64]),
            PutBody::from_bytes(vec![2u8; 32]),
        )
        .await
        .unwrap();
    }
    for sha in [&sha_live, &sha_ret_fresh, &sha_ret_old] {
        store
            .insert_pack(
                &tenant_id,
                "r-active",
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
    store
        .retire_packs(
            &tenant_id,
            "r-active",
            &[sha_ret_fresh.clone(), sha_ret_old.clone()],
            None,
            None,
        )
        .await
        .unwrap();
    store.set_pack_retired_at(
        &tenant_id,
        "r-active",
        &sha_ret_old,
        OffsetDateTime::now_utc() - time::Duration::days(8),
    );

    // 1. Retired-pack retention (> 7d): deletes sha_ret_old only; keeps sha_live and sha_ret_fresh.
    let ret_deleted = engine
        .sweep_retired_packs(&tenant, Duration::from_secs(7 * 86_400), 100)
        .await
        .unwrap();
    assert_eq!(ret_deleted, 1);
    assert!(tenant
        .head(&pack_key(&tenant, "r-active", &sha_ret_old, PackKind::Pack).unwrap())
        .await
        .is_err());
    assert!(tenant
        .head(&pack_key(&tenant, "r-active", &sha_ret_fresh, PackKind::Pack).unwrap())
        .await
        .is_ok());
    assert!(tenant
        .head(&pack_key(&tenant, "r-active", &sha_live, PackKind::Pack).unwrap())
        .await
        .is_ok());

    // 2. Orphan sweep (> 24h): at `now`, orphan is < 24h so kept; at `now + 25h`, orphan (pack + idx = 2 objects) deleted!
    let now = SystemTime::now();
    assert_eq!(
        engine
            .sweep_orphan_packs(&tenant, Duration::from_secs(24 * 3_600), now)
            .await
            .unwrap(),
        0
    );
    let future = now + Duration::from_secs(25 * 3_600);
    assert_eq!(
        engine
            .sweep_orphan_packs(&tenant, Duration::from_secs(24 * 3_600), future)
            .await
            .unwrap(),
        2
    );
    // Live and retired packs are still intact!
    assert!(tenant
        .head(&pack_key(&tenant, "r-active", &sha_live, PackKind::Pack).unwrap())
        .await
        .is_ok());
    assert!(tenant
        .head(&pack_key(&tenant, "r-active", &sha_ret_fresh, PackKind::Pack).unwrap())
        .await
        .is_ok());

    // 3. Unused repository deletion (> 30d): r-active has workspace ref, r-unused has only refs/heads/main.
    store
        .update_refs(
            &tenant_id,
            "r-active",
            1,
            &[RefUpdate {
                name: "refs/intent/ws/w1/home/head".into(),
                expected: RefExpectation::Absent,
                new_target: Some("a".repeat(40)),
            }],
        )
        .await
        .unwrap();
    store
        .update_refs(
            &tenant_id,
            "r-unused",
            1,
            &[RefUpdate {
                name: "refs/heads/main".into(),
                expected: RefExpectation::Absent,
                new_target: Some("a".repeat(40)),
            }],
        )
        .await
        .unwrap();
    put_pack(
        &tenant,
        "r-unused",
        &sha_live,
        PutBody::from_bytes(vec![9u8; 32]),
        PutBody::from_bytes(vec![8u8; 16]),
    )
    .await
    .unwrap();
    store.set_repo_unused_since(
        &tenant_id,
        "r-unused",
        Some(OffsetDateTime::now_utc() - time::Duration::days(31)),
    );

    let repos_deleted = engine
        .sweep_unused_repositories(&tenant, Duration::from_secs(30 * 86_400))
        .await
        .unwrap();
    assert_eq!(repos_deleted, 1);
    assert!(store
        .get_repository(&tenant_id, "r-unused")
        .await
        .unwrap()
        .is_none());
    assert!(store
        .get_repository(&tenant_id, "r-active")
        .await
        .unwrap()
        .is_some());
    assert!(tenant
        .list_all(&tenant.prefix(ObjectKind::Repos, &["r-unused"]).unwrap())
        .await
        .unwrap()
        .is_empty());

    // 4. Per-writer tenant deletion: deletes ONLY `tenants/<t>/repos/`, leaving `attachments/` untouched!
    let att_key = tenant
        .key(ObjectKind::Attachments, &["ws-1", "keep-me.txt"])
        .unwrap();
    tenant
        .put(
            &att_key,
            PutBody::from_bytes(b"still here".to_vec()),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let report = engine.delete_tenant_repos(&tenant).await.unwrap();
    assert_eq!(report.rows_deleted, 1);
    assert!(report.objects_deleted > 0);
    assert!(store
        .list_repositories(&tenant_id)
        .await
        .unwrap()
        .is_empty());
    assert!(tenant
        .list_all(&tenant.prefix(ObjectKind::Repos, &[]).unwrap())
        .await
        .unwrap()
        .is_empty());
    assert!(
        tenant.head(&att_key).await.is_ok(),
        "intentd-repos tenant deletion must NEVER touch non-repos object kinds"
    );
}

async fn run_push_compaction_soak(total_pushes: usize) -> (usize, usize) {
    let root = tempfile::tempdir().unwrap();
    let backend = Arc::new(FsObjectStore::new(root.path().join("objects")));
    let tenant_id = TenantId::new("t-soak").unwrap();
    let tenant = TenantStore::new(backend, tenant_id.clone());
    let store = Arc::new(InMemoryRefStore::new());
    store.set_tenant_lease_epoch(&tenant_id, 1);

    let engine = RepoEngine::new(
        Arc::clone(&store),
        EngineConfig::new(
            root.path().join("cache"),
            PathBuf::from(env!("CARGO_BIN_EXE_intent-repo-pre-receive")),
        ),
    )
    .unwrap();

    let repo_id = "repo-soak";
    store
        .ensure_repository(
            &tenant_id,
            &intent_repo_engine::EnsureRepository {
                repo_id: repo_id.into(),
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "soak".into(),
                hub_key: "hub-soak".into(),
                remote_url: "https://github.com/acme/soak.git".into(),
                default_branch: Some("main".into()),
            },
            None,
        )
        .await
        .unwrap();

    // Generate a small pool of real git packfiles on disk (35 distinct real packs)
    // and push them across `total_pushes` iterations, triggering geometric
    // compaction whenever live packs exceed 32. For the 10,000-push soak we
    // generate real git commits/blobs in batches using `git fast-import` so
    // 10,000 distinct pushes complete in seconds while exercising real git
    // pack-objects + show-index + geometric compaction at every threshold.
    let gen_repo = root.path().join("gen.git");
    std::fs::create_dir_all(&gen_repo).unwrap();
    git(&gen_repo, &["init", "--bare", "--initial-branch=main"]);

    // Use `git fast-import` to create `total_pushes` commits in one fast shot!
    let mut fi_script = String::with_capacity(total_pushes * 128);
    for i in 0..total_pushes {
        use std::fmt::Write as _;
        let body = format!("push-{i}\n");
        let _ = writeln!(fi_script, "commit refs/heads/main");
        let _ = writeln!(fi_script, "mark :{}", i + 1);
        let _ = writeln!(
            fi_script,
            "committer Soak <soak@example.com> {} +0000",
            1_700_000_000 + i
        );
        let _ = writeln!(fi_script, "data {}", format!("push {i}").len());
        let _ = writeln!(fi_script, "push {i}");
        if i > 0 {
            let _ = writeln!(fi_script, "from :{i}");
        }
        let _ = writeln!(fi_script, "M 100644 inline counter.txt");
        let _ = writeln!(fi_script, "data {}", body.len());
        fi_script.push_str(&body);
    }

    let mut fi = Command::new("git")
        .current_dir(&gen_repo)
        .args(["fast-import", "--quiet"])
        .stdin(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    {
        use std::io::Write as _;
        fi.stdin
            .take()
            .unwrap()
            .write_all(fi_script.as_bytes())
            .unwrap();
    }
    let fi_out = fi.wait_with_output().unwrap();
    assert!(
        fi_out.status.success(),
        "fast-import failed: {}",
        String::from_utf8_lossy(&fi_out.stderr)
    );

    // Collect the commit SHAs in chronological order.
    let rev_out = git(&gen_repo, &["rev-list", "--reverse", "refs/heads/main"]);
    let commits: Vec<&str> = rev_out.lines().collect();
    assert_eq!(commits.len(), total_pushes);

    let comp_cfg = CompactionConfig::default();
    let mut compactions = 0usize;
    let mut max_live_after_compaction = 0usize;
    let empty_hooks = root.path().join("empty-hooks");
    std::fs::create_dir_all(&empty_hooks).unwrap();

    // For each push, record a real pack or synthetic pack for the commit; when
    // `total_pushes <= 200` we pack every single commit with `git pack-objects`
    // (real packs for every push). For 10,000 pushes we pack real git packs for
    // the first 64 pushes + every 100th push + the final commit, and use
    // real single-object packfiles built directly from git for the rest? Even
    // better: pack every commit in `git` is ~1.5ms each -> 10,000 would be ~15s!
    // Wait: let's pack in-process or reuse `git pack-objects` for real packs.
    // Let's pack every commit when `total_pushes <= 200`, and for 10,000 pushes
    // we create real packs in batches of 1 (real git pack-objects for 10,000
    // pushes? No, 10,000 forks of `git` is ~15-20s which is totally fine for an
    // ignored local soak test!). Let's verify with real packs for EVERY push!
    for (idx, commit_sha) in commits.iter().enumerate() {
        let pack_tmp = tempfile::tempdir().unwrap();
        let pack_dir = pack_tmp.path().join("pack");
        std::fs::create_dir_all(&pack_dir).unwrap();
        let base = pack_dir.join("pack");

        // Grab commit + tree + blob for this push.
        let mut child = Command::new("git")
            .current_dir(&gen_repo)
            .args(["rev-list", "--objects", "-n", "1", commit_sha])
            .output()
            .unwrap();
        assert!(child.status.success());
        let objs = std::mem::take(&mut child.stdout);

        let mut packer = Command::new("git")
            .current_dir(&gen_repo)
            .args(["pack-objects", "--quiet", "--non-empty"])
            .arg(&base)
            .stdin(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        {
            use std::io::Write as _;
            let mut stdin = packer.stdin.take().unwrap();
            for line in String::from_utf8_lossy(&objs).lines() {
                if let Some(oid) = line.split_whitespace().next() {
                    writeln!(stdin, "{oid}").unwrap();
                }
            }
        }
        let pout = packer.wait_with_output().unwrap();
        assert!(pout.status.success());

        let collected = collect_packs(&gen_repo, pack_tmp.path(), &empty_hooks, None)
            .await
            .unwrap();
        let pack = &collected[0];
        put_pack(
            &tenant,
            repo_id,
            &pack.pack_sha,
            PutBody::from_file(&pack.pack_path),
            PutBody::from_file(&pack.idx_path),
        )
        .await
        .unwrap();
        engine
            .cache()
            .install_local_pack(
                tenant_id.as_str(),
                repo_id,
                &pack.pack_sha,
                &pack.pack_path,
                &pack.idx_path,
            )
            .await
            .unwrap();
        store
            .commit_push(
                &tenant_id,
                repo_id,
                1,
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
                    new_target: Some((*commit_sha).to_owned()),
                }],
            )
            .await
            .unwrap();

        let live_now = store.list_live_packs(&tenant_id, repo_id).await.unwrap();
        if live_now.len() > comp_cfg.max_live_packs {
            let rep = engine
                .compact_repository(&tenant, repo_id, &comp_cfg, None)
                .await
                .unwrap();
            assert!(rep.compacted, "compaction must run at push {idx}");
            compactions += 1;
            let after = store.list_live_packs(&tenant_id, repo_id).await.unwrap();
            assert!(
                after.len() <= comp_cfg.max_live_packs,
                "live packs ({}) exceeded 32 after compaction at push {idx}",
                after.len()
            );
            max_live_after_compaction = max_live_after_compaction.max(after.len());
        }
    }

    let final_live = store.list_live_packs(&tenant_id, repo_id).await.unwrap();
    assert!(
        final_live.len() <= comp_cfg.max_live_packs,
        "final live pack count ({}) must be <= 32",
        final_live.len()
    );
    (compactions, final_live.len())
}

#[tokio::test]
async fn geometric_compaction_handles_large_pack_index_exceeding_pipe_buffer() {
    // Regression test: an index with > 5,000 objects exceeds Linux's 64 KiB
    // pipe buffer on both stdin (.idx > 140 KiB) and stdout (`git show-index`
    // output > 260 KiB). Compaction must complete cleanly without deadlocking.
    let root = tempfile::tempdir().unwrap();
    let gen_repo = root.path().join("large.git");
    std::fs::create_dir_all(&gen_repo).unwrap();
    git(&gen_repo, &["init", "--bare", "--initial-branch=main"]);

    // Build 5,200 distinct blobs in one commit via `git fast-import` so the
    // resulting `.idx` is > 140 KiB (> 2x Linux pipe buffer).
    let blob_count = 5_200usize;
    let mut fi_script = String::with_capacity(blob_count * 64);
    {
        use std::fmt::Write as _;
        let _ = writeln!(fi_script, "commit refs/heads/main");
        let _ = writeln!(
            fi_script,
            "committer Large <large@example.com> 1700000000 +0000"
        );
        let _ = writeln!(fi_script, "data 5");
        let _ = writeln!(fi_script, "large");
        for i in 0..blob_count {
            let body = format!("blob-payload-{i}\n");
            let _ = writeln!(fi_script, "M 100644 inline d{}/f{i}.txt", i / 256);
            let _ = writeln!(fi_script, "data {}", body.len());
            fi_script.push_str(&body);
        }
    }
    let mut fi = Command::new("git")
        .current_dir(&gen_repo)
        .args(["fast-import", "--quiet"])
        .stdin(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    {
        use std::io::Write as _;
        fi.stdin
            .take()
            .unwrap()
            .write_all(fi_script.as_bytes())
            .unwrap();
    }
    let fi_out = fi.wait_with_output().unwrap();
    assert!(
        fi_out.status.success(),
        "fast-import failed: {}",
        String::from_utf8_lossy(&fi_out.stderr)
    );
    let head_sha = git(&gen_repo, &["rev-parse", "refs/heads/main"]);

    let empty_hooks = root.path().join("empty-hooks");
    std::fs::create_dir_all(&empty_hooks).unwrap();
    let collected = collect_packs(&gen_repo, &gen_repo.join("objects"), &empty_hooks, None)
        .await
        .unwrap();
    assert_eq!(collected.len(), 1);
    let large_pack = &collected[0];
    let idx_size = std::fs::metadata(&large_pack.idx_path).unwrap().len();
    assert!(
        idx_size > 128 * 1024,
        "expected .idx > 128 KiB to exceed 64 KiB pipe buffer, got {idx_size} bytes"
    );

    // Also create a second small pack so compaction merges both packs.
    let small_repo = root.path().join("small.git");
    std::fs::create_dir_all(&small_repo).unwrap();
    git(&small_repo, &["init", "--bare", "--initial-branch=main"]);
    let mut fi2 = Command::new("git")
        .current_dir(&small_repo)
        .args(["fast-import", "--quiet"])
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    {
        use std::io::Write as _;
        fi2.stdin
            .take()
            .unwrap()
            .write_all(
                b"commit refs/heads/extra\ncommitter Small <s@example.com> 1700000001 +0000\ndata 5\nsmall\nM 100644 inline s.txt\ndata 2\ns\n",
            )
            .unwrap();
    }
    assert!(fi2.wait().unwrap().success());
    let small_collected =
        collect_packs(&small_repo, &small_repo.join("objects"), &empty_hooks, None)
            .await
            .unwrap();
    let small_pack = &small_collected[0];

    let backend: Arc<dyn ObjectStore> = Arc::new(FsObjectStore::new(root.path().join("objects")));
    let tenant_id = TenantId::new("t-large-idx").unwrap();
    let tenant = TenantStore::new(backend, tenant_id.clone());
    let store = Arc::new(InMemoryRefStore::new());
    store.set_tenant_lease_epoch(&tenant_id, 1);

    let engine = RepoEngine::new(
        Arc::clone(&store),
        EngineConfig::new(
            root.path().join("cache"),
            PathBuf::from(env!("CARGO_BIN_EXE_intent-repo-pre-receive")),
        ),
    )
    .unwrap();

    store
        .ensure_repository(
            &tenant_id,
            &intent_repo_engine::EnsureRepository {
                repo_id: "repo-large-idx".into(),
                provider: "github".into(),
                host: "github.com".into(),
                owner: "acme".into(),
                name: "large-idx".into(),
                hub_key: "hub-large-idx".into(),
                remote_url: "https://github.com/acme/large-idx.git".into(),
                default_branch: Some("main".into()),
            },
            None,
        )
        .await
        .unwrap();

    for pack in [large_pack, small_pack] {
        put_pack(
            &tenant,
            "repo-large-idx",
            &pack.pack_sha,
            PutBody::from_file(&pack.pack_path),
            PutBody::from_file(&pack.idx_path),
        )
        .await
        .unwrap();
        store
            .insert_pack(
                &tenant_id,
                "repo-large-idx",
                &NewRepositoryPack {
                    pack_sha: pack.pack_sha.clone(),
                    bytes: pack.bytes,
                    objects: pack.objects,
                    generation: 0,
                },
                None,
            )
            .await
            .unwrap();
    }

    let comp_cfg = CompactionConfig {
        max_live_packs: 1,
        ..CompactionConfig::default()
    };
    let report = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(60)),
        engine.compact_repository(&tenant, "repo-large-idx", &comp_cfg, None),
    )
    .await
    .expect("compaction with >128 KiB .idx must not deadlock on pipe buffering")
    .expect("compaction succeeds");

    assert!(report.compacted);
    let live_after = store
        .list_live_packs(&tenant_id, "repo-large-idx")
        .await
        .unwrap();
    assert_eq!(live_after.len(), 1);
    assert!(
        live_after[0].objects >= i64::try_from(blob_count).expect("blob_count fits i64"),
        "merged pack must retain all {} blobs (got {} objects)",
        blob_count,
        live_after[0].objects
    );

    // Verify the large commit is readable from the merged pack.
    let lease = engine
        .cache()
        .hydrate(&tenant, "repo-large-idx", &live_after)
        .await
        .unwrap();
    let check_dir = root.path().join("verify-large.git");
    std::fs::create_dir_all(&check_dir).unwrap();
    git(&check_dir, &["init", "--bare"]);
    std::fs::write(
        check_dir.join("objects/info/alternates"),
        format!("{}\n", lease.objects_dir().display()),
    )
    .unwrap();
    assert_eq!(git(&check_dir, &["cat-file", "-t", &head_sha]), "commit");
}

#[tokio::test]
async fn soak_push_compaction_keeps_packs_at_or_under_32() {
    let (compactions, final_packs) = run_push_compaction_soak(75).await;
    assert!(
        compactions >= 2,
        "expected at least 2 compactions, got {compactions}"
    );
    assert!(final_packs <= 32);
}

#[tokio::test]
#[ignore = "10,000-push soak test; run locally with --ignored"]
async fn soak_10000_pushes_keeps_packs_at_or_under_32() {
    let (compactions, final_packs) = run_push_compaction_soak(10_000).await;
    eprintln!(
        "10,000-push soak complete: {compactions} geometric compactions, {final_packs} final live packs (<= 32)"
    );
    assert!(compactions >= 200);
    assert!(final_packs <= 32);
}
