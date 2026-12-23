//! [`intent_app::tenant`]: the startup sweeps and background loops one
//! backend runs, started under its admissions and stopped as a set.

use intent_app::tenant::{self, Admission};
use intent_services::{EventBus, Services};
use intent_store::Store;

/// An admission fixed at construction.
struct Fixed(bool);

impl Admission for Fixed {
    fn allowed(&self) -> bool {
        self.0
    }
}

async fn composed(dir: &tempfile::TempDir) -> Services {
    let store = Store::open(&dir.path().join("svc.db"))
        .await
        .expect("open store");
    // The daemon's backend has an event bus: without one, the event-driven
    // loops end at once.
    let bus = EventBus::new(store.clone());
    intent_app::compose(
        Services::new_isolated(store)
            .with_event_bus(bus)
            .with_workspaces_root(dir.path().join("workspaces"))
            .with_assets_root(dir.path().join("assets")),
    )
}

async fn settled() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn refused_admissions_start_no_loop() {
    let dir = tempfile::tempdir().unwrap();
    let services = composed(&dir).await;
    tenant::restore_registries(&services, &Fixed(false)).await;
    let mut background =
        tenant::start_background(&services, dir.path(), &Fixed(false), &Fixed(false));
    settled().await;
    assert_eq!(background.loops_running(), 0);
    background.stop_loops().await;
}

#[tokio::test]
async fn admitted_loops_run_until_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let services = composed(&dir).await;
    tenant::restore_registries(&services, &Fixed(true)).await;
    let mut background =
        tenant::start_background(&services, dir.path(), &Fixed(true), &Fixed(true));
    settled().await;
    let names: Vec<&str> = tenant::background_loop_names().collect();
    let unique: std::collections::BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(
        unique.len(),
        names.len(),
        "every background loop has a unique name"
    );
    assert!(
        names.iter().all(|name| !name.is_empty()),
        "every background loop has a non-empty name"
    );
    assert_eq!(background.loops_running(), tenant::LOOPS);
    assert_eq!(tenant::LOOPS, names.len());
    assert_eq!(
        tenant::TENANT_LOOPS,
        tenant::LOOPS + tenant::JOB_RUNNER_LOOPS
    );
    assert!(
        names.contains(&"auto_compact"),
        "idle auto-compaction runs as a background loop"
    );
    background.stop_loops().await;
    assert_eq!(background.loops_running(), 0);
}

#[tokio::test]
async fn node_mode_runs_only_the_backends_own_upkeep() {
    let dir = tempfile::tempdir().unwrap();
    let services = composed(&dir).await;
    let mut background =
        tenant::start_background(&services, dir.path(), &Fixed(true), &Fixed(false));
    settled().await;
    assert_eq!(background.loops_running(), tenant::UPKEEP_LOOPS);
    background.stop_loops().await;
    assert_eq!(background.loops_running(), 0);
}

#[tokio::test]
async fn orchestration_only_runs_only_orchestration_loops() {
    let dir = tempfile::tempdir().unwrap();
    let services = composed(&dir).await;
    let mut background =
        tenant::start_background(&services, dir.path(), &Fixed(false), &Fixed(true));
    settled().await;
    assert_eq!(
        background.loops_running(),
        tenant::LOOPS - tenant::UPKEEP_LOOPS
    );
    background.stop_loops().await;
    assert_eq!(background.loops_running(), 0);
}

/// The scan, the attachment sweep, the auto-archive and the auto-retire
/// sweeps and the git-root maintenance every 50 ms, the sweeps' first at once; the runner polls fast.
fn fast_jobs() -> intent_services::retention::TenantSweepTiming {
    intent_services::retention::TenantSweepTiming {
        token_usage_scan_interval: std::time::Duration::from_millis(50),
        attachment_sweep_interval: std::time::Duration::from_millis(50),
        attachment_sweep_start_delay: std::time::Duration::ZERO,
        auto_archive_interval: std::time::Duration::from_millis(50),
        auto_archive_start_delay: std::time::Duration::ZERO,
        auto_retire_interval: std::time::Duration::from_millis(50),
        auto_retire_start_delay: std::time::Duration::ZERO,
        git_root_maintenance_interval: std::time::Duration::from_millis(50),
        git_root_maintenance_start_delay: std::time::Duration::ZERO,
        tracked_changes_sweep_interval: std::time::Duration::from_millis(50),
        tracked_changes_sweep_start_delay: std::time::Duration::ZERO,
        limits: intent_services::jobs::JobLimits {
            poll_min: std::time::Duration::from_millis(10),
            poll_max: std::time::Duration::from_millis(50),
            ..intent_services::jobs::JobLimits::default()
        },
        ..Default::default()
    }
}

/// Both daemons run the same shared jobs: the attachment idempotency
/// sweep and the primary identity refresh (backend upkeep, so node mode
/// runs them too), the token-usage scan, the auto-archive and the
/// auto-retire sweeps, the git-root maintenance, the keyed-job reconcile,
/// the background PR refresh (keyed, forge class), the hooks and the cloud
/// membership reconcile (orchestration work, which node mode does not run).
#[test]
fn the_shared_jobs_are_upkeep_and_orchestration_work() {
    let timing = intent_services::retention::TenantSweepTiming::default();
    let kinds = |orchestration: bool| -> Vec<String> {
        tenant::shared_jobs(&Fixed(orchestration), &timing)
            .iter()
            .map(|job| job.spec().kind)
            .collect()
    };
    assert_eq!(
        kinds(true),
        [
            intent_services::attachment_idempotency_sweep::ATTACHMENT_IDEMPOTENCY_SWEEP_JOB,
            intent_services::primary_identity_refresh::PRIMARY_IDENTITY_REFRESH_JOB,
            intent_services::token_usage_scan::TOKEN_USAGE_SCAN_JOB,
            intent_services::auto_archive::AUTO_ARCHIVE_JOB,
            intent_services::auto_retire::AUTO_RETIRE_JOB,
            intent_services::git_root_maintenance::GIT_ROOT_MAINTENANCE_JOB,
            intent_services::tracked_changes_sweep::TRACKED_CHANGES_SWEEP_JOB,
            intent_services::auto_commit::AUTO_COMMIT_JOB,
            intent_services::jobs::RECONCILE_KEYED_JOB,
            intent_services::pr_refresh_job::PR_REFRESH_JOB,
            intent_services::pr_monitor_job::PR_MONITOR_JOB,
            intent_services::event_subscriptions::EVENT_SUBSCRIPTION_CATCH_UP_JOB,
            intent_services::agent_resume_job::AGENT_RESUME_JOB,
            intent_store::COMPLETION_CHILD_JOB_KIND,
            intent_store::COMPLETION_GROUP_JOB_KIND,
            intent_store::HOOK_JOB_KIND,
            intent_svc_runtime::hook_jobs::HOOK_WAKE_OUTBOX_JOB,
            intent_services::cloud_membership_job::CLOUD_MEMBERSHIP_RECONCILE_JOB,
            intent_services::object_storage_jobs::WORKSPACE_OBJECT_DELETE_JOB,
            intent_services::object_storage_jobs::OBJECT_ORPHAN_SWEEP_JOB,
        ]
    );
    assert_eq!(
        kinds(false),
        [
            intent_services::attachment_idempotency_sweep::ATTACHMENT_IDEMPOTENCY_SWEEP_JOB,
            intent_services::primary_identity_refresh::PRIMARY_IDENTITY_REFRESH_JOB,
        ]
    );
    let specs: Vec<_> = tenant::shared_jobs(&Fixed(true), &timing)
        .iter()
        .map(|job| job.spec())
        .collect();
    assert_eq!(
        specs[0].period,
        Some(std::time::Duration::from_secs(24 * 3600))
    );
    assert_eq!(specs[1].period, None, "the identity refresh is one-shot");
    assert_eq!(specs[2].period, Some(std::time::Duration::from_secs(300)));
    assert_eq!(specs[3].period, Some(std::time::Duration::from_secs(3600)));
    assert_eq!(specs[3].first_delay, std::time::Duration::from_secs(180));
    assert_eq!(specs[4].period, Some(std::time::Duration::from_secs(3600)));
    assert_eq!(specs[4].first_delay, std::time::Duration::from_secs(120));
    assert_eq!(specs[5].period, Some(std::time::Duration::from_secs(180)));
    assert_eq!(specs[5].first_delay, std::time::Duration::from_secs(60));
    assert_eq!(specs[6].period, Some(std::time::Duration::from_secs(1800)));
    assert_eq!(specs[6].first_delay, std::time::Duration::from_secs(120));
    assert_eq!(
        specs[6].placement,
        intent_services::jobs::JobPlacement::RuntimeHost
    );
    assert!(specs[7].keyed, "one git.auto-commit row per workspace");
    assert_eq!(specs[7].class, intent_services::jobs::JobClass::Upkeep);
    assert_eq!(
        specs[7].placement,
        intent_services::jobs::JobPlacement::RuntimeHost
    );
    assert_eq!(specs[8].period, Some(std::time::Duration::from_secs(3600)));
    assert_eq!(specs[8].first_delay, std::time::Duration::ZERO);
    assert!(specs[9].keyed, "a PR refresh row per workspace");
    assert_eq!(specs[9].class, intent_services::jobs::JobClass::Forge);
    assert!(specs[10].keyed, "a PR monitor row per PR");
    assert_eq!(specs[10].class, intent_services::jobs::JobClass::Forge);
    assert!(
        specs[11].keyed,
        "one catch-up row per restored subscription"
    );
    assert_eq!(specs[11].class, intent_services::jobs::JobClass::Agent);
    assert_eq!(
        specs[11].placement,
        intent_services::jobs::JobPlacement::RuntimeHost
    );
    assert_eq!(specs[11].retry_base, std::time::Duration::from_secs(1));
    assert!(
        specs[12].keyed,
        "one agent.resume row per interrupted agent"
    );
    assert_eq!(specs[12].class, intent_services::jobs::JobClass::Agent);
    assert_eq!(
        specs[12].placement,
        intent_services::jobs::JobPlacement::RuntimeHost
    );
    assert_eq!(specs[12].retry_base, std::time::Duration::from_secs(1));
    assert!(specs[13].keyed, "a completion.child row per child");
    assert_eq!(specs[13].class, intent_services::jobs::JobClass::Agent);
    assert!(specs[14].keyed, "a completion.group row per group");
    assert_eq!(specs[14].class, intent_services::jobs::JobClass::Agent);
    assert_eq!(specs[15].period, None, "a hook run is keyed, not periodic");
    assert_eq!(specs[16].period, Some(std::time::Duration::from_secs(300)));
}

/// The desktop daemon's job runner runs the token-usage scan: a scan job
/// row is seeded and runs, and the workspace gets its tally.
#[tokio::test]
async fn the_daemon_job_runner_runs_the_token_usage_scan() {
    let dir = tempfile::tempdir().unwrap();
    let services = composed(&dir).await;
    let ws = intent_core::WorkspaceId::new();
    services
        .store()
        .insert_workspace(&intent_services::test_support::fixtures::workspace(&ws))
        .await
        .unwrap();
    let runner =
        tenant::start_daemon_job_runner(&services, &Fixed(true), &Fixed(true), fast_jobs())
            .expect("the daemon starts a job runner");
    let store = services.store().clone();
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(20)),
        async {
            loop {
                let status = store
                    .job_status(intent_services::token_usage_scan::TOKEN_USAGE_SCAN_JOB, "")
                    .await
                    .unwrap();
                let tallied = store
                    .get_workspace(&ws)
                    .await
                    .unwrap()
                    .token_usage
                    .is_some();
                if tallied && status.is_some_and(|s| s.finished) {
                    break;
                }
                // timing-guard: poll until the scan job ran
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("the scan runs as the daemon's job");
    runner.abort();
}

/// The desktop daemon's job runner runs the git-root maintenance: a
/// tracked root whose directory is gone is pruned by the job (the PR
/// refresh loop no longer does local root work).
#[tokio::test]
async fn the_daemon_job_runner_runs_the_git_root_maintenance() {
    let dir = tempfile::tempdir().unwrap();
    let services = composed(&dir).await;
    let worktree = tempfile::tempdir().unwrap();
    let ws = intent_core::WorkspaceId::new();
    let mut row = intent_services::test_support::fixtures::workspace(&ws);
    row.worktree_path = Some(worktree.path().to_string_lossy().into_owned());
    services.store().insert_workspace(&row).await.unwrap();
    let gone = worktree.path().join("gone");
    let root = intent_core::WorkspaceGitRoot {
        id: intent_core::WorkspaceGitRootId::new(),
        workspace_id: ws.clone(),
        path: gone.to_string_lossy().into_owned(),
        source: intent_core::WorkspaceGitRootSource::Agent,
        repo_owner: None,
        repo_name: None,
        registered_by_agent_ids: vec![],
        registered_commit_sha: None,
        pr_number: None,
        pr_url: None,
        pr_status: None,
        pull_requests: None,
        created_at: intent_core::now_iso(),
        updated_at: intent_core::now_iso(),
    };
    services
        .store()
        .upsert_workspace_git_root(&root)
        .await
        .unwrap();
    let runner =
        tenant::start_daemon_job_runner(&services, &Fixed(true), &Fixed(true), fast_jobs())
            .expect("the daemon starts a job runner");
    let store = services.store().clone();
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(20)),
        async {
            loop {
                if store.get_workspace_git_root(&root.id).await.is_err() {
                    break;
                }
                // timing-guard: poll until the maintenance job pruned the root
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("the git-root maintenance runs as the daemon's job");
    assert!(store
        .job_status(
            intent_services::git_root_maintenance::GIT_ROOT_MAINTENANCE_JOB,
            ""
        )
        .await
        .unwrap()
        .is_some());
    runner.abort();
}

/// Bind `key` to a new attachment row, the binding created `minutes_ago`.
async fn bind_attachment_key(store: &Store, key: &str, minutes_ago: i64) {
    let record = intent_store::AttachmentRecord {
        id: format!("attachment-{key}"),
        workspace_id: intent_core::WorkspaceId("ws-attach-sweep".into()),
        file_name: format!("{key}.txt"),
        mime_type: None,
        size: 1,
        uploaded_at: intent_core::now_iso(),
        stored_path: format!(".intent/attachments/{key}.txt"),
        object_key: None,
        sha256: None,
    };
    store
        .insert_attachment_with_idempotency_key(&record, key, "fingerprint", "2000-01-01T00:00:00Z")
        .await
        .unwrap();
    sqlx::query("UPDATE attachment_idempotency_keys SET created_at = ? WHERE key = ?")
        .bind(intent_core::iso_minutes_ago(minutes_ago))
        .bind(key)
        .execute(store.write_pool())
        .await
        .unwrap();
}

/// The attachment idempotency keys still bound, sorted.
async fn attachment_keys(store: &Store) -> Vec<String> {
    sqlx::query_scalar("SELECT key FROM attachment_idempotency_keys ORDER BY key")
        .fetch_all(store.write_pool())
        .await
        .unwrap()
}

/// Run a daemon job runner until its attachment sweep job finished a run,
/// then return the bindings left.
async fn swept_keys(services: &Services, orchestration: bool) -> Vec<String> {
    let runner =
        tenant::start_daemon_job_runner(services, &Fixed(true), &Fixed(orchestration), fast_jobs())
            .expect("the daemon starts a job runner");
    let store = services.store().clone();
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(20)),
        async {
            loop {
                let status = store
                    .job_status(
                        intent_services::attachment_idempotency_sweep::ATTACHMENT_IDEMPOTENCY_SWEEP_JOB,
                        "",
                    )
                    .await
                    .unwrap();
                if status.is_some_and(|s| s.finished) {
                    break;
                }
                // timing-guard: poll until the sweep job ran
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("the attachment sweep runs as the daemon's job");
    runner.abort();
    attachment_keys(&store).await
}

/// The desktop daemon's job runner sweeps expired attachment idempotency
/// keys (7-day retention) as a job, instead of once per start, and keeps
/// the live ones.
#[tokio::test]
async fn the_daemon_job_runner_sweeps_expired_attachment_keys() {
    let dir = tempfile::tempdir().unwrap();
    let services = composed(&dir).await;
    bind_attachment_key(services.store(), "expired", 8 * 24 * 60).await;
    bind_attachment_key(services.store(), "live", 60).await;
    assert_eq!(swept_keys(&services, true).await, ["live"]);
}

/// Node mode (orchestration refused) still runs the backend's own upkeep:
/// its daemon job runner runs the attachment sweep and no scan. A refused
/// upkeep starts no job runner.
#[tokio::test]
async fn node_mode_runs_only_the_attachment_sweep_job() {
    let dir = tempfile::tempdir().unwrap();
    let services = composed(&dir).await;
    bind_attachment_key(services.store(), "expired", 8 * 24 * 60).await;
    assert!(swept_keys(&services, false).await.is_empty());
    assert!(
        services
            .store()
            .job_status(intent_services::token_usage_scan::TOKEN_USAGE_SCAN_JOB, "")
            .await
            .unwrap()
            .is_none(),
        "node mode seeds no scan job"
    );
    assert!(
        services
            .store()
            .job_status(intent_services::auto_archive::AUTO_ARCHIVE_JOB, "")
            .await
            .unwrap()
            .is_none(),
        "node mode seeds no auto-archive job"
    );
    assert!(
        services
            .store()
            .job_status(intent_services::auto_retire::AUTO_RETIRE_JOB, "")
            .await
            .unwrap()
            .is_none(),
        "node mode seeds no auto-retire job"
    );
    assert!(
        services
            .store()
            .job_status(
                intent_services::tracked_changes_sweep::TRACKED_CHANGES_SWEEP_JOB,
                ""
            )
            .await
            .unwrap()
            .is_none(),
        "node mode seeds no tracked-changes sweep job"
    );
    assert!(
        tenant::start_daemon_job_runner(&services, &Fixed(false), &Fixed(true), fast_jobs())
            .is_none()
    );
}

/// The desktop daemon's job runner runs the auto-archive sweep, reading
/// `workspace.autoArchiveIdleAfterDays` live: a workspace idle past the
/// window is archived, a recent one is kept.
#[tokio::test]
async fn the_daemon_job_runner_archives_idle_workspaces() {
    let dir = tempfile::tempdir().unwrap();
    let registry = std::sync::Arc::new(
        intent_services::SettingsRegistry::load(dir.path().join("config.toml")).expect("registry"),
    );
    registry
        .apply(&[(
            "workspace.autoArchiveIdleAfterDays".to_string(),
            serde_json::json!(7),
        )])
        .expect("turn auto-archive on");
    let services = composed(&dir).await.with_settings_registry(registry);
    let idle = intent_core::WorkspaceId::new();
    let recent = intent_core::WorkspaceId::new();
    for (id, created) in [
        (&idle, "2020-01-01T00:00:00Z".to_string()),
        (&recent, intent_core::now_iso()),
    ] {
        let mut ws = intent_services::test_support::fixtures::workspace(id);
        ws.created_at = created;
        services.store().insert_workspace(&ws).await.unwrap();
    }
    let runner =
        tenant::start_daemon_job_runner(&services, &Fixed(true), &Fixed(true), fast_jobs())
            .expect("the daemon starts a job runner");
    let store = services.store().clone();
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(20)),
        async {
            loop {
                let status = store
                    .job_status(intent_services::auto_archive::AUTO_ARCHIVE_JOB, "")
                    .await
                    .unwrap();
                if status.is_some_and(|s| s.finished) {
                    break;
                }
                // timing-guard: poll until the auto-archive job ran
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("the auto-archive sweep runs as the daemon's job");
    runner.abort();
    assert!(store.get_workspace(&idle).await.unwrap().archived);
    assert!(!store.get_workspace(&recent).await.unwrap().archived);
}

/// The desktop daemon's job runner runs the auto-retire sweep (the
/// automatic purge), reading `workspace.purgeArchivedAfterDays` live: a
/// workspace archived past the window is retired and its folder removed, a
/// recently archived one is kept.
#[tokio::test]
async fn the_daemon_job_runner_purges_overdue_archived_workspaces() {
    let dir = tempfile::tempdir().unwrap();
    let registry = std::sync::Arc::new(
        intent_services::SettingsRegistry::load(dir.path().join("config.toml")).expect("registry"),
    );
    registry
        .apply(&[(
            "workspace.purgeArchivedAfterDays".to_string(),
            serde_json::json!(7),
        )])
        .expect("turn the automatic purge on");
    let services = composed(&dir).await.with_settings_registry(registry);
    let root = dir.path().join("workspaces");
    let old = intent_core::WorkspaceId::new();
    let recent = intent_core::WorkspaceId::new();
    for (id, archived_at) in [
        (&old, "2020-01-01T00:00:00Z".to_string()),
        (&recent, intent_core::now_iso()),
    ] {
        // A linked worktree whose checkout is already gone; its
        // `<root>/<id>` folder holds a leftover file.
        let parent = root.join(id.as_str());
        std::fs::create_dir_all(&parent).unwrap();
        std::fs::write(parent.join("leftover.txt"), "purged with the folder").unwrap();
        let mut ws = intent_services::test_support::fixtures::workspace(id);
        ws.repository_path = Some(root.join("repo").to_string_lossy().to_string());
        ws.worktree_path = Some(parent.join("repo").to_string_lossy().to_string());
        ws.checkout_mode = Some(intent_core::CheckoutMode::Worktree);
        ws.archived = true;
        ws.archived_at = Some(archived_at);
        services.store().insert_workspace(&ws).await.unwrap();
    }
    let runner =
        tenant::start_daemon_job_runner(&services, &Fixed(true), &Fixed(true), fast_jobs())
            .expect("the daemon starts a job runner");
    let store = services.store().clone();
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(20)),
        async {
            loop {
                let status = store
                    .job_status(intent_services::auto_retire::AUTO_RETIRE_JOB, "")
                    .await
                    .unwrap();
                if status.is_some_and(|s| s.finished) && !root.join(old.as_str()).exists() {
                    break;
                }
                // timing-guard: poll until the job ran and its folder sweep ended
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("the auto-retire sweep runs as the daemon's job");
    runner.abort();
    assert!(store.get_workspace(&old).await.unwrap().is_retired());
    assert!(!store.get_workspace(&recent).await.unwrap().is_retired());
    assert!(root.join(recent.as_str()).join("leftover.txt").is_file());
}

/// The desktop daemon's job runner runs the stale tracked-changes sweep: a
/// working-stage row for a clean path is pruned after two passes, while a
/// dirty path's row stays.
#[tokio::test]
async fn the_daemon_job_runner_runs_the_tracked_changes_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let services = composed(&dir).await;
    let worktree = tempfile::tempdir().unwrap();
    let init = std::process::Command::new("git")
        .args(["init", "-q"])
        .current_dir(worktree.path())
        .status()
        .expect("git init");
    assert!(init.success(), "git init");
    std::fs::write(worktree.path().join("dirty.rs"), "modified\n").unwrap();

    let ws = intent_core::WorkspaceId::new();
    let mut row = intent_services::test_support::fixtures::workspace(&ws);
    row.worktree_path = Some(worktree.path().to_string_lossy().into_owned());
    services.store().insert_workspace(&row).await.unwrap();
    for path in ["dirty.rs", "gone.rs"] {
        services
            .store()
            .upsert_tracked_change(&intent_store::NewTrackedChange {
                workspace_id: ws.clone(),
                path: path.to_string(),
                stage: "unstaged".to_string(),
                status: "modified".to_string(),
                agent_id: Some("agent-1".to_string()),
                session_id: None,
                turn: None,
                commit_hash: None,
                old_blob_sha: None,
                new_blob_sha: None,
                additions: 1,
                deletions: 0,
            })
            .await
            .unwrap();
    }

    let runner =
        tenant::start_daemon_job_runner(&services, &Fixed(true), &Fixed(true), fast_jobs())
            .expect("the daemon starts a job runner");
    let store = services.store().clone();
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(20)),
        async {
            loop {
                let remaining: Vec<String> = store
                    .list_tracked_changes(&ws)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|r| r.path)
                    .collect();
                let status = store
                    .job_status(
                        intent_services::tracked_changes_sweep::TRACKED_CHANGES_SWEEP_JOB,
                        "",
                    )
                    .await
                    .unwrap();
                if remaining == ["dirty.rs"] && status.is_some_and(|s| s.finished) {
                    break;
                }
                // timing-guard: poll until two sweep passes pruned `gone.rs`
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        },
    )
    .await
    .expect("the tracked-changes sweep runs as the daemon's job");
    assert!(store
        .job_status(
            intent_services::tracked_changes_sweep::TRACKED_CHANGES_SWEEP_JOB,
            ""
        )
        .await
        .unwrap()
        .is_some_and(|s| s.finished));
    runner.abort();
}
