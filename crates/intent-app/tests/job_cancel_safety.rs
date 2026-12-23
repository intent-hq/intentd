//! Cancel-at-every-waiting-point tests for every registered production
//! [`JobHandler`] kind.
//!
//! Each test drives its handler through a real job runner via
//! [`sweep_job_handler_cancellations`], cancelling the handler at its 1st, 2nd,
//! 3rd, … `Poll::Pending` waiting point until an iteration completes. After
//! every cancel, the harness asserts:
//!
//! 1. No live non-tenant lease remains on the store.
//! 2. The job's saved records agree (handler-specific invariants).
//! 3. A fresh successor runner sharing the same store can take and run the job
//!    at once and reach a consistent state.
//!
//! Coverage of every production `JobHandler` is enforced by
//! `job_cancel_safety_lint`.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use intent_app::compose;
use intent_app::tenant::{shared_jobs, Admission};
use intent_core::{
    iso_minutes_ago, now_iso, with_caller, ActorType, AgentId, AgentSession, AgentStatus, Caller,
    EventActor, Hook, HookId, HookState, PrMonitor, PrMonitorId, PrMonitorState,
    RepositoryProvider, RepositoryResourceKind, RepositoryTarget, ReviewTarget, WorkspaceApi as _,
    WorkspaceId, WorkspaceStatus,
};
use intent_services::agent_resume_job::{AgentResumeJob, AGENT_RESUME_JOB};
use intent_services::attachment_idempotency_sweep::AttachmentIdempotencySweepJob;
use intent_services::auto_archive::AutoArchiveJob;
use intent_services::auto_commit::{AutoCommitJob, AUTO_COMMIT_JOB};
use intent_services::auto_retire::AutoRetireJob;
use intent_services::completion_jobs::{CompletionChildJob, CompletionGroupJob};
use intent_services::event_subscriptions::{
    EventSubscriptionCatchUpJob, EVENT_SUBSCRIPTION_CATCH_UP_JOB,
};
use intent_services::git_root_maintenance::GitRootMaintenanceJob;
use intent_services::jobs::cancel_harness::{
    sweep_job_handler_cancellations, sync_successor, JobCancelCase, JobCancelConfig,
};
use intent_services::jobs::reconcile::ReconcileKeyedJobsJob;
use intent_services::jobs::JobHandler;
use intent_services::pr_monitor_job::PrMonitorPollJob;
use intent_services::pr_refresh_job::PrRefreshJob;
use intent_services::primary_identity_refresh::PrimaryIdentityRefreshJob;
use intent_services::retention::{EventRetentionJob, IdempotencyReapJob, TenantSweepTiming};
use intent_services::test_support::fixtures::{workspace, TempDb};
use intent_services::test_support::retire_workspace::{create_workspace, fixture as git_fixture};
use intent_services::test_support::stub_forge::StubForge;
use intent_services::token_usage_scan::TokenUsageScanJob;
use intent_services::tracked_changes_sweep::TrackedChangesSweepJob;
use intent_services::{EventBus, Services, SettingsRegistry};
use intent_sourcecontrol::SourceControl;
use intent_store::{
    legacy_github_pr_monitor_job_key, AttachmentRecord, EventQuery, IdempotencyReservation,
    MonitorTargetProvenance, NewEvent, NewTrackedChange, PersistedCompletionWatch,
    PersistedDelegationGroup, PersistedEventSubscription, Store, COMPLETION_CHILD_JOB_KIND,
    COMPLETION_GROUP_JOB_KIND, HOOK_JOB_KIND, PR_MONITOR_JOB_KIND, PR_REFRESH_JOB_KIND,
};
use intent_svc_runtime::hook_jobs::{HookRunJob, HookWakeOutboxJob};
use serde_json::json;

const HOUR: Duration = Duration::from_secs(3600);

struct Open;

impl Admission for Open {
    fn allowed(&self) -> bool {
        true
    }
}

/// Every registered production job kind covered by a cancel-safety test below.
const COVERED_JOB_KINDS: &[&str] = &[
    "store.event-retention",
    "store.idempotency-reap",
    "store.attachment-idempotency-sweep",
    "identity.primary-refresh",
    "usage.token-scan",
    "workspace.auto-archive",
    "workspace.auto-retire",
    "jobs.reconcile-keyed",
    "pr.refresh",
    "hook",
    "hook.wake-outbox",
    "git.root-maintenance",
    "git.tracked-changes-sweep",
    "git.auto-commit",
    "pr.monitor",
    "event-subscription.catch-up",
    "completion.child",
    "completion.group",
    "agent.resume",
    "cloud.membership.reconcile",
    "storage.workspace-delete",
    "storage.orphan-sweep",
];

#[test]
fn every_registered_job_kind_is_listed_in_covered_kinds() {
    let timing = TenantSweepTiming::default();
    let mut handlers: Vec<Arc<dyn JobHandler>> = vec![
        Arc::new(EventRetentionJob::new(timing)),
        Arc::new(IdempotencyReapJob::new(timing)),
    ];
    handlers.extend(shared_jobs(&Open, &timing));

    let registered: BTreeSet<String> = handlers.iter().map(|h| h.spec().kind).collect();
    let covered: BTreeSet<String> = COVERED_JOB_KINDS.iter().map(|s| (*s).to_owned()).collect();
    assert_eq!(
        registered, covered,
        "every registered job kind must be listed in COVERED_JOB_KINDS and tested here"
    );
}

/// Once-migrated template `SQLite` file cloned per cancel-sweep iteration so
/// sweeping 20–40 waiting points does not re-run 100+ schema migrations per step.
struct TemplateDb {
    _dir: tempfile::TempDir,
    template_path: PathBuf,
}

impl TemplateDb {
    async fn new() -> Self {
        let dir = intent_services::test_support::test_tempdir("intentd-cancel-tpl-");
        let template_path = dir.path().join("template.db");
        let store = Store::open(&template_path).await.expect("migrate template");
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(store.write_pool())
            .await
            .expect("checkpoint template");
        drop(store);
        Self {
            _dir: dir,
            template_path,
        }
    }

    async fn clone_composed(&self) -> (TempDb, Store, Services) {
        let tmp = TempDb::new();
        std::fs::copy(&self.template_path, &tmp.path).expect("copy template db");
        let store = Store::open(&tmp.path).await.expect("open cloned store");
        let bus = EventBus::new(store.clone());
        let services = compose(Services::new_isolated(store.clone()).with_event_bus(bus));
        (tmp, store, services)
    }
}

async fn open_composed() -> (TempDb, Store, Services) {
    static TEMPLATE: tokio::sync::OnceCell<TemplateDb> = tokio::sync::OnceCell::const_new();
    let tpl = TEMPLATE.get_or_init(TemplateDb::new).await;
    tpl.clone_composed().await
}

async fn create_workspace_as_daemon(
    f: &intent_services::test_support::retire_workspace::Fixture,
) -> intent_core::Workspace {
    with_caller(Caller::Daemon, create_workspace(f)).await
}

fn composed_successor() -> intent_services::jobs::cancel_harness::SuccessorFactory {
    sync_successor(|store| {
        let bus = EventBus::new(store.clone());
        compose(Services::new_isolated(store).with_event_bus(bus))
    })
}

async fn seed_workspace_and_agent(store: &Store) -> (WorkspaceId, AgentId) {
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&workspace(&ws))
        .await
        .expect("insert workspace");
    let agent = AgentId::new();
    let now = now_iso();
    store
        .insert_agent_session(&AgentSession {
            id: agent.clone(),
            workspace_id: ws.clone(),
            name: "Worker".to_owned(),
            status: AgentStatus::Idle,
            created_at: now.clone(),
            updated_at: now,
            ..Default::default()
        })
        .await
        .expect("insert agent session");
    (ws, agent)
}

fn system_actor() -> EventActor {
    EventActor {
        actor_type: ActorType::System,
        id: None,
        name: None,
        email: None,
        model: None,
        metadata: None,
    }
}

/// 1. `store.event-retention` (`EventRetentionJob`).
#[tokio::test]
async fn cancel_safety_store_event_retention() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, services) = open_composed().await;
            let ws = WorkspaceId::new();
            store.insert_workspace(&workspace(&ws)).await.unwrap();
            let fresh = store
                .insert_event(&NewEvent {
                    workspace_id: ws.clone(),
                    timestamp: now_iso(),
                    event_type: "workspace:updated".to_owned(),
                    actor: system_actor(),
                    session_id: None,
                    correlation_id: None,
                    parent_event_id: None,
                    metadata: None,
                    data: json!({ "fresh": true }),
                })
                .await
                .unwrap();
            let old = store
                .insert_event(&NewEvent {
                    workspace_id: ws.clone(),
                    timestamp: iso_minutes_ago(60 * 24 * 30),
                    event_type: "agent:stream:delta".to_owned(),
                    actor: system_actor(),
                    session_id: None,
                    correlation_id: None,
                    parent_event_id: None,
                    metadata: None,
                    data: json!({ "old": true }),
                })
                .await
                .unwrap();
            let timing = TenantSweepTiming {
                retention_start_delay: Duration::ZERO,
                ..TenantSweepTiming::default()
            };
            JobCancelCase {
                services,
                make_successor: composed_successor(),
                handler: Arc::new(EventRetentionJob::new(timing)),
                key: String::new(),
                context: (tmp, ws, fresh.id, old.id),
            }
        },
        |services, ctx, point, _status| async move {
            let events = services
                .store()
                .query_events(&EventQuery {
                    workspace_id: Some(ctx.1.clone()),
                    ..Default::default()
                })
                .await
                .unwrap();
            assert!(
                events.iter().any(|e| e.id == ctx.2),
                "fresh event lost after cancel at #{point}"
            );
        },
        |services, ctx, point| async move {
            let events = services
                .store()
                .query_events(&EventQuery {
                    workspace_id: Some(ctx.1.clone()),
                    ..Default::default()
                })
                .await
                .unwrap();
            assert!(
                events.iter().any(|e| e.id == ctx.2),
                "fresh event lost after recovery at #{point}"
            );
            assert!(
                !events.iter().any(|e| e.id == ctx.3),
                "expired stream event should be pruned after recovery at #{point}"
            );
        },
    )
    .await;
}

/// 2. `store.idempotency-reap` (`IdempotencyReapJob`).
#[tokio::test]
async fn cancel_safety_store_idempotency_reap() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, services) = open_composed().await;
            let IdempotencyReservation::Reserved(claim_old) = store
                .reserve_idempotent("", "idem-old", "workspace.create")
                .await
                .unwrap()
            else {
                panic!("expected Reserved for idem-old");
            };
            store
                .complete_idempotent("", "idem-old", "workspace.create", &claim_old, "{}")
                .await
                .unwrap();
            sqlx::query("UPDATE idempotency_key SET created_at = ? WHERE idempotency_key = ?")
                .bind(iso_minutes_ago(60 * 48))
                .bind("idem-old")
                .execute(store.write_pool())
                .await
                .unwrap();
            let IdempotencyReservation::Reserved(claim_fresh) = store
                .reserve_idempotent("", "idem-fresh", "workspace.create")
                .await
                .unwrap()
            else {
                panic!("expected Reserved for idem-fresh");
            };
            store
                .complete_idempotent("", "idem-fresh", "workspace.create", &claim_fresh, "{}")
                .await
                .unwrap();
            let timing = TenantSweepTiming::default();
            JobCancelCase {
                services,
                make_successor: composed_successor(),
                handler: Arc::new(IdempotencyReapJob::new(timing)),
                key: String::new(),
                context: tmp,
            }
        },
        |services, _ctx, point, _status| async move {
            let fresh_exists: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM idempotency_key WHERE idempotency_key = 'idem-fresh'",
            )
            .fetch_one(services.store().write_pool())
            .await
            .unwrap();
            assert_eq!(
                fresh_exists, 1,
                "fresh idempotency key lost after cancel at #{point}"
            );
        },
        |services, _ctx, point| async move {
            let fresh_exists: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM idempotency_key WHERE idempotency_key = 'idem-fresh'",
            )
            .fetch_one(services.store().write_pool())
            .await
            .unwrap();
            let old_exists: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM idempotency_key WHERE idempotency_key = 'idem-old'",
            )
            .fetch_one(services.store().write_pool())
            .await
            .unwrap();
            assert_eq!(
                fresh_exists, 1,
                "fresh key preserved after recovery at #{point}"
            );
            assert_eq!(
                old_exists, 0,
                "expired key reaped after recovery at #{point}"
            );
        },
    )
    .await;
}

/// 3. `store.attachment-idempotency-sweep` (`AttachmentIdempotencySweepJob`).
#[tokio::test]
async fn cancel_safety_store_attachment_idempotency_sweep() {
    let report = sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, services) = open_composed().await;
            let ws = WorkspaceId::new();
            store.insert_workspace(&workspace(&ws)).await.unwrap();
            for (key, age_minutes) in [("old-key", 60 * 24 * 10), ("fresh-key", 5)] {
                let record = AttachmentRecord {
                    id: format!("att-{key}"),
                    workspace_id: ws.clone(),
                    file_name: format!("{key}.txt"),
                    mime_type: None,
                    size: 1,
                    uploaded_at: now_iso(),
                    stored_path: format!(".intent/attachments/{key}.txt"),
                    object_key: None,
                    sha256: None,
                };
                store
                    .insert_attachment_with_idempotency_key(
                        &record,
                        key,
                        "fp",
                        "2000-01-01T00:00:00Z",
                    )
                    .await
                    .unwrap();
                sqlx::query("UPDATE attachment_idempotency_keys SET created_at = ? WHERE key = ?")
                    .bind(iso_minutes_ago(age_minutes))
                    .bind(key)
                    .execute(store.write_pool())
                    .await
                    .unwrap();
            }
            JobCancelCase {
                services,
                make_successor: composed_successor(),
                handler: Arc::new(AttachmentIdempotencySweepJob::new(HOUR, Duration::ZERO)),
                key: String::new(),
                context: tmp,
            }
        },
        |services, _ctx, point, _status| async move {
            let attachments: i64 = sqlx::query_scalar("SELECT count(*) FROM attachments")
                .fetch_one(services.store().write_pool())
                .await
                .unwrap();
            assert_eq!(
                attachments, 2,
                "attachment rows must never be deleted after cancel at #{point}"
            );
        },
        |services, _ctx, point| async move {
            let keys: Vec<String> =
                sqlx::query_scalar("SELECT key FROM attachment_idempotency_keys ORDER BY key")
                    .fetch_all(services.store().write_pool())
                    .await
                    .unwrap();
            assert_eq!(
                keys,
                vec!["fresh-key".to_owned()],
                "only fresh key should remain after recovery at #{point}"
            );
        },
    )
    .await;
    assert!(
        report
            .covered_boundaries
            .iter()
            .any(|p| p.label == "store.write_query.after"),
        "attachment idempotency sweep must cover its store write boundary deterministically: {:?}",
        report.covered_boundaries
    );
}

/// 4. `identity.primary-refresh` (`PrimaryIdentityRefreshJob`).
#[tokio::test]
async fn cancel_safety_identity_primary_refresh() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, _store, base) = open_composed().await;
            let forge: Arc<dyn SourceControl> = Arc::new(StubForge::default());
            let services = base.with_source_control(Arc::clone(&forge));
            let forge_succ = Arc::clone(&forge);
            JobCancelCase {
                services,
                make_successor: sync_successor(move |s| {
                    let bus = EventBus::new(s.clone());
                    compose(Services::new_isolated(s).with_event_bus(bus))
                        .with_source_control(Arc::clone(&forge_succ))
                }),
                handler: Arc::new(PrimaryIdentityRefreshJob),
                key: String::new(),
                context: tmp,
            }
        },
        |services, _ctx, point, _status| async move {
            let primary = services.store().get_primary_principal().await.unwrap();
            assert!(
                primary.is_primary,
                "primary principal intact after cancel at #{point}"
            );
        },
        |services, _ctx, point| async move {
            let primary = services.store().get_primary_principal().await.unwrap();
            assert!(
                primary.is_primary,
                "primary principal intact after recovery at #{point}"
            );
            assert!(
                primary.login.is_some(),
                "primary principal linked after recovery at #{point}"
            );
        },
    )
    .await;
}

/// 5. `usage.token-scan` (`TokenUsageScanJob`).
#[tokio::test]
async fn cancel_safety_usage_token_scan() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, services) = open_composed().await;
            let (ws, _agent) = seed_workspace_and_agent(&store).await;
            JobCancelCase {
                services,
                make_successor: composed_successor(),
                handler: Arc::new(TokenUsageScanJob::new(HOUR)),
                key: String::new(),
                context: (tmp, ws),
            }
        },
        |services, ctx, point, _status| async move {
            let ws = services.store().get_workspace(&ctx.1).await.unwrap();
            assert_eq!(
                ws.status,
                WorkspaceStatus::Active,
                "workspace intact after cancel at #{point}"
            );
        },
        |services, ctx, point| async move {
            let ws = services.store().get_workspace(&ctx.1).await.unwrap();
            assert!(
                ws.token_usage.is_some(),
                "token usage tallied after recovery at #{point}"
            );
        },
    )
    .await;
}

/// 6. `workspace.auto-archive` (`AutoArchiveJob`).
#[tokio::test]
async fn cancel_safety_workspace_auto_archive() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let f = git_fixture().await;
            let idle_ws = create_workspace_as_daemon(&f).await;
            let fresh_ws = create_workspace_as_daemon(&f).await;
            sqlx::query(
                "UPDATE workspace SET created_at = ?, last_activity = NULL, \
                 last_content_activity = NULL WHERE id = ?",
            )
            .bind(iso_minutes_ago(60 * 24 * 14))
            .bind(idle_ws.id.as_str())
            .execute(f.store.write_pool())
            .await
            .unwrap();
            let registry = Arc::new(
                SettingsRegistry::load(f.root.join("auto-archive-cancel.config.toml"))
                    .expect("registry"),
            );
            registry
                .apply(&[("workspace.autoArchiveIdleAfterDays".to_owned(), json!(7))])
                .unwrap();
            let services = compose(f.svc.clone().with_settings_registry(Arc::clone(&registry)));
            let root = f.root.clone();
            let reg_succ = Arc::clone(&registry);
            JobCancelCase {
                services,
                make_successor: sync_successor(move |s| {
                    let bus = EventBus::new(s.clone());
                    compose(
                        Services::new_isolated(s)
                            .with_workspaces_root(root.clone())
                            .with_event_bus(bus)
                            .with_settings_registry(Arc::clone(&reg_succ)),
                    )
                }),
                handler: Arc::new(AutoArchiveJob::new(HOUR, Duration::ZERO)),
                key: String::new(),
                context: (f, idle_ws.id, fresh_ws.id),
            }
        },
        |services, ctx, point, _status| async move {
            let fresh = services.store().get_workspace(&ctx.2).await.unwrap();
            assert_eq!(
                fresh.status,
                WorkspaceStatus::Active,
                "fresh workspace must stay active after cancel at #{point}"
            );
            let idle = services.store().get_workspace(&ctx.1).await.unwrap();
            assert_eq!(
                idle.archived,
                idle.status == WorkspaceStatus::Archived,
                "idle workspace archived flag must agree with status after cancel at #{point}"
            );
        },
        |services, ctx, point| async move {
            let fresh = services.store().get_workspace(&ctx.2).await.unwrap();
            assert_eq!(fresh.status, WorkspaceStatus::Active);
            let idle = services.store().get_workspace(&ctx.1).await.unwrap();
            assert_eq!(
                idle.status,
                WorkspaceStatus::Archived,
                "idle workspace archived after recovery at #{point}"
            );
            assert!(idle.archived);
        },
    )
    .await;
}

/// 7. `workspace.auto-retire` (`AutoRetireJob`).
#[tokio::test]
async fn cancel_safety_workspace_auto_retire() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let f = git_fixture().await;
            let old_ws = create_workspace_as_daemon(&f).await;
            let recent_ws = create_workspace_as_daemon(&f).await;
            with_caller(
                Caller::Daemon,
                f.svc.archive_workspace(old_ws.id.clone(), None),
            )
            .await
            .unwrap();
            with_caller(
                Caller::Daemon,
                f.svc.archive_workspace(recent_ws.id.clone(), None),
            )
            .await
            .unwrap();
            sqlx::query("UPDATE workspace SET archived_at = ? WHERE id = ?")
                .bind(iso_minutes_ago(60 * 24 * 30))
                .bind(old_ws.id.as_str())
                .execute(f.store.write_pool())
                .await
                .unwrap();
            let registry = Arc::new(
                SettingsRegistry::load(f.root.join("auto-retire-cancel.config.toml"))
                    .expect("registry"),
            );
            registry
                .apply(&[("workspace.purgeArchivedAfterDays".to_owned(), json!(14))])
                .unwrap();
            let services = compose(f.svc.clone().with_settings_registry(Arc::clone(&registry)));
            let root = f.root.clone();
            let reg_succ = Arc::clone(&registry);
            JobCancelCase {
                services,
                make_successor: sync_successor(move |s| {
                    let bus = EventBus::new(s.clone());
                    compose(
                        Services::new_isolated(s)
                            .with_workspaces_root(root.clone())
                            .with_event_bus(bus)
                            .with_settings_registry(Arc::clone(&reg_succ)),
                    )
                }),
                handler: Arc::new(AutoRetireJob::new(HOUR, Duration::ZERO)),
                key: String::new(),
                context: (f, old_ws.id, recent_ws.id),
            }
        },
        |services, ctx, point, _status| async move {
            let recent = services.store().get_workspace(&ctx.2).await.unwrap();
            assert_eq!(
                recent.status,
                WorkspaceStatus::Archived,
                "recent archived workspace intact after cancel at #{point}"
            );
            let old = services.store().get_workspace(&ctx.1).await.unwrap();
            assert!(
                matches!(
                    old.status,
                    WorkspaceStatus::Archived | WorkspaceStatus::Retired
                ),
                "old workspace in valid state {:?} after cancel at #{point}",
                old.status
            );
        },
        |services, ctx, point| async move {
            let recent = services.store().get_workspace(&ctx.2).await.unwrap();
            assert_eq!(recent.status, WorkspaceStatus::Archived);
            let old = services.store().get_workspace(&ctx.1).await.unwrap();
            assert_eq!(
                old.status,
                WorkspaceStatus::Retired,
                "old archived workspace retired after recovery at #{point}"
            );
        },
    )
    .await;
}

/// 8. `jobs.reconcile-keyed` (`ReconcileKeyedJobsJob`).
#[tokio::test]
async fn cancel_safety_jobs_reconcile_keyed() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, services) = open_composed().await;
            let ws = WorkspaceId::new();
            store.insert_workspace(&workspace(&ws)).await.unwrap();
            // Remove the pr.refresh row so reconcile inserts it, and add an
            // orphan hook row so reconcile deletes it.
            store
                .delete_keyed_job(PR_REFRESH_JOB_KIND, ws.as_str())
                .await
                .unwrap();
            store
                .ensure_keyed_job(
                    HOOK_JOB_KIND,
                    "orphan-hook",
                    Duration::ZERO,
                    Some(HOUR),
                    None,
                )
                .await
                .unwrap();
            JobCancelCase {
                services,
                make_successor: composed_successor(),
                handler: Arc::new(ReconcileKeyedJobsJob::new(HOUR)),
                key: String::new(),
                context: (tmp, ws),
            }
        },
        |services, _ctx, point, _status| async move {
            // Store stays readable and free of corruption after cancel.
            assert!(
                services
                    .store()
                    .live_leases_for_tests()
                    .await
                    .unwrap()
                    .is_empty(),
                "no leaked lease at #{point}"
            );
        },
        |services, ctx, point| async move {
            assert!(
                services
                    .store()
                    .job_status(PR_REFRESH_JOB_KIND, ctx.1.as_str())
                    .await
                    .unwrap()
                    .is_some(),
                "reconcile restored missing pr.refresh row after recovery at #{point}"
            );
            assert!(
                services
                    .store()
                    .job_status(HOOK_JOB_KIND, "orphan-hook")
                    .await
                    .unwrap()
                    .is_none(),
                "reconcile removed orphan hook row after recovery at #{point}"
            );
        },
    )
    .await;
}

/// 9. `pr.refresh` (`PrRefreshJob`).
#[tokio::test]
async fn cancel_safety_pr_refresh() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, base) = open_composed().await;
            let forge: Arc<dyn SourceControl> = Arc::new(StubForge {
                discover: true,
                ..StubForge::default()
            });
            let services = base.with_source_control(Arc::clone(&forge));
            let ws_id = WorkspaceId::new();
            let mut ws = workspace(&ws_id);
            ws.repository_owner = Some("acme".to_owned());
            ws.repository_name = Some("widgets".to_owned());
            ws.branch = "feat/demo".to_owned();
            store.insert_workspace(&ws).await.unwrap();
            store
                .ensure_keyed_job(
                    PR_REFRESH_JOB_KIND,
                    ws_id.as_str(),
                    Duration::ZERO,
                    Some(HOUR),
                    None,
                )
                .await
                .unwrap();
            let forge_succ = Arc::clone(&forge);
            JobCancelCase {
                services,
                make_successor: sync_successor(move |s| {
                    let bus = EventBus::new(s.clone());
                    compose(Services::new_isolated(s).with_event_bus(bus))
                        .with_source_control(Arc::clone(&forge_succ))
                }),
                handler: Arc::new(PrRefreshJob),
                key: ws_id.0.clone(),
                context: (tmp, ws_id),
            }
        },
        |services, ctx, point, status| async move {
            assert!(
                status.is_some(),
                "pr.refresh keyed row remains scheduled after cancel at #{point}"
            );
            let ws = services.store().get_workspace(&ctx.1).await.unwrap();
            assert_eq!(ws.status, WorkspaceStatus::Active);
        },
        |services, ctx, point| async move {
            let status = services
                .store()
                .job_status(PR_REFRESH_JOB_KIND, ctx.1.as_str())
                .await
                .unwrap();
            assert!(
                status.is_some(),
                "pr.refresh keyed row still tracked after recovery at #{point}"
            );
        },
    )
    .await;
}

/// 10a. `hook` (`HookRunJob`) — continuing stateful hook (intentd#4306).
///
/// Before intentd#4306, `execute_hook_run` bumped `run_count` in one store
/// write and persisted `last_state` in a later write. Cancelling between them
/// left `run_count > state.n`, and the successor re-ran the script from the
/// stale state. Asserting `hook.run_count == state.n` after every cancel and
/// after every successor recovery fails deterministically on that bug.
#[tokio::test]
async fn cancel_safety_hook() {
    #[track_caller]
    fn assert_hook_count_and_state_agree(hook: &Hook, where_label: &str) {
        let state_n = hook.last_state.as_deref().map_or(0, |raw| {
            let v: serde_json::Value =
                serde_json::from_str(raw).expect("valid JSON hook last_state");
            v["n"].as_i64().expect("hookState.n is integer")
        });
        assert_eq!(
            hook.run_count, state_n,
            "{where_label}: hook run_count ({}) disagrees with saved last_state.n ({state_n}) \
             [state={:?}, last_state={:?}]",
            hook.run_count, hook.state, hook.last_state
        );
        if hook.run_count > 0 {
            assert_eq!(
                hook.state,
                HookState::Scheduled,
                "{where_label}: hook with recorded run_count={} must be scheduled, not {:?}",
                hook.run_count,
                hook.state
            );
        }
    }

    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, services) = open_composed().await;
            let (ws, agent) = seed_workspace_and_agent(&store).await;
            let hook_id = HookId("hook-cancel-state".to_owned());
            let hook = Hook {
                hook_id: hook_id.clone(),
                workspace_id: ws,
                agent_id: agent,
                name: "stateful-counter".to_owned(),
                code: "const n = (hookState && hookState.n ? hookState.n : 0) + 1; \
                       return { dispatch: false, state: { n } };"
                    .to_owned(),
                delay_ms: 60_000,
                cron: None,
                run_at: None,
                state: HookState::Scheduled,
                created_at: now_iso(),
                last_run_at: None,
                next_run_at: Some(iso_minutes_ago(1)),
                run_count: 0,
                last_error: None,
                last_logs: None,
                last_state: None,
                expires_at: None,
                perpetual: false,
                dispatch_count: 0,
            };
            store.insert_hook_with_wakes(&hook, None).await.unwrap();
            JobCancelCase {
                services,
                make_successor: composed_successor(),
                handler: Arc::new(HookRunJob),
                key: hook_id.0.clone(),
                context: (tmp, hook_id),
            }
        },
        |services, ctx, point, _status| async move {
            let hook = services.store().get_hook(&ctx.1).await.unwrap();
            assert_hook_count_and_state_agree(&hook, &format!("after cancel at #{point}"));
        },
        |services, ctx, point| async move {
            let hook = services.store().get_hook(&ctx.1).await.unwrap();
            assert_hook_count_and_state_agree(&hook, &format!("after recovery at #{point}"));
            assert!(
                hook.run_count >= 1,
                "hook should have completed at least one run after recovery at #{point}"
            );
        },
    )
    .await;
}

/// 10b. `hook` (`HookRunJob`) — one-shot dispatching hook writes state,
/// dispatch count, terminal state, and outbox wakes atomically.
#[tokio::test]
async fn cancel_safety_hook_dispatch() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, services) = open_composed().await;
            let (ws, agent) = seed_workspace_and_agent(&store).await;
            let hook_id = HookId("hook-cancel-dispatch".to_owned());
            let hook = Hook {
                hook_id: hook_id.clone(),
                workspace_id: ws,
                agent_id: agent,
                name: "oneshot-dispatch".to_owned(),
                code: "return { dispatch: true, message: 'ready', state: { fired: true } };"
                    .to_owned(),
                delay_ms: 60_000,
                cron: None,
                run_at: None,
                state: HookState::Scheduled,
                created_at: now_iso(),
                last_run_at: None,
                next_run_at: Some(iso_minutes_ago(1)),
                run_count: 0,
                last_error: None,
                last_logs: None,
                last_state: None,
                expires_at: None,
                perpetual: false,
                dispatch_count: 0,
            };
            store.insert_hook_with_wakes(&hook, None).await.unwrap();
            JobCancelCase {
                services,
                make_successor: composed_successor(),
                handler: Arc::new(HookRunJob),
                key: hook_id.0.clone(),
                context: (tmp, hook_id),
            }
        },
        |services, ctx, point, status| async move {
            let hook = services.store().get_hook(&ctx.1).await.unwrap();
            if hook.state == HookState::Dispatched {
                assert_eq!(hook.run_count, 1, "dispatched hook run_count at #{point}");
                assert_eq!(
                    hook.dispatch_count, 1,
                    "dispatched hook dispatch_count at #{point}"
                );
                assert!(
                    hook.last_state.is_some(),
                    "dispatched hook must have saved state at #{point}"
                );
                assert!(
                    status.is_none(),
                    "dispatched hook's job row is deleted atomically at #{point}"
                );
            } else {
                assert_eq!(
                    hook.run_count, 0,
                    "undispatched hook must not advance run_count at #{point}"
                );
                assert_eq!(
                    hook.dispatch_count, 0,
                    "undispatched hook must not advance dispatch_count at #{point}"
                );
                assert!(
                    hook.last_state.is_none(),
                    "undispatched hook must not save partial state at #{point}"
                );
            }
        },
        |services, ctx, point| async move {
            let hook = services.store().get_hook(&ctx.1).await.unwrap();
            assert_eq!(
                hook.state,
                HookState::Dispatched,
                "hook dispatched after recovery at #{point}"
            );
            assert_eq!(hook.run_count, 1);
            assert_eq!(hook.dispatch_count, 1);
            assert!(hook.last_state.is_some());
        },
    )
    .await;
}

/// 11. `hook.wake-outbox` (`HookWakeOutboxJob`).
#[tokio::test]
async fn cancel_safety_hook_wake_outbox() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, services) = open_composed().await;
            let (ws, agent) = seed_workspace_and_agent(&store).await;
            let hook_id = HookId("hook-outbox-cancel".to_owned());
            let hook = Hook {
                hook_id: hook_id.clone(),
                workspace_id: ws,
                agent_id: agent,
                name: "outbox-owner".to_owned(),
                code: "return { dispatch: false };".to_owned(),
                delay_ms: 60_000,
                cron: None,
                run_at: None,
                state: HookState::Dispatched,
                created_at: iso_minutes_ago(10),
                last_run_at: Some(iso_minutes_ago(5)),
                next_run_at: None,
                run_count: 1,
                last_error: None,
                last_logs: None,
                last_state: None,
                expires_at: None,
                perpetual: false,
                dispatch_count: 1,
            };
            let wakes = json!([{
                "id": "wake-cancel-1",
                "message": "[Hook: outbox-owner] ready",
                "written_at": iso_minutes_ago(5),
            }])
            .to_string();
            store
                .insert_hook_with_wakes(&hook, Some(&wakes))
                .await
                .unwrap();
            JobCancelCase {
                services,
                make_successor: composed_successor(),
                handler: Arc::new(HookWakeOutboxJob::new(HOUR)),
                key: String::new(),
                context: (tmp, hook_id),
            }
        },
        |services, ctx, point, _status| async move {
            let hook = services.store().get_hook(&ctx.1).await.unwrap();
            assert_eq!(
                hook.state,
                HookState::Dispatched,
                "hook state intact after outbox cancel at #{point}"
            );
        },
        |services, ctx, point| async move {
            let pending = services.store().hook_pending_wakes().await.unwrap();
            assert!(
                !pending.iter().any(|p| p.hook_id == ctx.1),
                "outbox wake cleared after recovery at #{point}"
            );
        },
    )
    .await;
}

/// 12. `git.root-maintenance` (`GitRootMaintenanceJob`).
#[tokio::test]
async fn cancel_safety_git_root_maintenance() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let f = git_fixture().await;
            let ws = create_workspace_as_daemon(&f).await;
            let services = compose(f.svc.clone());
            let root = f.root.clone();
            JobCancelCase {
                services,
                make_successor: sync_successor(move |s| {
                    let bus = EventBus::new(s.clone());
                    compose(
                        Services::new_isolated(s)
                            .with_workspaces_root(root.clone())
                            .with_event_bus(bus),
                    )
                }),
                handler: Arc::new(GitRootMaintenanceJob::new(HOUR, Duration::ZERO)),
                key: String::new(),
                context: (f, ws.id),
            }
        },
        |services, ctx, point, _status| async move {
            let ws = services.store().get_workspace(&ctx.1).await.unwrap();
            assert_eq!(
                ws.status,
                WorkspaceStatus::Active,
                "workspace intact after git root maintenance cancel at #{point}"
            );
        },
        |services, ctx, point| async move {
            let ws = services.store().get_workspace(&ctx.1).await.unwrap();
            assert_eq!(
                ws.status,
                WorkspaceStatus::Active,
                "workspace intact after git root maintenance recovery at #{point}"
            );
        },
    )
    .await;
}

/// 13. `git.tracked-changes-sweep` (`TrackedChangesSweepJob`).
#[tokio::test]
async fn cancel_safety_git_tracked_changes_sweep() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let f = git_fixture().await;
            let ws = create_workspace_as_daemon(&f).await;
            f.store
                .upsert_tracked_change(&NewTrackedChange {
                    workspace_id: ws.id.clone(),
                    path: "README.md".to_owned(),
                    // A working-tree change: the only stages the sweep
                    // lists and scans ("unstaged" / "staged").
                    stage: "unstaged".to_owned(),
                    status: "modified".to_owned(),
                    agent_id: Some("agent-1".to_owned()),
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
            // The sweep must reach this workspace's git scan: a row it does
            // not list leaves the job one store read long, with no real
            // async work for the harness to cancel.
            assert_eq!(
                f.store
                    .list_workspaces_with_working_tracked_changes()
                    .await
                    .unwrap(),
                vec![ws.id.clone()],
                "the sweep must list the fixture workspace"
            );
            let services = compose(f.svc.clone());
            let root = f.root.clone();
            JobCancelCase {
                services,
                make_successor: sync_successor(move |s| {
                    let bus = EventBus::new(s.clone());
                    compose(
                        Services::new_isolated(s)
                            .with_workspaces_root(root.clone())
                            .with_event_bus(bus),
                    )
                }),
                handler: Arc::new(TrackedChangesSweepJob::new(HOUR, Duration::ZERO)),
                key: String::new(),
                context: (f, ws.id),
            }
        },
        |services, ctx, point, _status| async move {
            let ws = services.store().get_workspace(&ctx.1).await.unwrap();
            assert_eq!(
                ws.status,
                WorkspaceStatus::Active,
                "workspace intact after tracked-changes sweep cancel at #{point}"
            );
        },
        |services, ctx, point| async move {
            let ws = services.store().get_workspace(&ctx.1).await.unwrap();
            assert_eq!(
                ws.status,
                WorkspaceStatus::Active,
                "workspace intact after tracked-changes sweep recovery at #{point}"
            );
        },
    )
    .await;
}

/// 14. `git.auto-commit` (`AutoCommitJob`).
#[tokio::test]
async fn cancel_safety_git_auto_commit() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let f = git_fixture().await;
            let ws = create_workspace_as_daemon(&f).await;
            let agent = AgentId::new();
            let now = now_iso();
            f.store
                .insert_agent_session(&AgentSession {
                    id: agent.clone(),
                    workspace_id: ws.id.clone(),
                    name: "Coder".to_owned(),
                    status: AgentStatus::Idle,
                    created_at: now.clone(),
                    updated_at: now,
                    ..Default::default()
                })
                .await
                .unwrap();
            let payload = json!([agent.0]).to_string();
            f.store
                .ensure_keyed_job(
                    AUTO_COMMIT_JOB,
                    ws.id.as_str(),
                    Duration::ZERO,
                    None,
                    Some(&payload),
                )
                .await
                .unwrap();
            let services = compose(f.svc.clone());
            let root = f.root.clone();
            JobCancelCase {
                services,
                make_successor: sync_successor(move |s| {
                    let bus = EventBus::new(s.clone());
                    compose(
                        Services::new_isolated(s)
                            .with_workspaces_root(root.clone())
                            .with_event_bus(bus),
                    )
                }),
                handler: Arc::new(AutoCommitJob),
                key: ws.id.0.clone(),
                context: (f, ws.id),
            }
        },
        |services, ctx, point, _status| async move {
            let ws = services.store().get_workspace(&ctx.1).await.unwrap();
            assert_eq!(
                ws.status,
                WorkspaceStatus::Active,
                "workspace intact after auto-commit cancel at #{point}"
            );
        },
        |services, ctx, point| async move {
            assert!(
                services
                    .store()
                    .job_status(AUTO_COMMIT_JOB, ctx.1.as_str())
                    .await
                    .unwrap()
                    .is_none(),
                "one-shot git.auto-commit row cleared after recovery at #{point}"
            );
        },
    )
    .await;
}

/// 15. `pr.monitor` (`PrMonitorPollJob`).
#[tokio::test]
async fn cancel_safety_pr_monitor() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, base) = open_composed().await;
            let forge: Arc<dyn SourceControl> = Arc::new(StubForge::default());
            let services = base.with_source_control(Arc::clone(&forge));
            let (ws, agent) = seed_workspace_and_agent(&store).await;
            let monitor_id = PrMonitorId("mon-cancel-1".to_owned());
            let now = now_iso();
            let monitor = PrMonitor {
                monitor_id: monitor_id.clone(),
                workspace_id: ws,
                agent_id: agent,
                repo_owner: "acme".to_owned(),
                repo_name: "widgets".to_owned(),
                pr_number: 42,
                state: PrMonitorState::Active,
                last_snapshot: None,
                baseline_snapshot: None,
                pending_changes: Vec::new(),
                pending_since: None,
                last_change_at: None,
                last_polled_at: None,
                last_error: None,
                created_at: now.clone(),
                updated_at: now,
            };
            let target = ReviewTarget {
                repository: RepositoryTarget {
                    provider: RepositoryProvider::Github,
                    instance_base_url: "https://github.com".to_owned(),
                    project_path: "acme/widgets".to_owned(),
                },
                kind: RepositoryResourceKind::PullRequest,
                number: 42,
            };
            store
                .insert_qualified_pr_monitor(
                    &monitor,
                    &target,
                    MonitorTargetProvenance::LegacyGithubWriter,
                )
                .await
                .unwrap();
            let key = legacy_github_pr_monitor_job_key("acme", "widgets", 42);
            store
                .ensure_keyed_job(PR_MONITOR_JOB_KIND, &key, Duration::ZERO, Some(HOUR), None)
                .await
                .unwrap();
            let forge_succ = Arc::clone(&forge);
            JobCancelCase {
                services,
                make_successor: sync_successor(move |s| {
                    let bus = EventBus::new(s.clone());
                    compose(Services::new_isolated(s).with_event_bus(bus))
                        .with_source_control(Arc::clone(&forge_succ))
                }),
                handler: Arc::new(PrMonitorPollJob),
                key: key.clone(),
                context: (tmp, monitor_id, key),
            }
        },
        |services, ctx, point, _status| async move {
            let mon = services.store().get_pr_monitor(&ctx.1).await.unwrap();
            assert_eq!(
                mon.state,
                PrMonitorState::Active,
                "pr monitor remains active after cancel at #{point}"
            );
        },
        |services, ctx, point| async move {
            let mon = services.store().get_pr_monitor(&ctx.1).await.unwrap();
            assert_eq!(mon.state, PrMonitorState::Active);
            assert!(
                mon.last_polled_at.is_some(),
                "pr monitor recorded poll timestamp after recovery at #{point}"
            );
        },
    )
    .await;
}

/// 16. `event-subscription.catch-up` (`EventSubscriptionCatchUpJob`).
#[tokio::test]
async fn cancel_safety_event_subscription_catch_up() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, services) = open_composed().await;
            let (ws, agent) = seed_workspace_and_agent(&store).await;
            let sub_id = "sub-cancel-1".to_owned();
            store
                .upsert_event_subscription(&PersistedEventSubscription {
                    id: sub_id.clone(),
                    workspace_id: ws.clone(),
                    subscriber_agent_id: agent.clone(),
                    event_types: vec!["note:updated".to_owned()],
                    exclude_self: false,
                    batch_window_ms: 0,
                    created_at: now_iso(),
                    delivered_seq: 0,
                })
                .await
                .unwrap();
            let (_ev, seq) = store
                .insert_event_seq(&NewEvent {
                    workspace_id: ws.clone(),
                    timestamp: now_iso(),
                    event_type: "note:updated".to_owned(),
                    actor: system_actor(),
                    session_id: None,
                    correlation_id: None,
                    parent_event_id: None,
                    metadata: None,
                    data: json!({ "noteId": "spec" }),
                })
                .await
                .unwrap();
            let payload = json!({ "fromSeq": 0, "toSeq": seq }).to_string();
            store
                .ensure_keyed_job(
                    EVENT_SUBSCRIPTION_CATCH_UP_JOB,
                    &sub_id,
                    Duration::ZERO,
                    None,
                    Some(&payload),
                )
                .await
                .unwrap();
            JobCancelCase {
                services,
                make_successor: composed_successor(),
                handler: Arc::new(EventSubscriptionCatchUpJob),
                key: sub_id.clone(),
                context: (tmp, sub_id, seq),
            }
        },
        |services, ctx, point, _status| async move {
            let sub = services
                .store()
                .get_event_subscription(&ctx.1)
                .await
                .unwrap()
                .expect("subscription intact");
            assert!(
                sub.delivered_seq <= ctx.2,
                "delivered_seq ({:?}) exceeded to_seq ({:?}) after cancel at #{point}",
                sub.delivered_seq,
                ctx.2
            );
        },
        |services, ctx, point| async move {
            let sub = services
                .store()
                .get_event_subscription(&ctx.1)
                .await
                .unwrap()
                .expect("subscription intact");
            assert_eq!(
                sub.delivered_seq, ctx.2,
                "delivered_seq caught up to to_seq after recovery at #{point}"
            );
        },
    )
    .await;
}

/// 17. `completion.child` (`CompletionChildJob`).
#[tokio::test]
async fn cancel_safety_completion_child() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, services) = open_composed().await;
            let (ws, parent) = seed_workspace_and_agent(&store).await;
            let child = AgentId::new();
            let now = now_iso();
            store
                .insert_agent_session(&AgentSession {
                    id: child.clone(),
                    workspace_id: ws.clone(),
                    name: "Child".to_owned(),
                    status: AgentStatus::Completed,
                    created_at: now.clone(),
                    updated_at: now.clone(),
                    ..Default::default()
                })
                .await
                .unwrap();
            let watch_id = "watch-cancel-1".to_owned();
            store
                .upsert_completion_watch(&PersistedCompletionWatch {
                    id: watch_id.clone(),
                    parent_workspace_id: ws.clone(),
                    child_workspace_id: ws.clone(),
                    parent_agent_id: parent,
                    parent_agent_name: "Worker".to_owned(),
                    child_agent_id: child.clone(),
                    group_id: None,
                    report_delivered: false,
                    wake_on_attention: false,
                    completion_only: false,
                    created_at: now,
                })
                .await
                .unwrap();
            services.prepare_startup_completion_recovery().await;
            let payload = json!({
                "origin": "recovery",
                "watch_ids": [watch_id],
                "fallback_workspace_id": ws.0,
            })
            .to_string();
            store
                .ensure_keyed_job(
                    COMPLETION_CHILD_JOB_KIND,
                    child.as_str(),
                    Duration::ZERO,
                    None,
                    Some(&payload),
                )
                .await
                .unwrap();
            JobCancelCase {
                services,
                make_successor: Box::new(|s| {
                    Box::pin(async move {
                        let bus = EventBus::new(s.clone());
                        let svc = compose(Services::new_isolated(s).with_event_bus(bus));
                        svc.prepare_startup_completion_recovery().await;
                        svc
                    })
                }),
                handler: Arc::new(CompletionChildJob),
                key: child.0.clone(),
                context: (tmp, watch_id),
            }
        },
        |services, _ctx, point, _status| async move {
            let watches = services.store().list_completion_watches().await.unwrap();
            assert!(
                watches.len() <= 1,
                "completion watches stayed consistent after cancel at #{point}"
            );
        },
        |services, ctx, point| async move {
            let watches = services.store().list_completion_watches().await.unwrap();
            assert!(
                !watches.iter().any(|w| w.id == ctx.1),
                "completion watch settled after recovery at #{point}"
            );
        },
    )
    .await;
}

/// 18. `completion.group` (`CompletionGroupJob`).
#[tokio::test]
async fn cancel_safety_completion_group() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, services) = open_composed().await;
            let (ws, parent) = seed_workspace_and_agent(&store).await;
            let child = AgentId::new();
            let now = now_iso();
            store
                .insert_agent_session(&AgentSession {
                    id: child.clone(),
                    workspace_id: ws.clone(),
                    name: "Child".to_owned(),
                    status: AgentStatus::Completed,
                    created_at: now.clone(),
                    updated_at: now.clone(),
                    ..Default::default()
                })
                .await
                .unwrap();
            let group_id = "grp-cancel-1".to_owned();
            store
                .upsert_delegation_group(&PersistedDelegationGroup {
                    group_id: group_id.clone(),
                    workspace_id: ws.clone(),
                    parent_agent_id: parent,
                    await_mode: "after_all".to_owned(),
                    expected_agent_ids: vec![child.clone()],
                    completed_agent_ids: vec![child],
                    deleted_agent_ids: Vec::new(),
                    sealed: true,
                    delivered: false,
                    event_summaries: vec!["Child finished".to_owned()],
                    raw_events_json: Vec::new(),
                    created_at: now.clone(),
                    updated_at: now,
                })
                .await
                .unwrap();
            services.prepare_startup_completion_recovery().await;
            let payload = json!({ "origin": "recovery" }).to_string();
            store
                .ensure_keyed_job(
                    COMPLETION_GROUP_JOB_KIND,
                    &group_id,
                    Duration::ZERO,
                    None,
                    Some(&payload),
                )
                .await
                .unwrap();
            JobCancelCase {
                services,
                make_successor: Box::new(|s| {
                    Box::pin(async move {
                        let bus = EventBus::new(s.clone());
                        let svc = compose(Services::new_isolated(s).with_event_bus(bus));
                        svc.prepare_startup_completion_recovery().await;
                        svc
                    })
                }),
                handler: Arc::new(CompletionGroupJob),
                key: group_id.clone(),
                context: (tmp, ws, group_id),
            }
        },
        |services, ctx, point, _status| async move {
            let groups = services
                .store()
                .list_undelivered_groups(&ctx.1)
                .await
                .unwrap();
            assert!(
                groups.len() <= 1,
                "delegation group state valid after cancel at #{point}"
            );
        },
        |services, ctx, point| async move {
            let groups = services
                .store()
                .list_undelivered_groups(&ctx.1)
                .await
                .unwrap();
            assert!(
                !groups.iter().any(|g| g.group_id == ctx.2),
                "delegation group settled after recovery at #{point}"
            );
        },
    )
    .await;
}

/// 19. `agent.resume` (`AgentResumeJob`).
#[tokio::test]
async fn cancel_safety_agent_resume() {
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, services) = open_composed().await;
            let (ws, agent) = seed_workspace_and_agent(&store).await;
            let now = now_iso();
            store
                .insert_interrupted_agent(&agent, &ws, "active", &now)
                .await
                .unwrap();
            store
                .ensure_keyed_job(AGENT_RESUME_JOB, agent.as_str(), Duration::ZERO, None, None)
                .await
                .unwrap();
            JobCancelCase {
                services,
                make_successor: composed_successor(),
                handler: Arc::new(AgentResumeJob),
                key: agent.0.clone(),
                context: (tmp, agent),
            }
        },
        |services, ctx, point, _status| async move {
            // Interrupted row remains readable and never corrupted mid-cancel.
            let _ = services
                .store()
                .get_interrupted_agent(&ctx.1)
                .await
                .unwrap_or_else(|e| {
                    panic!("get_interrupted_agent failed after cancel at #{point}: {e}")
                });
        },
        |services, ctx, point| async move {
            assert!(
                services
                    .store()
                    .job_status(AGENT_RESUME_JOB, ctx.1.as_str())
                    .await
                    .unwrap()
                    .is_none(),
                "agent.resume one-shot job row removed after recovery at #{point}"
            );
        },
    )
    .await;
}

/// The account API as `cloud.membership.reconcile` reads it: it lists only
/// `u-kept`.
struct ListsOnlyKept;

impl intent_core::cloud_session::CloudAuthority for ListsOnlyKept {
    fn verify(
        &self,
        _token: &str,
        _tenant: &str,
    ) -> intent_core::BoxFuture<
        '_,
        Result<intent_core::cloud_session::CloudIdentity, intent_core::cloud_session::CloudRefusal>,
    > {
        Box::pin(async { Err(intent_core::cloud_session::CloudRefusal::Unauthorized) })
    }

    fn is_revoked(&self, _session: &intent_core::cloud_session::CloudSession) -> bool {
        false
    }

    fn tenant_members(
        &self,
        _tenant: &str,
    ) -> intent_core::BoxFuture<
        '_,
        Result<
            Option<intent_core::cloud_session::CloudMemberList>,
            intent_core::cloud_session::CloudRefusal,
        >,
    > {
        Box::pin(async {
            Ok(Some(intent_core::cloud_session::CloudMemberList {
                generation: 1,
                members: vec![intent_core::cloud_session::CloudMember {
                    user: "u-kept".to_owned(),
                    role: intent_core::HostMemberRole::Member,
                }],
            }))
        })
    }
}

fn cloud_tenant(services: Services) -> Services {
    services
        .with_tenant_kind(intent_core::TenantKind::Cloud)
        .with_cloud_authority(Arc::new(ListsOnlyKept), "cloud")
}

async fn mirrored_users(store: &Store) -> Vec<String> {
    let mut users: Vec<String> = store
        .list_mirrored_host_members("intent", "cloud.intentapp.dev")
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.external_user_id)
        .collect();
    users.sort();
    users
}

/// `cloud.membership.reconcile` (`CloudMembershipReconcileJob`).
#[tokio::test]
async fn cancel_safety_cloud_membership_reconcile() {
    use intent_services::cloud_membership_job::{
        CloudMembershipReconcileJob, CLOUD_MEMBERSHIP_RECONCILE_PERIOD,
    };
    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, store, base) = open_composed().await;
            for user in ["u-gone", "u-kept"] {
                let now = now_iso();
                let principal = intent_core::Principal {
                    id: intent_core::PrincipalId::from(format!("p-{user}")),
                    github_user_id: None,
                    identity: Some(intent_core::PrincipalIdentity {
                        provider: "intent".to_owned(),
                        host: "cloud.intentapp.dev".to_owned(),
                        external_user_id: user.to_owned(),
                    }),
                    login: None,
                    display_name: None,
                    avatar_url: None,
                    is_primary: false,
                    created_at: now.clone(),
                    updated_at: now,
                };
                store
                    .mirror_host_member(&principal, intent_core::HostMemberRole::Member)
                    .await
                    .unwrap();
            }
            JobCancelCase {
                services: cloud_tenant(base),
                make_successor: sync_successor(|s| {
                    let bus = EventBus::new(s.clone());
                    cloud_tenant(compose(Services::new_isolated(s).with_event_bus(bus)))
                }),
                handler: Arc::new(CloudMembershipReconcileJob::new(
                    CLOUD_MEMBERSHIP_RECONCILE_PERIOD,
                )),
                key: String::new(),
                context: tmp,
            }
        },
        |services, _ctx, point, _status| async move {
            let users = mirrored_users(services.store()).await;
            assert!(
                users.contains(&"u-kept".to_owned()),
                "a listed member stays after cancel at #{point}: {users:?}"
            );
        },
        |services, _ctx, point| async move {
            assert_eq!(
                mirrored_users(services.store()).await,
                vec!["u-kept".to_owned()],
                "the unlisted member is removed after recovery at #{point}"
            );
        },
    )
    .await;
}

struct CancelTestObjectMaintenance {
    deleted: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    swept: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl intent_services::storage_ports::ObjectStorageMaintenance for CancelTestObjectMaintenance {
    fn delete_workspace_objects<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
    ) -> intent_core::BoxFuture<
        'a,
        intent_core::Result<intent_services::storage_ports::WorkspaceObjectDeleteReport>,
    > {
        Box::pin(async move {
            tokio::task::yield_now().await;
            self.deleted
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(
                intent_services::storage_ports::WorkspaceObjectDeleteReport {
                    deleted_objects: 1,
                    deleted_bytes: 64,
                },
            )
        })
    }

    fn sweep_orphan_objects(
        &self,
        _min_age: Duration,
        _now: std::time::SystemTime,
    ) -> intent_core::BoxFuture<
        '_,
        intent_core::Result<intent_services::storage_ports::OrphanSweepReport>,
    > {
        Box::pin(async move {
            tokio::task::yield_now().await;
            self.swept.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(intent_services::storage_ports::OrphanSweepReport {
                scanned: 1,
                deleted: 1,
                deleted_bytes: 64,
                skipped_fresh: 0,
                skipped_referenced: 0,
            })
        })
    }
}

/// `storage.workspace-delete` (`WorkspaceObjectDeleteJob`).
#[tokio::test]
async fn cancel_safety_workspace_object_delete() {
    use intent_services::object_storage_jobs::WorkspaceObjectDeleteJob;

    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, _store, base) = open_composed().await;
            let deleted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let swept = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let maint: Arc<dyn intent_services::storage_ports::ObjectStorageMaintenance> =
                Arc::new(CancelTestObjectMaintenance {
                    deleted: Arc::clone(&deleted),
                    swept: Arc::clone(&swept),
                });
            let maint_succ = Arc::clone(&maint);
            let ws_key = "ws-cancel-obj-del".to_owned();
            let services = base
                .with_tenant_kind(intent_core::TenantKind::Cloud)
                .with_object_storage_maintenance(maint);
            services
                .enqueue_workspace_object_delete(&WorkspaceId::from_string(ws_key.clone()))
                .await;
            JobCancelCase {
                services,
                make_successor: sync_successor(move |s| {
                    let bus = EventBus::new(s.clone());
                    compose(Services::new_isolated(s).with_event_bus(bus))
                        .with_tenant_kind(intent_core::TenantKind::Cloud)
                        .with_object_storage_maintenance(Arc::clone(&maint_succ))
                }),
                handler: Arc::new(WorkspaceObjectDeleteJob),
                key: ws_key,
                context: (tmp, deleted),
            }
        },
        |_services, _ctx, _point, _status| async move {},
        |_services, ctx, point| async move {
            assert!(
                ctx.1.load(std::sync::atomic::Ordering::SeqCst) >= 1,
                "workspace object delete should run after recovery at #{point}"
            );
        },
    )
    .await;
}

/// `storage.orphan-sweep` (`ObjectOrphanSweepJob`).
#[tokio::test]
async fn cancel_safety_object_orphan_sweep() {
    use intent_services::object_storage_jobs::ObjectOrphanSweepJob;

    sweep_job_handler_cancellations(
        JobCancelConfig::default(),
        |_| async {
            let (tmp, _store, base) = open_composed().await;
            let deleted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let swept = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let maint: Arc<dyn intent_services::storage_ports::ObjectStorageMaintenance> =
                Arc::new(CancelTestObjectMaintenance {
                    deleted: Arc::clone(&deleted),
                    swept: Arc::clone(&swept),
                });
            let maint_succ = Arc::clone(&maint);
            JobCancelCase {
                services: base
                    .with_tenant_kind(intent_core::TenantKind::Cloud)
                    .with_object_storage_maintenance(maint),
                make_successor: sync_successor(move |s| {
                    let bus = EventBus::new(s.clone());
                    compose(Services::new_isolated(s).with_event_bus(bus))
                        .with_tenant_kind(intent_core::TenantKind::Cloud)
                        .with_object_storage_maintenance(Arc::clone(&maint_succ))
                }),
                handler: Arc::new(ObjectOrphanSweepJob::default()),
                key: String::new(),
                context: (tmp, swept),
            }
        },
        |_services, _ctx, _point, _status| async move {},
        |_services, ctx, point| async move {
            assert!(
                ctx.1.load(std::sync::atomic::Ordering::SeqCst) >= 1,
                "orphan sweep should run after recovery at #{point}"
            );
        },
    )
    .await;
}
