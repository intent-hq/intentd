//! Cloud tenant object storage maintenance jobs (A7 §6, step O8):
//!
//! - [`WorkspaceObjectDeleteJob`] (`storage.workspace-delete`, keyed by
//!   `workspace_id`): runs after a cloud workspace's rows are hard-deleted,
//!   deleting `attachments/<ws>/`, `note-assets/<ws>/`, and `script-output/<ws>/`
//!   under the server-tenant STS role. Retry-safe across crashes and transient
//!   S3 outages; removes its job row once complete.
//! - [`ObjectOrphanSweepJob`] (`storage.orphan-sweep`, daily periodic): sweeps
//!   objects across the server's four kinds (`attachments`, `note-assets`,
//!   `apps`, `script-output`) that are older than 24 hours and have no live
//!   Postgres pointer row.
//!
//! Both jobs are no-ops / unwanted on self-hosted tenants and the desktop daemon
//! (which have no [`ObjectStorageMaintenance`](crate::storage_ports::ObjectStorageMaintenance)
//! port attached).

use std::time::{Duration, SystemTime};

use intent_core::{Error, WorkspaceId};
use intent_store::JobSeed;

use crate::jobs::{
    JobClass, JobContext, JobFuture, JobHandler, JobNext, JobPlacement, JobSpec, WantedFuture,
};
use crate::Services;

/// Keyed job kind for deleting a hard-deleted workspace's S3 object prefixes
/// (key = `workspace_id`).
pub const WORKSPACE_OBJECT_DELETE_JOB: &str = "storage.workspace-delete";

/// Periodic job kind for the daily tenant orphan object sweep (key = `""`).
pub const OBJECT_ORPHAN_SWEEP_JOB: &str = "storage.orphan-sweep";

/// Default cadence for the daily orphan sweep (24 h, A7 §6).
pub const DEFAULT_ORPHAN_SWEEP_PERIOD: Duration = Duration::from_secs(24 * 3_600);

/// Minimum age before an unreferenced object is eligible for deletion (24 h, A7 §6).
pub const DEFAULT_ORPHAN_MIN_AGE: Duration = Duration::from_secs(24 * 3_600);

/// Keyed job handler for [`WORKSPACE_OBJECT_DELETE_JOB`].
pub struct WorkspaceObjectDeleteJob;

impl JobHandler for WorkspaceObjectDeleteJob {
    fn spec(&self) -> JobSpec {
        JobSpec::keyed(WORKSPACE_OBJECT_DELETE_JOB, JobClass::Upkeep)
            .with_placement(JobPlacement::Any)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let services = ctx.services().clone();
        let workspace_id = WorkspaceId::from_string(ctx.run().key.clone());
        Box::pin(async move {
            let Some(maintenance) = services.object_storage_maintenance() else {
                return Ok(JobNext::Remove);
            };
            if workspace_id.as_str().is_empty() {
                return Ok(JobNext::Remove);
            }
            // Safety guard: never delete objects if the workspace row still
            // exists (for example, a same-id recreate before the job ran).
            match services.store().get_workspace(&workspace_id).await {
                Ok(_) => {
                    tracing::warn!(
                        workspace = %workspace_id.as_str(),
                        "storage.workspace-delete: workspace row still exists; skipping object deletion"
                    );
                    return Ok(JobNext::Remove);
                }
                Err(Error::NotFound(_)) => {}
                Err(err) => return Err(err),
            }

            let report = maintenance.delete_workspace_objects(&workspace_id).await?;
            tracing::info!(
                workspace = %workspace_id.as_str(),
                deleted_objects = report.deleted_objects,
                deleted_bytes = report.deleted_bytes,
                "storage.workspace-delete completed"
            );
            Ok(JobNext::Remove)
        })
    }
}

/// Daily periodic job handler for [`OBJECT_ORPHAN_SWEEP_JOB`], wanted only on
/// cloud tenants with object storage configured.
pub struct ObjectOrphanSweepJob {
    period: Duration,
    min_age: Duration,
}

impl Default for ObjectOrphanSweepJob {
    fn default() -> Self {
        Self::new(DEFAULT_ORPHAN_SWEEP_PERIOD, DEFAULT_ORPHAN_MIN_AGE)
    }
}

impl ObjectOrphanSweepJob {
    #[must_use]
    pub const fn new(period: Duration, min_age: Duration) -> Self {
        Self { period, min_age }
    }
}

impl JobHandler for ObjectOrphanSweepJob {
    fn spec(&self) -> JobSpec {
        JobSpec::periodic(OBJECT_ORPHAN_SWEEP_JOB, self.period)
            .with_class(JobClass::Upkeep)
            .with_placement(JobPlacement::Any)
    }

    fn wanted(&self, services: &Services) -> WantedFuture {
        let wanted =
            services.tenant_kind().is_cloud() && services.object_storage_maintenance().is_some();
        Box::pin(std::future::ready(wanted))
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let services = ctx.services().clone();
        let min_age = self.min_age;
        Box::pin(async move {
            let Some(maintenance) = services.object_storage_maintenance() else {
                return Ok(JobNext::Period);
            };
            let report = maintenance
                .sweep_orphan_objects(min_age, SystemTime::now())
                .await?;
            if report.deleted > 0 || report.scanned > 0 {
                tracing::info!(
                    scanned = report.scanned,
                    deleted = report.deleted,
                    deleted_bytes = report.deleted_bytes,
                    skipped_fresh = report.skipped_fresh,
                    skipped_referenced = report.skipped_referenced,
                    "storage.orphan-sweep completed"
                );
            }
            Ok(JobNext::Period)
        })
    }
}

impl Services {
    /// Enqueue the retry-safe keyed job [`WORKSPACE_OBJECT_DELETE_JOB`] for
    /// `workspace_id` when object storage maintenance is configured (cloud
    /// tenants). No-op on self-hosted tenants and the desktop daemon.
    pub async fn enqueue_workspace_object_delete(&self, workspace_id: &WorkspaceId) {
        if self.object_storage_maintenance().is_none() {
            return;
        }
        let seed = JobSeed {
            kind: WORKSPACE_OBJECT_DELETE_JOB,
            key: workspace_id.as_str(),
            period: None,
            first_delay: Duration::ZERO,
            payload: None,
        };
        match self.store.ensure_job(&seed).await {
            Ok(()) => {
                let _ = self
                    .wake_job(WORKSPACE_OBJECT_DELETE_JOB, workspace_id.as_str())
                    .await;
            }
            Err(err) => {
                tracing::warn!(
                    workspace = %workspace_id.as_str(),
                    error = %err,
                    "failed to enqueue storage.workspace-delete keyed job (daily orphan sweep will reclaim)"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, SystemTime};

    use intent_core::{BoxFuture, Error, Result, TenantKind, Workspace, WorkspaceId};
    use intent_store::Store;

    use super::*;
    use crate::jobs::JobLimits;
    use crate::storage_ports::{
        ObjectStorageMaintenance, OrphanSweepReport, WorkspaceObjectDeleteReport,
    };
    use crate::test_support::fixtures::TempDb;

    fn fast_limits() -> JobLimits {
        JobLimits {
            poll_min: Duration::from_millis(10),
            poll_max: Duration::from_millis(50),
            ..JobLimits::default()
        }
    }

    struct FakeMaintenance {
        deleted_workspaces: Mutex<Vec<String>>,
        fail_first_deletes: AtomicUsize,
        sweep_calls: AtomicUsize,
    }

    impl FakeMaintenance {
        fn new(fail_first_deletes: usize) -> Arc<Self> {
            Arc::new(Self {
                deleted_workspaces: Mutex::new(Vec::new()),
                fail_first_deletes: AtomicUsize::new(fail_first_deletes),
                sweep_calls: AtomicUsize::new(0),
            })
        }
    }

    impl ObjectStorageMaintenance for FakeMaintenance {
        fn delete_workspace_objects<'a>(
            &'a self,
            workspace_id: &'a WorkspaceId,
        ) -> BoxFuture<'a, Result<WorkspaceObjectDeleteReport>> {
            Box::pin(async move {
                let remaining = self.fail_first_deletes.load(Ordering::SeqCst);
                if remaining > 0
                    && self
                        .fail_first_deletes
                        .compare_exchange(
                            remaining,
                            remaining - 1,
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                        )
                        .is_ok()
                {
                    return Err(Error::StorageUnavailable("transient s3 outage".into()));
                }
                self.deleted_workspaces
                    .lock()
                    .unwrap()
                    .push(workspace_id.as_str().to_owned());
                Ok(WorkspaceObjectDeleteReport {
                    deleted_objects: 3,
                    deleted_bytes: 512,
                })
            })
        }

        fn sweep_orphan_objects(
            &self,
            _min_age: Duration,
            _now: SystemTime,
        ) -> BoxFuture<'_, Result<OrphanSweepReport>> {
            Box::pin(async move {
                self.sweep_calls.fetch_add(1, Ordering::SeqCst);
                Ok(OrphanSweepReport {
                    scanned: 5,
                    deleted: 2,
                    deleted_bytes: 256,
                    skipped_fresh: 1,
                    skipped_referenced: 2,
                })
            })
        }
    }

    #[tokio::test]
    async fn workspace_object_delete_job_retries_transient_error_and_removes_row() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.unwrap();
        let maint = FakeMaintenance::new(1);
        let svc = Services::new_isolated(store.clone())
            .with_tenant_kind(TenantKind::Cloud)
            .with_object_storage_maintenance(maint.clone());

        let ws = WorkspaceId::from_string("ws-gone-retry");
        svc.enqueue_workspace_object_delete(&ws).await;

        let runner = svc
            .spawn_job_runner(vec![Arc::new(WorkspaceObjectDeleteJob)], fast_limits())
            .expect("job runner starts");

        // Attempt 1 hits transient S3 outage -> job row stays with attempts >= 1 and last_error.
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                loop {
                    if let Some(status) = store
                        .job_status(WORKSPACE_OBJECT_DELETE_JOB, ws.as_str())
                        .await
                        .unwrap()
                    {
                        if status.attempt >= 1 && status.last_error.is_some() {
                            return;
                        }
                    }
                    // timing-guard: poll interval waiting for background job runner attempt
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            },
        )
        .await
        .expect("first attempt should record transient failure");
        assert!(maint.deleted_workspaces.lock().unwrap().is_empty());

        // Pull due immediately for attempt 2 -> succeeds and removes the keyed job row.
        svc.pull_job_due(WORKSPACE_OBJECT_DELETE_JOB, ws.as_str(), Duration::ZERO)
            .await
            .unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                loop {
                    if store
                        .job_status(WORKSPACE_OBJECT_DELETE_JOB, ws.as_str())
                        .await
                        .unwrap()
                        .is_none()
                    {
                        return;
                    }
                    // timing-guard: poll interval waiting for keyed job row removal
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            },
        )
        .await
        .expect("second attempt should succeed and remove job row");

        assert_eq!(
            *maint.deleted_workspaces.lock().unwrap(),
            vec!["ws-gone-retry".to_owned()]
        );
        runner.abort();
    }

    #[tokio::test]
    async fn workspace_object_delete_job_skips_when_workspace_row_still_exists() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.unwrap();
        let ws = WorkspaceId::from_string("ws-still-alive");
        store
            .insert_workspace(&Workspace {
                id: ws.clone(),
                title: "alive".into(),
                branch: "main".into(),
                created_at: "2026-01-01T00:00:00Z".into(),
                updated_at: "2026-01-01T00:00:00Z".into(),
                ..Default::default()
            })
            .await
            .unwrap();

        let maint = FakeMaintenance::new(0);
        let svc = Services::new_isolated(store.clone())
            .with_tenant_kind(TenantKind::Cloud)
            .with_object_storage_maintenance(maint.clone());

        svc.enqueue_workspace_object_delete(&ws).await;
        let runner = svc
            .spawn_job_runner(vec![Arc::new(WorkspaceObjectDeleteJob)], fast_limits())
            .expect("job runner starts");

        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                loop {
                    if store
                        .job_status(WORKSPACE_OBJECT_DELETE_JOB, ws.as_str())
                        .await
                        .unwrap()
                        .is_none()
                    {
                        return;
                    }
                    // timing-guard: poll interval waiting for keyed job row removal
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            },
        )
        .await
        .expect("job row should be removed without deleting objects");
        assert!(
            maint.deleted_workspaces.lock().unwrap().is_empty(),
            "must never delete objects while workspace row exists"
        );
        runner.abort();
    }

    #[tokio::test]
    async fn orphan_sweep_job_wanted_only_on_cloud_with_maintenance() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.unwrap();
        let maint = FakeMaintenance::new(0);
        let job = ObjectOrphanSweepJob::default();

        let self_hosted = Services::new_isolated(store.clone());
        assert!(!job.wanted(&self_hosted).await);

        let cloud_unconfigured =
            Services::new_isolated(store.clone()).with_tenant_kind(TenantKind::Cloud);
        assert!(!job.wanted(&cloud_unconfigured).await);

        let cloud_configured = Services::new_isolated(store)
            .with_tenant_kind(TenantKind::Cloud)
            .with_object_storage_maintenance(maint.clone());
        assert!(job.wanted(&cloud_configured).await);

        let runner = cloud_configured
            .spawn_job_runner(vec![Arc::new(job)], fast_limits())
            .expect("job runner starts");
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                loop {
                    if maint.sweep_calls.load(Ordering::SeqCst) >= 1 {
                        return;
                    }
                    // timing-guard: poll interval waiting for periodic orphan sweep execution
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            },
        )
        .await
        .expect("orphan sweep job should execute on cloud tenant");
        runner.abort();
    }
}
