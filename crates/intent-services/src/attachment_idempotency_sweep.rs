//! The retention sweep of expired attachment idempotency keys
//! (intent-hq/intent#4691) as a daily job,
//! [`ATTACHMENT_IDEMPOTENCY_SWEEP_JOB`], on the job runner of both daemons
//! (`crate::jobs`): the desktop daemon's (node mode included: it is backend
//! upkeep) and each orchestrator tenant's.
//!
//! A binding lives 7 days. A keyed placement or `begin` also sweeps
//! lazily, so the job only bounds the table while no keyed upload comes.
//! Each run is one `Services::sweep_expired_attachment_idempotency_keys`:
//! it deletes the bindings past their retention (never the attachment
//! rows) in one write, so a repeated run deletes nothing more. A failed
//! sweep is logged at WARN and the run still succeeds, as the other store
//! sweeps do; the next run is a period later. The run writes inside the job
//! lease's write guard, so on Postgres a run whose lease was lost deletes
//! nothing.
//!
//! It replaces the sweep each start ran: a daemon that runs for weeks now
//! sweeps daily, and one that restarts often sweeps only when the job row
//! is due (the row keeps its due time across restarts).

use std::time::Duration;

use crate::jobs::{JobContext, JobFuture, JobHandler, JobNext, JobSpec};

/// The job kind of the attachment idempotency sweep
/// ([`AttachmentIdempotencySweepJob`]).
pub const ATTACHMENT_IDEMPOTENCY_SWEEP_JOB: &str = "store.attachment-idempotency-sweep";

/// The sweep's period: daily.
pub const DEFAULT_SWEEP_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

/// The delay before the sweep's first run once its row is first seeded:
/// soon, clear of the startup burst (the boot sweep it replaces ran at
/// once).
pub const DEFAULT_SWEEP_START_DELAY: Duration = Duration::from_secs(30);

/// The attachment idempotency sweep as a periodic job: one sweep per run,
/// every `interval`, the first `start_delay` after its row is first seeded.
/// A row that exists keeps its due time, so a restart runs an overdue sweep
/// on the runner's first pass and does not sweep again before then. See
/// the [module docs](self).
#[derive(Debug, Clone, Copy)]
pub struct AttachmentIdempotencySweepJob {
    interval: Duration,
    start_delay: Duration,
}

impl AttachmentIdempotencySweepJob {
    #[must_use]
    pub fn new(interval: Duration, start_delay: Duration) -> Self {
        Self {
            interval,
            start_delay,
        }
    }
}

impl Default for AttachmentIdempotencySweepJob {
    fn default() -> Self {
        Self::new(DEFAULT_SWEEP_INTERVAL, DEFAULT_SWEEP_START_DELAY)
    }
}

impl JobHandler for AttachmentIdempotencySweepJob {
    fn spec(&self) -> JobSpec {
        JobSpec::periodic(ATTACHMENT_IDEMPOTENCY_SWEEP_JOB, self.interval)
            .with_first_delay(self.start_delay)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        Box::pin(async move {
            ctx.services()
                .sweep_expired_attachment_idempotency_keys()
                .await;
            Ok(JobNext::Period)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use intent_store::{JobSeed, Store};

    use super::{
        AttachmentIdempotencySweepJob, ATTACHMENT_IDEMPOTENCY_SWEEP_JOB, DEFAULT_SWEEP_INTERVAL,
        DEFAULT_SWEEP_START_DELAY,
    };
    use crate::jobs::{JobHandler, JobLimits};
    use crate::Services;

    const HOUR: Duration = Duration::from_secs(3600);

    fn wait() -> Duration {
        intentd_test_support::test_timeout(Duration::from_secs(20))
    }

    fn fast() -> JobLimits {
        JobLimits {
            tenant_cap: 2,
            poll_min: Duration::from_millis(10),
            poll_max: Duration::from_millis(50),
            stop_grace: Duration::from_secs(5),
        }
    }

    /// Bind `key` to a new attachment row, the binding created
    /// `minutes_ago`.
    async fn bind_attachment_key(store: &Store, key: &str, minutes_ago: i64) {
        let record = intent_store::AttachmentRecord {
            id: format!("attachment-{key}"),
            workspace_id: intent_core::WorkspaceId("ws-attach-sweep".into()),
            file_name: format!("{key}.txt"),
            mime_type: None,
            size: 1,
            uploaded_at: intent_core::now_iso(),
            stored_path: format!(".intent/attachments/{key}.txt"),
        };
        store
            .insert_attachment_with_idempotency_key(
                &record,
                key,
                "fingerprint",
                "2000-01-01T00:00:00Z",
            )
            .await
            .unwrap();
        sqlx::query("UPDATE attachment_idempotency_keys SET created_at = ? WHERE key = ?")
            .bind(intent_core::iso_minutes_ago(minutes_ago))
            .bind(key)
            .execute(store.write_pool())
            .await
            .unwrap();
    }

    async fn attachment_keys(store: &Store) -> Vec<String> {
        sqlx::query_scalar("SELECT key FROM attachment_idempotency_keys ORDER BY key")
            .fetch_all(store.write_pool())
            .await
            .unwrap()
    }

    async fn attachment_rows(store: &Store) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM attachments")
            .fetch_one(store.write_pool())
            .await
            .unwrap()
    }

    /// Make the sweep due now, as a row an earlier run left behind would be.
    async fn due_now(store: &Store) {
        store
            .ensure_job(&JobSeed {
                kind: ATTACHMENT_IDEMPOTENCY_SWEEP_JOB,
                key: "",
                period: Some(HOUR),
                first_delay: Duration::ZERO,
                payload: None,
            })
            .await
            .unwrap();
    }

    async fn finished_run(store: &Store) -> intent_store::JobStatus {
        tokio::time::timeout(wait(), async {
            loop {
                let status = store
                    .job_status(ATTACHMENT_IDEMPOTENCY_SWEEP_JOB, "")
                    .await
                    .unwrap();
                if status.as_ref().is_some_and(|s| s.finished) {
                    break status.unwrap();
                }
                // timing-guard: poll until the run recorded its result
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the sweep job runs")
    }

    /// One sweep per tenant, daily, the first soon after its row is first
    /// seeded.
    #[test]
    fn the_sweep_is_one_daily_job_that_starts_soon() {
        assert_eq!(
            ATTACHMENT_IDEMPOTENCY_SWEEP_JOB,
            "store.attachment-idempotency-sweep"
        );
        assert_eq!(DEFAULT_SWEEP_INTERVAL, Duration::from_secs(24 * 3600));
        assert!(DEFAULT_SWEEP_START_DELAY <= Duration::from_secs(60));
        let spec = AttachmentIdempotencySweepJob::default().spec();
        assert_eq!(spec.kind, ATTACHMENT_IDEMPOTENCY_SWEEP_JOB);
        assert_eq!(spec.key, "");
        assert_eq!(spec.period, Some(DEFAULT_SWEEP_INTERVAL));
        assert_eq!(spec.first_delay, DEFAULT_SWEEP_START_DELAY);
        let fast = AttachmentIdempotencySweepJob::new(HOUR, Duration::ZERO).spec();
        assert_eq!(fast.period, Some(HOUR));
        assert_eq!(fast.first_delay, Duration::ZERO);
    }

    /// A due sweep runs on the job runner: it deletes the bindings past
    /// their 7-day retention, keeps the live ones and every attachment
    /// row, and the job is due again after its period. A repeated run
    /// deletes nothing more.
    #[tokio::test]
    async fn a_due_sweep_deletes_only_expired_bindings_and_repeats_harmlessly() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        bind_attachment_key(&store, "expired", 8 * 24 * 60).await;
        bind_attachment_key(&store, "live", 60).await;
        due_now(&store).await;
        let svc = Services::new_isolated(store.clone());
        let runner = svc
            .spawn_job_runner(
                vec![Arc::new(AttachmentIdempotencySweepJob::new(
                    HOUR,
                    Duration::ZERO,
                ))],
                fast(),
            )
            .expect("a runner");
        let status = finished_run(&store).await;
        runner.abort();
        assert_eq!(status.last_error, None);
        assert!(
            status.due_in > HOUR.saturating_sub(Duration::from_secs(60)),
            "due after its period"
        );
        assert_eq!(attachment_keys(&store).await, ["live"]);
        assert_eq!(attachment_rows(&store).await, 2, "attachment rows stay");

        // A repeat (at-least-once delivery) deletes nothing more.
        sqlx::query("UPDATE job SET due_at = 0 WHERE kind = ?")
            .bind(ATTACHMENT_IDEMPOTENCY_SWEEP_JOB)
            .execute(store.write_pool())
            .await
            .unwrap();
        let runner = svc
            .spawn_job_runner(
                vec![Arc::new(AttachmentIdempotencySweepJob::new(
                    HOUR,
                    Duration::ZERO,
                ))],
                fast(),
            )
            .expect("a runner");
        tokio::time::timeout(wait(), async {
            loop {
                let again = store
                    .job_status(ATTACHMENT_IDEMPOTENCY_SWEEP_JOB, "")
                    .await
                    .unwrap()
                    .unwrap();
                if again.finished && again.last_token != status.last_token {
                    break;
                }
                // timing-guard: poll until the repeated run recorded its result
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the repeated sweep runs");
        runner.abort();
        assert_eq!(attachment_keys(&store).await, ["live"]);
        assert_eq!(attachment_rows(&store).await, 2);
    }
}
