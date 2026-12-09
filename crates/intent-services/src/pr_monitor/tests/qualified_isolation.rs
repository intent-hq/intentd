//! Real GitLab HTTP stalls must not hold the existing GitHub poll lane.
use super::*;
use crate::repository_read_source::tests::{
    routing_json, routing_options, run, ActualRead, ReadServer,
};

const MR: &str = "/api/v4/projects/group%2Fproject/merge_requests/4";

#[intent_test_macros::daemon_test]
async fn qualified_scheduler_slow_or_failed_gitlab_preserves_healthy_github_progress() {
    for failure in ["slow", "outage", "quota"] {
        let provider = ReadServer::new().await;
        let fixture = ActualRead::new(&provider).await;
        routing_options(&fixture);
        let registered =
            routing_json(&run(&fixture.server(), "return await ws.mr.monitor(4);").await);
        assert_eq!(registered["ok"], true);
        let gitlab_id = PrMonitorId(registered["monitor"]["monitorId"].as_str().unwrap().into());
        let forge = StubForge::new();
        let service = fixture
            .auth
            .service
            .as_ref()
            .clone()
            .with_source_control(Arc::new(forge.clone()));
        let github = service
            .pr_monitor_register(
                &fixture.git.workspace.id,
                &fixture.agent,
                "group",
                "project",
                4,
            )
            .await
            .unwrap()
            .0;
        assert_ne!(
            github.monitor_id, gitlab_id,
            "colliding numeric identities stay separate"
        );
        let baseline = service.store.get_pr_monitor(&gitlab_id).await.unwrap();
        let fetched = forge.fetches();
        match failure {
            "slow" => provider.pause(MR),
            "outage" => provider.status(MR, 503),
            "quota" => provider.status(MR, 429),
            _ => unreachable!(),
        }
        let polling = tokio::spawn({
            let service = service.clone();
            async move {
                service.poll_pr_monitors().await;
            }
        });
        if failure == "slow" {
            provider.entered().await;
            let github_key = intent_store::legacy_github_pr_monitor_job_key("group", "project", 4);
            // Wait for the first sweep's GitHub keyed job to finish and release
            // its single-flight `pr.monitor` lease before starting the second
            // sweep: `forge.fetches()` increments at the start of `get_pr`,
            // while the job still holds its lease through DB persistence and
            // lease release.
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(10)),
                async {
                    loop {
                        if forge.fetches() > fetched
                            && service
                                .store
                                .job_status(crate::pr_monitor_job::PR_MONITOR_JOB, &github_key)
                                .await
                                .unwrap()
                                .is_some_and(|status| !status.started || status.finished)
                        {
                            if let Some(lease) = service
                                .store
                                .acquire_job_lease(
                                    crate::pr_monitor_job::PR_MONITOR_JOB,
                                    &github_key,
                                    Duration::from_secs(60),
                                    u32::MAX,
                                )
                                .await
                                .unwrap()
                            {
                                service.store.release_lease(lease).await.unwrap();
                                break;
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                },
            )
            .await
            .unwrap();
            assert!(!polling.is_finished(), "GitLab request must still be held");
            // A second sweep cannot wait on the occupied GitLab lane.
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(10)),
                service.poll_pr_monitors(),
            )
            .await
            .unwrap();
            assert!(forge.fetches() >= fetched + 2);
            provider.resume();
        }
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            polling,
        )
        .await
        .unwrap()
        .unwrap();
        if failure != "slow" {
            service.poll_pr_monitors().await;
            assert!(forge.fetches() >= fetched + 2);
        }
        assert!(!service.sweeps_rate_limited().await);
        let github_after = service
            .store
            .get_pr_monitor(&github.monitor_id)
            .await
            .unwrap();
        assert!(github_after.last_error.is_none());
        assert_ne!(github_after.last_polled_at, github.last_polled_at);
        let gitlab_after = service.store.get_pr_monitor(&gitlab_id).await.unwrap();
        assert_eq!(gitlab_after.baseline_snapshot, baseline.baseline_snapshot);
        assert!(gitlab_after.pending_changes.is_empty());
        assert_ne!(gitlab_after.last_snapshot, github_after.last_snapshot);
    }
}
