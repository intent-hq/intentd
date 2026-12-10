//! PR monitors as keyed jobs on both backends (`pr_monitor_job_repo.rs`):
//! each PR with at least one active resolved monitor has one `pr.monitor` job
//! row keyed by `<provider>:<instance>/<project>#<n>`, written and deleted by
//! triggers on `pr_monitor`, and `PR_MONITOR_KEYED_KIND` reconciles drift.
//!
//! The parity tests run on `SQLite` and on Postgres (decoy, then subject).

use std::time::Duration;

use intent_core::{
    now_iso, AgentId, AgentSession, AgentStatus, PrMonitor, PrMonitorId, PrMonitorState,
    RepositoryProvider, RepositoryResourceKind, RepositoryTarget, ReviewTarget, Workspace,
    WorkspaceId,
};
use intent_store::{
    MonitorTargetProvenance, Store, PR_MONITOR_JOB_KIND, PR_MONITOR_JOB_PERIOD,
    PR_MONITOR_KEYED_KIND,
};

use crate::harness::parity_test;

fn workspace(id: &str) -> Workspace {
    Workspace {
        id: WorkspaceId(id.into()),
        title: id.into(),
        branch: "main".into(),
        created_at: now_iso(),
        updated_at: now_iso(),
        ..Default::default()
    }
}

async fn seed_agent(store: &Store, ws: &str, id: &str) {
    let now = now_iso();
    store
        .insert_agent_session(&AgentSession {
            id: AgentId(id.into()),
            workspace_id: WorkspaceId(ws.into()),
            name: id.into(),
            status: AgentStatus::Active,
            created_at: now.clone(),
            updated_at: now,
            ..Default::default()
        })
        .await
        .unwrap();
}

fn github_target(owner: &str, name: &str, number: u64) -> ReviewTarget {
    ReviewTarget {
        repository: RepositoryTarget {
            provider: RepositoryProvider::Github,
            instance_base_url: "https://github.com".into(),
            project_path: format!("{owner}/{name}"),
        },
        kind: RepositoryResourceKind::PullRequest,
        number,
    }
}

fn gitlab_target(project: &str, number: u64) -> ReviewTarget {
    ReviewTarget {
        repository: RepositoryTarget {
            provider: RepositoryProvider::Gitlab,
            instance_base_url: "https://gitlab.example.com".into(),
            project_path: project.into(),
        },
        kind: RepositoryResourceKind::MergeRequest,
        number,
    }
}

fn monitor(
    id: &str,
    ws: &str,
    agent: &str,
    owner: &str,
    name: &str,
    pr: i64,
    last_polled_at: Option<String>,
) -> PrMonitor {
    let now = now_iso();
    PrMonitor {
        monitor_id: PrMonitorId(id.into()),
        workspace_id: WorkspaceId(ws.into()),
        agent_id: AgentId(agent.into()),
        repo_owner: owner.into(),
        repo_name: name.into(),
        pr_number: pr,
        state: PrMonitorState::Active,
        last_snapshot: None,
        baseline_snapshot: None,
        pending_changes: Vec::new(),
        pending_since: None,
        last_change_at: None,
        last_polled_at,
        last_error: None,
        created_at: now.clone(),
        updated_at: now,
    }
}

async fn row(store: &Store, key: &str) -> Option<intent_store::JobStatus> {
    store.job_status(PR_MONITOR_JOB_KIND, key).await.unwrap()
}

// The pr_monitor table's own writes keep its job row: inserting a resolved
// active monitor creates the row (due now when last_polled_at is NULL, due
// after an interval when stamped); case-variant GitHub siblings share one row;
// cancelling one keeps the row and cancelling the last removes it; unresolved
// rows create no job; GitLab preserves project path casing.
parity_test!(a_pr_monitor_row_follows_its_monitors, |store| {
    store.insert_workspace(&workspace("ws-a")).await.unwrap();
    store.insert_workspace(&workspace("ws-b")).await.unwrap();
    seed_agent(&store, "ws-a", "a-1").await;
    seed_agent(&store, "ws-b", "a-2").await;
    seed_agent(&store, "ws-a", "a-3").await;
    seed_agent(&store, "ws-a", "a-4").await;

    // Deferred registration (last_polled_at = None) is due now.
    let m1 = monitor("m-1", "ws-a", "a-1", "Org", "Repo", 42, None);
    let t1 = github_target("Org", "Repo", 42);
    assert!(store
        .insert_qualified_pr_monitor(&m1, &t1, MonitorTargetProvenance::LegacyGithubWriter)
        .await
        .unwrap());
    let key = intent_store::pr_monitor_job_key(&t1);
    assert_eq!(key, "github:https://github.com/org/repo#42");
    let status = row(&store, &key).await.expect("a new monitor has a row");
    assert_eq!(status.due_in, Duration::ZERO, "unpolled monitor is due now");
    assert_eq!(status.period, Some(PR_MONITOR_JOB_PERIOD));

    // A case-variant sibling shares the same job row.
    let m2 = monitor("m-2", "ws-b", "a-2", "org", "repo", 42, Some(now_iso()));
    let t2 = github_target("org", "repo", 42);
    assert_eq!(intent_store::pr_monitor_job_key(&t2), key);
    assert!(store
        .insert_qualified_pr_monitor(&m2, &t2, MonitorTargetProvenance::LegacyGithubWriter)
        .await
        .unwrap());

    // Cancelling one sibling keeps the row.
    store
        .update_pr_monitor_state(&m1.monitor_id, PrMonitorState::Cancelled, &now_iso())
        .await
        .unwrap();
    assert!(
        row(&store, &key).await.is_some(),
        "an active sibling keeps the row"
    );

    // Completing the last active sibling deletes the row.
    store
        .complete_pr_monitor(&m2.monitor_id, &now_iso(), &m2.updated_at)
        .await
        .unwrap();
    assert!(
        row(&store, &key).await.is_none(),
        "completing the last active monitor deletes the row"
    );

    // A freshly polled monitor starts due after one interval (not immediately).
    let m3 = monitor("m-3", "ws-a", "a-1", "o", "r", 9, Some(now_iso()));
    let t3 = github_target("o", "r", 9);
    let k3 = intent_store::pr_monitor_job_key(&t3);
    assert!(store
        .insert_qualified_pr_monitor(&m3, &t3, MonitorTargetProvenance::LegacyGithubWriter)
        .await
        .unwrap());
    let s3 = row(&store, &k3).await.expect("fresh monitor has a row");
    assert!(
        s3.due_in > Duration::from_secs(30),
        "already-polled registration waits an interval: {:?}",
        s3.due_in
    );

    // An unresolved monitor creates no job row.
    let unresolved = monitor("m-unres", "ws-a", "a-3", "o", "r", 99, None);
    assert!(store.insert_pr_monitor(&unresolved).await.unwrap());
    assert!(
        row(&store, "github:https://github.com/o/r#99")
            .await
            .is_none(),
        "unresolved monitor has no job row"
    );

    // GitLab preserves project path casing.
    let m_gl = monitor("m-gl", "ws-a", "a-4", "Group/Sub", "Proj", 7, None);
    let t_gl = gitlab_target("Group/Sub/Proj", 7);
    let k_gl = intent_store::pr_monitor_job_key(&t_gl);
    assert_eq!(k_gl, "gitlab:https://gitlab.example.com/Group/Sub/Proj#7");
    assert!(store
        .insert_qualified_pr_monitor(&m_gl, &t_gl, MonitorTargetProvenance::CapturedRequest)
        .await
        .unwrap());
    assert!(row(&store, &k_gl).await.is_some());
});

// The reconcile inserts missing rows for active resolved monitors and deletes
// orphan rows, while keeping existing rows' schedules intact.
parity_test!(the_pr_monitor_reconcile_creates_and_deletes, |store| {
    store.insert_workspace(&workspace("ws-a")).await.unwrap();
    seed_agent(&store, "ws-a", "a-1").await;
    seed_agent(&store, "ws-a", "a-2").await;
    let m_kept = monitor("m-kept", "ws-a", "a-1", "o", "r", 1, Some(now_iso()));
    let t_kept = github_target("o", "r", 1);
    let k_kept = intent_store::pr_monitor_job_key(&t_kept);
    store
        .insert_qualified_pr_monitor(
            &m_kept,
            &t_kept,
            MonitorTargetProvenance::LegacyGithubWriter,
        )
        .await
        .unwrap();

    let m_lost = monitor(
        "m-lost",
        "ws-a",
        "a-2",
        "o",
        "r",
        2,
        Some("2020-01-01T00:00:00Z".into()),
    );
    let t_lost = github_target("o", "r", 2);
    let k_lost = intent_store::pr_monitor_job_key(&t_lost);
    store
        .insert_qualified_pr_monitor(
            &m_lost,
            &t_lost,
            MonitorTargetProvenance::LegacyGithubWriter,
        )
        .await
        .unwrap();

    // Simulate drift: m_lost lost its row, an orphan exists, m_kept has a custom schedule.
    store
        .delete_keyed_job(PR_MONITOR_JOB_KIND, &k_lost)
        .await
        .unwrap();
    store
        .ensure_keyed_job(
            PR_MONITOR_JOB_KIND,
            "github:https://github.com/o/r#999",
            Duration::ZERO,
            Some(PR_MONITOR_JOB_PERIOD),
            None,
        )
        .await
        .unwrap();
    let hour = Duration::from_secs(3600);
    store
        .delete_keyed_job(PR_MONITOR_JOB_KIND, &k_kept)
        .await
        .unwrap();
    store
        .ensure_keyed_job(PR_MONITOR_JOB_KIND, &k_kept, hour, Some(hour), None)
        .await
        .unwrap();

    let changed = store
        .reconcile_keyed_jobs(&PR_MONITOR_KEYED_KIND)
        .await
        .unwrap();
    assert_eq!((changed.inserted, changed.deleted), (1, 1));

    let lost = row(&store, &k_lost).await.expect("missing row restored");
    assert_eq!(lost.due_in, Duration::ZERO, "old last_polled_at is due now");
    assert_eq!(lost.period, Some(PR_MONITOR_JOB_PERIOD));
    assert!(row(&store, "github:https://github.com/o/r#999")
        .await
        .is_none());
    let kept = row(&store, &k_kept).await.unwrap();
    assert!(
        kept.due_in > hour.saturating_sub(Duration::from_secs(60)),
        "existing row kept its schedule: {:?}",
        kept.due_in
    );
});

// load_active_pr_monitors_for_key returns all active monitors sharing a key
// (including case-variant GitHub repos) and excludes terminal/unresolved/other PRs.
parity_test!(
    load_active_pr_monitors_for_key_groups_case_variants,
    |store| {
        store.insert_workspace(&workspace("ws-a")).await.unwrap();
        store.insert_workspace(&workspace("ws-b")).await.unwrap();
        seed_agent(&store, "ws-a", "a-1").await;
        seed_agent(&store, "ws-b", "a-2").await;
        seed_agent(&store, "ws-a", "a-3").await;
        seed_agent(&store, "ws-a", "a-4").await;

        let m1 = monitor("m-1", "ws-a", "a-1", "Org", "Repo", 42, None);
        let m2 = monitor("m-2", "ws-b", "a-2", "org", "repo", 42, None);
        let m_cancelled = monitor("m-3", "ws-a", "a-3", "org", "repo", 42, None);
        let m_other = monitor("m-4", "ws-a", "a-4", "org", "repo", 43, None);
        let t1 = github_target("Org", "Repo", 42);
        let t2 = github_target("org", "repo", 42);
        let t_other = github_target("org", "repo", 43);

        store
            .insert_qualified_pr_monitor(&m1, &t1, MonitorTargetProvenance::LegacyGithubWriter)
            .await
            .unwrap();
        store
            .insert_qualified_pr_monitor(&m2, &t2, MonitorTargetProvenance::LegacyGithubWriter)
            .await
            .unwrap();
        store
            .insert_qualified_pr_monitor(
                &m_cancelled,
                &t2,
                MonitorTargetProvenance::LegacyGithubWriter,
            )
            .await
            .unwrap();
        store
            .update_pr_monitor_state(
                &m_cancelled.monitor_id,
                PrMonitorState::Cancelled,
                &now_iso(),
            )
            .await
            .unwrap();
        store
            .insert_qualified_pr_monitor(
                &m_other,
                &t_other,
                MonitorTargetProvenance::LegacyGithubWriter,
            )
            .await
            .unwrap();

        let key = intent_store::pr_monitor_job_key(&t1);
        let rows = store.load_active_pr_monitors_for_key(&key).await.unwrap();
        let mut ids: Vec<&str> = rows
            .iter()
            .map(|r| r.monitor().monitor_id.0.as_str())
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, vec!["m-1", "m-2"]);
    }
);

// Malformed `last_polled_at` falls back to due now on both SQLite and Postgres
// (regression guard against Postgres `LEAST(cap, NULL)` returning `cap`).
parity_test!(
    malformed_last_polled_at_schedules_due_now_on_trigger_and_reconcile,
    |store| {
        store.insert_workspace(&workspace("ws-bad")).await.unwrap();
        seed_agent(&store, "ws-bad", "a-1").await;

        let target = github_target("o", "r", 77);
        let key = intent_store::pr_monitor_job_key(&target);
        let m = monitor(
            "m-bad",
            "ws-bad",
            "a-1",
            "o",
            "r",
            77,
            Some("not-a-timestamp".into()),
        );
        store
            .insert_qualified_pr_monitor(&m, &target, MonitorTargetProvenance::LegacyGithubWriter)
            .await
            .unwrap();

        let triggered = row(&store, &key)
            .await
            .expect("trigger creates job row on malformed last_polled_at");
        assert!(
            triggered.due_in <= Duration::from_secs(5),
            "trigger must fall back to due now, got {:?}",
            triggered.due_in
        );

        store
            .delete_keyed_job(PR_MONITOR_JOB_KIND, &key)
            .await
            .unwrap();
        let changed = store
            .reconcile_keyed_jobs(&PR_MONITOR_KEYED_KIND)
            .await
            .unwrap();
        assert_eq!(changed.inserted, 1);
        let reconciled = row(&store, &key)
            .await
            .expect("reconcile recreates job row on malformed last_polled_at");
        assert!(
            reconciled.due_in <= Duration::from_secs(5),
            "reconcile must fall back to due now, got {:?}",
            reconciled.due_in
        );
    }
);
