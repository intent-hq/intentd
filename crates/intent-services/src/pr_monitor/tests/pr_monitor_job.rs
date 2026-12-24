//! PR monitors as the keyed `pr.monitor` job (`crate::pr_monitor_job`):
//! one keyed job per PR, shared fetch across sibling monitors, owner-gone
//! cancellation without forge calls, stateless catch-up from stored stamps,
//! shared forge budget and list hold deferral, kick wakes via `wake_job`,
//! and idle nudges without forge calls.

use super::*;
use crate::jobs::{JobClass, JobHandler, JobLimits, JobPlacement};
use crate::pr_monitor_job::{PrMonitorPollJob, PR_MONITOR_JOB};
use intent_store::legacy_github_pr_monitor_job_key;

fn fast() -> JobLimits {
    JobLimits {
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(50),
        ..JobLimits::default()
    }
}

async fn eventually(what: &str, mut done: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            while !done().await {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .unwrap_or_else(|_| panic!("timed out waiting: {what}"));
}

#[test]
fn the_job_is_keyed_and_of_the_forge_class() {
    let spec = PrMonitorPollJob.spec();
    assert_eq!(spec.kind, "pr.monitor");
    assert!(spec.keyed);
    assert_eq!(spec.class, JobClass::Forge);
    assert_eq!(spec.placement, JobPlacement::RuntimeHost);
}

/// Design §5.3 / §8: a runner that does not host runtimes refuses to register
/// `pr.monitor` (`JobPlacement::RuntimeHost`) and leaves due `pr.monitor` rows
/// untouched.
#[tokio::test]
async fn a_non_host_runner_takes_no_pr_monitor_row() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    let (_m, _) = svc
        .pr_monitor_register(&ws, &owner, "o", "r", 42)
        .await
        .unwrap();
    let key = legacy_github_pr_monitor_job_key("o", "r", 42);
    svc.wake_job(PR_MONITOR_JOB, &key).await.unwrap();
    let before = forge.fetches();

    let non_host = svc.clone().with_node_mode(true);
    assert!(!non_host.hosts_runtimes());
    let runner = non_host
        .spawn_job_runner(vec![Arc::new(PrMonitorPollJob)], fast())
        .expect("owner non-host runner starts");

    // timing-guard: give the runner a couple of poll ticks to prove it leaves
    // the RuntimeHost `pr.monitor` row untouched.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let status = svc
        .store()
        .job_status(PR_MONITOR_JOB, &key)
        .await
        .unwrap()
        .expect("pr.monitor row remains intact");
    assert!(
        !status.started,
        "non-host runner must never take a pr.monitor row"
    );
    assert_eq!(
        forge.fetches(),
        before,
        "non-host runner must make no forge call"
    );
    runner.abort();
}

/// Slice 4b: publishing `agent:idle` directly triggers `agent_completion_triggers`,
/// which pulls stale `pr.monitor` job rows in the workspace due immediately
/// without needing an event-bus loop.
#[tokio::test]
async fn agent_idle_direct_trigger_nudges_stale_pr_monitor() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    let svc = svc.with_pr_monitor_poll_seconds(60);
    let (m, _) = svc
        .pr_monitor_register(&ws, &owner, "o", "r", 42)
        .await
        .unwrap();
    let key = legacy_github_pr_monitor_job_key("o", "r", 42);

    // Backdate `last_polled_at` past the 60 s idle gate and push the job due
    // time far out so only the `agent:idle` direct trigger makes it due now.
    let stale_ts = "2020-01-01T00:00:00Z";
    sqlx::query("UPDATE pr_monitor SET last_polled_at = ?1 WHERE monitor_id = ?2")
        .bind(stale_ts)
        .bind(&m.monitor_id.0)
        .execute(svc.store().write_pool())
        .await
        .unwrap();
    svc.store()
        .delete_keyed_job(PR_MONITOR_JOB, &key)
        .await
        .unwrap();
    svc.store()
        .ensure_keyed_job(
            PR_MONITOR_JOB,
            &key,
            Duration::from_secs(3600),
            Some(intent_store::PR_MONITOR_JOB_PERIOD),
            None,
        )
        .await
        .unwrap();
    assert!(
        !svc.store()
            .job_status(PR_MONITOR_JOB, &key)
            .await
            .unwrap()
            .unwrap()
            .due_in
            .is_zero(),
        "not due before agent:idle"
    );
    let before = forge.fetches();

    svc.publish_agent_event(
        &ws,
        &owner,
        intent_core::events::AGENT_IDLE,
        json!({ "agentId": owner.0, "finishReason": "end_turn" }),
    )
    .await;

    assert!(
        svc.store()
            .job_status(PR_MONITOR_JOB, &key)
            .await
            .unwrap()
            .unwrap()
            .due_in
            .is_zero(),
        "agent:idle direct trigger pulled stale pr.monitor row due"
    );
    assert_eq!(forge.fetches(), before, "nudge itself makes no forge call");
}

/// Two sibling monitors on one PR share a single `pr.monitor` job row and a
/// single forge fetch per run; while changes are debouncing, the next due time
/// is capped by the debounce deadline; when the PR merges, both complete and
/// the job row is removed.
#[tokio::test]
async fn the_runner_shares_one_fetch_across_siblings_and_removes_on_terminal() {
    let (_db, _root, svc, forge, ws1, owner1) = setup().await;
    let svc = svc
        .with_pr_monitor_poll_seconds(60)
        .with_pr_monitor_debounce_seconds(15);
    let (ws2, owner2) = sibling_workspace(&svc, "agent-sibling").await;

    let (m1, _) = svc
        .pr_monitor_register(&ws1, &owner1, "O", "R", 42)
        .await
        .unwrap();
    let (m2, _) = svc
        .pr_monitor_register(&ws2, &owner2, "o", "r", 42)
        .await
        .unwrap();
    let key = legacy_github_pr_monitor_job_key("o", "r", 42);
    assert!(
        svc.store()
            .job_status(PR_MONITOR_JOB, &key)
            .await
            .unwrap()
            .is_some(),
        "sibling monitors share one job row"
    );

    // Move the PR and wake the job so the runner polls it now.
    forge.edit(|s| s.conversation_comments = 1);
    let before = forge.fetches();
    svc.wake_job(PR_MONITOR_JOB, &key).await.unwrap();

    let runner = svc
        .spawn_job_runner(vec![Arc::new(PrMonitorPollJob)], fast())
        .expect("owner runs jobs");

    eventually("both siblings see the pending change", async || {
        let r1 = svc.store().get_pr_monitor(&m1.monitor_id).await.unwrap();
        let r2 = svc.store().get_pr_monitor(&m2.monitor_id).await.unwrap();
        !r1.pending_changes.is_empty() && !r2.pending_changes.is_empty()
    })
    .await;
    eventually("job finish recorded", async || {
        svc.store()
            .job_status(PR_MONITOR_JOB, &key)
            .await
            .unwrap()
            .is_some_and(|s| s.finished)
    })
    .await;
    assert_eq!(
        forge.fetches() - before,
        1,
        "siblings on one PR share ONE fetch"
    );
    let status = svc
        .store()
        .job_status(PR_MONITOR_JOB, &key)
        .await
        .unwrap()
        .unwrap();
    assert!(
        status.due_in <= Duration::from_secs(16),
        "next due time is capped at the 15 s debounce deadline, not 60 s: {:?}",
        status.due_in
    );

    // Terminal merge completes both monitors and removes the job row.
    forge.edit(|s| s.pr_state = PrState::Merged);
    svc.wake_job(PR_MONITOR_JOB, &key).await.unwrap();
    // `pr_monitor_job_au_inactive` deletes the job row in the same SQL
    // statement that marks the last active sibling `Completed`, while the
    // runner is still running that sibling's completion tail (merge wake +
    // events). Wait for the runner to release the PR key's job lease so the
    // terminal run has finished before asserting both wakes were delivered.
    eventually(
        "both monitors complete, row is removed, and terminal run releases its lease",
        async || {
            let r1 = svc.store().get_pr_monitor(&m1.monitor_id).await.unwrap();
            let r2 = svc.store().get_pr_monitor(&m2.monitor_id).await.unwrap();
            let row = svc.store().job_status(PR_MONITOR_JOB, &key).await.unwrap();
            if r1.state != PrMonitorState::Completed
                || r2.state != PrMonitorState::Completed
                || row.is_some()
            {
                return false;
            }
            let Some(free) = svc
                .store()
                .acquire_job_lease(PR_MONITOR_JOB, &key, Duration::from_secs(5), u32::MAX)
                .await
                .unwrap()
            else {
                return false;
            };
            svc.store().release_lease(free).await.unwrap();
            true
        },
    )
    .await;
    assert!(owner_messages(&svc, &owner1).await.contains("merged"));
    assert!(owner_messages(&svc, &owner2).await.contains("merged"));
    runner.abort();
}

/// Owner-gone cancellation runs inside the job handler without a forge call
/// and removes the job row when no active monitor remains.
#[tokio::test]
async fn a_run_cancels_owner_gone_monitor_without_a_forge_call() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    let m = register(&svc, &ws, &owner).await;
    let key = legacy_github_pr_monitor_job_key("o", "r", 42);
    svc.store()
        .set_agent_session_status(&ws, &owner, AgentStatus::Deleted, false, &now_iso(), None)
        .await
        .unwrap();

    let before = forge.fetches();
    svc.wake_job(PR_MONITOR_JOB, &key).await.unwrap();
    svc.poll_due_pr_monitors().await;

    assert_eq!(
        forge.fetches(),
        before,
        "owner-gone cancel makes no forge call"
    );
    assert_eq!(
        svc.store()
            .get_pr_monitor(&m.monitor_id)
            .await
            .unwrap()
            .state,
        PrMonitorState::Cancelled
    );
    assert!(
        svc.store()
            .job_status(PR_MONITOR_JOB, &key)
            .await
            .unwrap()
            .is_none(),
        "row removed once no active monitor remains"
    );
}

/// Stateless catch-up: when the PR's newest `lastPolledAt` is older than
/// `2 * interval`, the next poll skips the debounce window and delivers at
/// once — without any in-memory catch-up flag.
#[tokio::test]
async fn catch_up_from_stored_stamps_skips_debounce_after_downtime() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    let svc = svc
        .with_pr_monitor_poll_seconds(60)
        .with_pr_monitor_debounce_seconds(300);
    let (m, _) = svc
        .pr_monitor_register(&ws, &owner, "o", "r", 42)
        .await
        .unwrap();
    // Simulate > 2 * 60s downtime (e.g. 5 minutes).
    let old = (time::OffsetDateTime::now_utc() - time::Duration::seconds(300))
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    backdate(&svc, &m.monitor_id, &old).await;
    forge.edit(|s| s.conversation_comments = 1);

    svc.poll_due_pr_monitors().await;
    assert!(
        !owner_messages(&svc, &owner).await.is_empty(),
        "stale lastPolledAt (> 2 * interval) delivers immediately without debounce"
    );
}

/// An empty shared forge budget defers the `pr.monitor` job without a forge
/// call, without a job failure (`attempt == 0`) and without `lastError`.
#[tokio::test]
async fn an_empty_forge_budget_defers_without_failure_or_last_error() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    let m = register(&svc, &ws, &owner).await;
    let key = legacy_github_pr_monitor_job_key("o", "r", 42);

    // Drain the bucket completely.
    let budget_key = svc.sweep_forge_key();
    let policy = svc.forge_budget_policy();
    svc.store()
        .take_forge_budget(&budget_key, policy.capacity, &policy)
        .await
        .unwrap();

    let before = forge.fetches();
    svc.wake_job(PR_MONITOR_JOB, &key).await.unwrap();
    svc.poll_due_pr_monitors().await;

    assert_eq!(
        forge.fetches(),
        before,
        "no forge call when bucket is empty"
    );
    let status = svc
        .store()
        .job_status(PR_MONITOR_JOB, &key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.attempt, 0, "deferral is not a failure");
    assert!(status.last_error.is_none());
    assert!(status.due_in > Duration::ZERO, "deferred into the future");
    let row = svc.store().get_pr_monitor(&m.monitor_id).await.unwrap();
    assert!(row.last_error.is_none(), "no lastError on budget deferral");
}

/// While a repository list hold is active on the shared forge budget, a
/// `pr.monitor` job defers without a forge call or failure.
#[tokio::test]
async fn a_list_hold_defers_the_pr_monitor_job_without_failure() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    let m = register(&svc, &ws, &owner).await;
    let key = legacy_github_pr_monitor_job_key("o", "r", 42);

    // Drain enough tokens so a 40-token list cannot fit and sets the list hold,
    // while leaving > 3 tokens (so without the hold a 3-token monitor would pass).
    let budget_key = svc.sweep_forge_key();
    let policy = svc.forge_budget_policy();
    let leave = 20_u64;
    svc.store()
        .take_forge_budget(&budget_key, policy.capacity.saturating_sub(leave), &policy)
        .await
        .unwrap();
    let list_grant = svc
        .store()
        .take_forge_budget(&budget_key, 40, &policy)
        .await
        .unwrap();
    assert!(
        matches!(list_grant, intent_store::ForgeGrant::Wait(_)),
        "list hold is now active"
    );

    let before = forge.fetches();
    svc.wake_job(PR_MONITOR_JOB, &key).await.unwrap();
    svc.poll_due_pr_monitors().await;

    assert_eq!(forge.fetches(), before, "list hold defers monitor poll");
    let status = svc
        .store()
        .job_status(PR_MONITOR_JOB, &key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.attempt, 0);
    assert!(status.due_in > Duration::ZERO);
    let row = svc.store().get_pr_monitor(&m.monitor_id).await.unwrap();
    assert!(row.last_error.is_none());
}

/// The idle nudge makes stale `pr.monitor` job rows due now without making
/// any forge calls itself.
#[tokio::test]
async fn idle_nudge_wakes_stale_pr_monitor_job_without_forge_calls() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    let m = register(&svc, &ws, &owner).await;
    let key = legacy_github_pr_monitor_job_key("o", "r", 42);

    // Make the monitor's last_polled_at older than the 60s idle gate, while
    // keeping the job row due far in the future (e.g. dormant tier).
    let old = (time::OffsetDateTime::now_utc() - time::Duration::seconds(120))
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    let row = svc.store().get_pr_monitor(&m.monitor_id).await.unwrap();
    svc.store()
        .update_pr_monitor_poll(
            &m.monitor_id,
            PrMonitorPollUpdate {
                last_snapshot: row.last_snapshot.as_deref(),
                baseline_snapshot: row.baseline_snapshot.as_deref(),
                pending_changes: &row.pending_changes,
                pending_since: row.pending_since.as_deref(),
                last_change_at: row.last_change_at.as_deref(),
                last_polled_at: Some(&old),
                last_error: None,
                updated_at: &now_iso(),
                expected_updated_at: &row.updated_at,
            },
        )
        .await
        .unwrap();
    svc.store()
        .delete_keyed_job(PR_MONITOR_JOB, &key)
        .await
        .unwrap();
    svc.store()
        .ensure_keyed_job(
            PR_MONITOR_JOB,
            &key,
            Duration::from_secs(900),
            Some(intent_store::PR_MONITOR_JOB_PERIOD),
            None,
        )
        .await
        .unwrap();

    let before = forge.fetches();
    svc.refresh_prs_on_agent_idle(&ws).await;
    assert_eq!(
        forge.fetches(),
        before,
        "idle nudge makes no forge calls directly"
    );
    let status = svc
        .store()
        .job_status(PR_MONITOR_JOB, &key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        status.due_in,
        Duration::ZERO,
        "idle nudge pulled the stale pr.monitor row due now"
    );
}

/// Registering a second monitor for the same unchanged PR in an active
/// workspace pulls the shared `pr.monitor` job forward from an existing
/// dormant sibling's slow schedule.
#[tokio::test]
async fn registering_in_active_workspace_pulls_shared_dormant_job_forward() {
    let (_db, _root, svc, _forge, ws_a, owner_a) = setup().await;
    let _m_a = register(&svc, &ws_a, &owner_a).await;
    let key = legacy_github_pr_monitor_job_key("o", "r", 42);

    // Put the shared job row on workspace A's dormant 900s cadence.
    svc.store()
        .delete_keyed_job(PR_MONITOR_JOB, &key)
        .await
        .unwrap();
    svc.store()
        .ensure_keyed_job(
            PR_MONITOR_JOB,
            &key,
            Duration::from_secs(900),
            Some(intent_store::PR_MONITOR_JOB_PERIOD),
            None,
        )
        .await
        .unwrap();

    // Workspace B has an active agent registering the same unchanged PR at the
    // default 60s poll interval.
    let ws_b = WorkspaceId("ws-b".into());
    let now = now_iso();
    svc.store()
        .insert_workspace(&Workspace {
            id: ws_b.clone(),
            title: "ws-b".into(),
            path: Some("/tmp/ws-b".into()),
            created_at: now.clone(),
            updated_at: now.clone(),
            ..Workspace::default()
        })
        .await
        .unwrap();
    let owner_b = AgentId("agent-b".into());
    svc.store()
        .insert_agent_session(&AgentSession {
            id: owner_b.clone(),
            workspace_id: ws_b.clone(),
            name: "Agent B".into(),
            name_explicitly_set: true,
            status: AgentStatus::Active,
            created_at: now.clone(),
            updated_at: now,
            ..AgentSession::default()
        })
        .await
        .unwrap();
    let _m_b = register(&svc, &ws_b, &owner_b).await;

    let status = svc
        .store()
        .job_status(PR_MONITOR_JOB, &key)
        .await
        .unwrap()
        .unwrap();
    assert!(
        status.due_in <= Duration::from_secs(65),
        "active workspace registration must pull dormant shared job forward, got {:?}",
        status.due_in
    );
}

/// Check/Flush controls run inline under the PR key's `job.pr.monitor` lease:
/// when another poll holds the lease, both `pr_monitor_check_and_flush` and
/// `pr_monitor_flush` wait until the lease is released, then run and release
/// the lease afterwards.
#[tokio::test]
async fn flush_and_check_wait_for_held_job_lease_and_release_after() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    let svc = svc.with_pr_monitor_debounce_seconds(3600);
    let monitor = register(&svc, &ws, &owner).await;
    let key = legacy_github_pr_monitor_job_key("o", "r", 42);

    // 1. Checked flush (`check: true`) waits for a held job lease, then polls
    //    and emits once released, leaving the lease free afterwards.
    forge.edit(|s| s.conversation_comments = 1);
    let before = forge.fetches();
    let held = svc
        .store()
        .acquire_job_lease(PR_MONITOR_JOB, &key, Duration::from_secs(600), u32::MAX)
        .await
        .unwrap()
        .expect("hold pr.monitor job lease");

    let check_task = tokio::spawn({
        let (svc, ws, id) = (svc.clone(), ws.clone(), monitor.monitor_id.clone());
        async move { svc.pr_monitor_check_and_flush(&ws, &id).await }
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        !check_task.is_finished(),
        "pr_monitor_check_and_flush must wait while the PR key's job lease is held"
    );
    assert_eq!(
        forge.fetches(),
        before,
        "no forge fetch while another holder owns the PR key's job lease"
    );

    svc.store().release_lease(held).await.unwrap();
    let checked = check_task.await.unwrap().expect("checked flush succeeds");
    assert!(checked, "checked flush delivered the new comment");
    assert_eq!(forge.fetches(), before + 1);
    let free = svc
        .store()
        .acquire_job_lease(PR_MONITOR_JOB, &key, Duration::from_secs(600), u32::MAX)
        .await
        .unwrap()
        .expect("checked flush released the job lease");
    svc.store().release_lease(free).await.unwrap();

    // 2. Unchecked flush (`check: false`) also waits for a held job lease,
    //    then delivers pending changes once released and releases the lease.
    forge.edit(|s| s.conversation_comments = 2);
    svc.poll_pr_monitors().await;
    let row = svc
        .store()
        .get_pr_monitor(&monitor.monitor_id)
        .await
        .unwrap();
    assert!(!row.pending_changes.is_empty());

    let held = svc
        .store()
        .acquire_job_lease(PR_MONITOR_JOB, &key, Duration::from_secs(600), u32::MAX)
        .await
        .unwrap()
        .expect("hold pr.monitor job lease");
    let flush_task = tokio::spawn({
        let (svc, ws, id) = (svc.clone(), ws.clone(), monitor.monitor_id.clone());
        async move { svc.pr_monitor_flush(&ws, &id).await }
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        !flush_task.is_finished(),
        "pr_monitor_flush must wait while the PR key's job lease is held"
    );

    svc.store().release_lease(held).await.unwrap();
    let flushed = flush_task.await.unwrap().expect("unchecked flush succeeds");
    assert!(flushed, "unchecked flush delivered pending changes");
    let free = svc
        .store()
        .acquire_job_lease(PR_MONITOR_JOB, &key, Duration::from_secs(600), u32::MAX)
        .await
        .unwrap()
        .expect("unchecked flush released the job lease");
    svc.store().release_lease(free).await.unwrap();
}

/// When the PR key's `job.pr.monitor` lease stays held past the flush wait
/// timeout, both Check and Flush report "in progress" (`Error::StoreBusy`)
/// without issuing a forge call or delivering a wake.
#[tokio::test]
async fn flush_and_check_report_in_progress_when_job_lease_stays_held() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    let svc = svc.with_pr_monitor_debounce_seconds(3600);
    svc.set_pr_monitor_flush_lease_timeout(Duration::from_millis(100));
    let monitor = register(&svc, &ws, &owner).await;
    let key = legacy_github_pr_monitor_job_key("o", "r", 42);

    forge.edit(|s| s.conversation_comments = 1);
    svc.poll_pr_monitors().await;
    let before = forge.fetches();

    let held = svc
        .store()
        .acquire_job_lease(PR_MONITOR_JOB, &key, Duration::from_secs(600), u32::MAX)
        .await
        .unwrap()
        .expect("hold pr.monitor job lease");

    let check_err = svc
        .pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
        .await
        .expect_err("checked flush must report in progress while lease stays held");
    assert!(
        matches!(check_err, Error::StoreBusy(ref msg) if msg.contains("in progress")),
        "expected StoreBusy(\"in progress\"), got {check_err:?}"
    );
    assert_eq!(forge.fetches(), before, "no forge fetch on timeout");

    let flush_err = svc
        .pr_monitor_flush(&ws, &monitor.monitor_id)
        .await
        .expect_err("unchecked flush must report in progress while lease stays held");
    assert!(
        matches!(flush_err, Error::StoreBusy(ref msg) if msg.contains("in progress")),
        "expected StoreBusy(\"in progress\"), got {flush_err:?}"
    );

    svc.store().release_lease(held).await.unwrap();
}
