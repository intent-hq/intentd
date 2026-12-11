//! Unit tests and source lints for slice 4a (`completion.child` and
//! `completion.group` jobs, direct publish triggers, boot vs live rules,
//! retry pace, and gone guards).

use std::path::{Path, PathBuf};
use std::time::Duration;

use intent_core::events::AGENT_IDLE;
use intent_core::{now_iso, AgentStatus, WorkspaceId};
use intent_store::{Store, COMPLETION_CHILD_JOB_KIND, COMPLETION_GROUP_JOB_KIND};
use serde_json::json;
use tokio::time::timeout;

use super::{completion_job_handlers, COMPLETION_RETRY_BASE};
use crate::agent_ops::tests::{
    create_agent, parent_message_count, seed_active_hook, setup, workspace, TempDb,
};
use crate::jobs::{JobLimits, JobPlacement};
use crate::test_support::fake_runtime::FakeRuntime;
use crate::Services;

#[tokio::test]
async fn specs_declare_agent_class_runtime_host_and_1s_retry_base() {
    for handler in completion_job_handlers() {
        let spec = handler.spec();
        assert!(spec.keyed);
        assert_eq!(spec.class, crate::jobs::JobClass::Agent);
        assert_eq!(spec.placement, JobPlacement::RuntimeHost);
        assert_eq!(spec.retry_base, COMPLETION_RETRY_BASE);
    }
}

/// Design §10: a seeded recovery row with an external wait (active hook)
/// delivers under the boot rule; a live row with an external wait (no
/// completionReport) defers under the live rule.
#[intent_test_macros::daemon_test]
async fn the_boot_rule_applies_only_to_recovery_rows() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.unwrap();
    let ws = WorkspaceId::new();
    store.insert_workspace(&workspace(&ws)).await.unwrap();
    let svc = FakeRuntime::install(Services::new_isolated(store));

    let parent_rec = create_agent(&svc, &ws, "ParentRec").await;
    let child_rec = create_agent(&svc, &ws, "ChildRec").await;
    svc.register_completion_watch_durable(
        &ws,
        &ws,
        parent_rec.clone(),
        "ParentRec".into(),
        child_rec.clone(),
        None,
    )
    .await
    .unwrap();
    let _hook_rec = seed_active_hook(&svc, &ws, &child_rec, "recovery hook").await;
    let mut sess = svc
        .store()
        .get_agent_session_without_messages(&child_rec)
        .await
        .unwrap();
    sess.status = AgentStatus::RuntimeIdle;
    sess.completion_report = Some("finished before restart".into());
    sess.completion_report_timestamp = Some(now_iso());
    svc.store().update_agent_session(&ws, &sess).await.unwrap();

    // Live child with an active hook and an unreported live idle defers.
    let parent_live = create_agent(&svc, &ws, "ParentLive").await;
    let child_live = create_agent(&svc, &ws, "ChildLive").await;
    svc.register_completion_watch_durable(
        &ws,
        &ws,
        parent_live.clone(),
        "ParentLive".into(),
        child_live.clone(),
        None,
    )
    .await
    .unwrap();
    let _hook_live = seed_active_hook(&svc, &ws, &child_live, "live hook").await;

    // Restart: restore watches, seed recovery rows, and also trigger live idle.
    let restarted = FakeRuntime::install(Services::new_isolated(
        Store::open(&tmp.path).await.unwrap(),
    ));
    let _ = restarted.prepare_startup_completion_recovery().await;
    restarted.seed_startup_completion_jobs().await;
    restarted
        .publish_agent_event(
            &ws,
            &child_live,
            AGENT_IDLE,
            json!({ "agentId": child_live.0 }),
        )
        .await;

    let _runner = restarted.spawn_completion_job_runner_for_test();
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                let rec_done = restarted
                    .store()
                    .job_status(COMPLETION_CHILD_JOB_KIND, &child_rec.0)
                    .await
                    .unwrap()
                    .is_none();
                let live_done = restarted
                    .store()
                    .job_status(COMPLETION_CHILD_JOB_KIND, &child_live.0)
                    .await
                    .unwrap()
                    .is_none();
                if rec_done && live_done {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("both completion.child jobs run");
    restarted.shutdown_settings().await;

    assert_eq!(
        parent_message_count(&restarted, &parent_rec).await,
        1,
        "boot rule delivers recovery row despite active hook"
    );
    assert!(
        restarted.find_watches_for_child(&child_rec).is_empty(),
        "recovery watch retired"
    );
    assert_eq!(
        parent_message_count(&restarted, &parent_live).await,
        0,
        "live rule defers when child has active hook and no completionReport"
    );
    assert_eq!(
        restarted.find_watches_for_child(&child_live).len(),
        1,
        "live watch stays armed while hook is active"
    );
}

/// Design §10: a failed completion wake is retried after about 1 s (not 30 s)
/// and delivers once the fault clears.
#[intent_test_macros::daemon_test]
async fn a_delivery_retry_keeps_its_pace() {
    let (_tmp, svc, ws) = setup().await;
    let parent = create_agent(&svc, &ws, "Parent").await;
    let child = create_agent(&svc, &ws, "Child").await;
    svc.register_completion_watch_durable(
        &ws,
        &ws,
        parent.clone(),
        "Parent".into(),
        child.clone(),
        None,
    )
    .await
    .unwrap();

    sqlx::query(
        "CREATE TRIGGER fail_completion_wake BEFORE INSERT ON agent_message BEGIN \
         SELECT RAISE(FAIL, 'injected completion wake failure'); END",
    )
    .execute(svc.store().write_pool())
    .await
    .unwrap();

    let _runner = svc.spawn_completion_job_runner_for_test();
    svc.publish_agent_event(
        &ws,
        &child,
        AGENT_IDLE,
        json!({ "agentId": child.0, "lastResponseSummary": "done" }),
    )
    .await;

    let failed = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if let Some(status) = svc
                    .store()
                    .job_status(COMPLETION_CHILD_JOB_KIND, &child.0)
                    .await
                    .unwrap()
                {
                    if status.attempt >= 1 && status.last_error.is_some() {
                        return status;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("first attempt fails and records retry");

    assert!(
        failed.due_in <= Duration::from_secs(3),
        "failed completion wake must retry around 1 s, not 30 s: due_in={:?}",
        failed.due_in
    );

    sqlx::query("DROP TRIGGER fail_completion_wake")
        .execute(svc.store().write_pool())
        .await
        .unwrap();

    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if parent_message_count(&svc, &parent).await == 1
                    && svc.find_watches_for_child(&child).is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("retry delivers within ~1 s after fault clears");
    svc.shutdown_settings().await;
}

/// Regression (PR #4261 review): when `PendingScriptWake` clears during a
/// `pending_redelivery` job run, the interim marker is consumed and a synthetic
/// completion event is built. If the ensuing wake fails, the handler must
/// persist the synthesized event into the job row so the retry delivers and
/// retires the watch without another child event.
#[intent_test_macros::daemon_test]
async fn pending_redelivery_preserves_synthesized_event_on_retry() {
    let (_tmp, svc, ws) = setup().await;
    let parent = create_agent(&svc, &ws, "ParentPendingRetry").await;
    let child = create_agent(&svc, &ws, "ChildPendingRetry").await;
    svc.register_completion_watch_durable(
        &ws,
        &ws,
        parent.clone(),
        "ParentPendingRetry".into(),
        child.clone(),
        None,
    )
    .await
    .unwrap();

    // Seed a settled script monitor so `WaitingKind::PendingScriptWake` is true.
    let mut monitor = intent_core::ScriptMonitor {
        monitor_id: "mon-pending-retry".into(),
        workspace_id: ws.clone(),
        agent_id: child.clone(),
        script_id: "script-pending-retry".into(),
        run_id: "run-pending-retry".into(),
        script_name: "pending retry fixture".into(),
        mode: intent_core::ScriptMode::Command,
        state: "active".into(),
        created_at: now_iso(),
        expires_at: now_iso(),
        output_pattern: None,
        line_count: None,
        settled_at: None,
        reason: None,
        result: None,
        trigger: None,
    };
    svc.store().insert_script_monitor(&monitor).await.unwrap();
    monitor.state = "expired".into();
    monitor.reason = Some("ttl-expired".into());
    monitor.settled_at = Some(now_iso());
    assert!(svc.store().settle_script_monitor(&monitor).await.unwrap());

    let _runner = svc.spawn_completion_job_runner_for_test();
    svc.publish_agent_event(
        &ws,
        &child,
        AGENT_IDLE,
        json!({ "agentId": child.0, "lastResponseSummary": "deferred summary" }),
    )
    .await;

    // Wait for the job to defer on `PendingScriptWake` and switch to
    // `origin: "pending_redelivery"` with the interim marker recorded.
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if svc.has_interim_skipped_idle(&child) {
                    if let Some(status) = svc
                        .store()
                        .job_status(COMPLETION_CHILD_JOB_KIND, &child.0)
                        .await
                        .unwrap()
                    {
                        if status.due_in > Duration::ZERO {
                            break;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("completion.child deferred on PendingScriptWake");

    // Inject a wake-write failure before clearing PendingScriptWake.
    sqlx::query(
        "CREATE TRIGGER fail_pending_retry_wake BEFORE INSERT ON agent_message BEGIN \
         SELECT RAISE(FAIL, 'simulated wake write failure'); END",
    )
    .execute(svc.store().write_pool())
    .await
    .unwrap();

    // Clear PendingScriptWake and make the deferred job due immediately.
    sqlx::query("DELETE FROM script_notification_job WHERE agent_id = ?")
        .bind(&child.0)
        .execute(svc.store().write_pool())
        .await
        .unwrap();
    assert!(!svc
        .store()
        .script_monitor_pending_for_agent(&child)
        .await
        .unwrap());
    let _ = svc
        .store()
        .age_job(COMPLETION_CHILD_JOB_KIND, &child.0, Duration::from_secs(10))
        .await
        .unwrap();
    let _ = svc.wake_job(COMPLETION_CHILD_JOB_KIND, &child.0).await;

    // Wait until the pending-redelivery attempt consumed the interim marker
    // and failed the ensuing wake write.
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if !svc.has_interim_skipped_idle(&child) {
                    if let Some(status) = svc
                        .store()
                        .job_status(COMPLETION_CHILD_JOB_KIND, &child.0)
                        .await
                        .unwrap()
                    {
                        if status.attempt >= 1 && status.last_error.is_some() {
                            break;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("pending_redelivery consumed marker and recorded retry after wake failure");

    // Clear the fault WITHOUT publishing another child event.
    sqlx::query("DROP TRIGGER fail_pending_retry_wake")
        .execute(svc.store().write_pool())
        .await
        .unwrap();

    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if parent_message_count(&svc, &parent).await == 1
                    && svc.find_watches_for_child(&child).is_empty()
                    && svc
                        .store()
                        .job_status(COMPLETION_CHILD_JOB_KIND, &child.0)
                        .await
                        .unwrap()
                        .is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("synthesized completion delivered and watch retired on retry without another event");
    svc.shutdown_settings().await;
}

/// Regression (PR #4261 follow-up review): if saving the synthesized retry
/// payload fails after `pending_redelivery` consumes the interim marker, the
/// handler restores the interim marker so the next retry still delivers and
/// retires the watch once the fault clears — without another child event.
#[intent_test_macros::daemon_test]
async fn pending_redelivery_restores_marker_when_retry_payload_save_fails() {
    let (_tmp, svc, ws) = setup().await;
    let parent = create_agent(&svc, &ws, "ParentSaveFail").await;
    let child = create_agent(&svc, &ws, "ChildSaveFail").await;
    svc.register_completion_watch_durable(
        &ws,
        &ws,
        parent.clone(),
        "ParentSaveFail".into(),
        child.clone(),
        None,
    )
    .await
    .unwrap();

    // Seed a settled script monitor so `WaitingKind::PendingScriptWake` is true.
    let mut monitor = intent_core::ScriptMonitor {
        monitor_id: "mon-save-fail".into(),
        workspace_id: ws.clone(),
        agent_id: child.clone(),
        script_id: "script-save-fail".into(),
        run_id: "run-save-fail".into(),
        script_name: "save fail fixture".into(),
        mode: intent_core::ScriptMode::Command,
        state: "active".into(),
        created_at: now_iso(),
        expires_at: now_iso(),
        output_pattern: None,
        line_count: None,
        settled_at: None,
        reason: None,
        result: None,
        trigger: None,
    };
    svc.store().insert_script_monitor(&monitor).await.unwrap();
    monitor.state = "expired".into();
    monitor.reason = Some("ttl-expired".into());
    monitor.settled_at = Some(now_iso());
    assert!(svc.store().settle_script_monitor(&monitor).await.unwrap());

    let _runner = svc.spawn_completion_job_runner_for_test();
    svc.publish_agent_event(
        &ws,
        &child,
        AGENT_IDLE,
        json!({ "agentId": child.0, "lastResponseSummary": "save-fail summary" }),
    )
    .await;

    // Wait for the job to defer on `PendingScriptWake` (`origin: "pending_redelivery"`).
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if svc.has_interim_skipped_idle(&child) {
                    if let Some(status) = svc
                        .store()
                        .job_status(COMPLETION_CHILD_JOB_KIND, &child.0)
                        .await
                        .unwrap()
                    {
                        if status.due_in > Duration::ZERO {
                            break;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("completion.child deferred on PendingScriptWake");

    // Inject BOTH a wake-write failure AND a retry-payload UPDATE failure.
    sqlx::query(
        "CREATE TRIGGER fail_save_fail_wake BEFORE INSERT ON agent_message BEGIN \
         SELECT RAISE(FAIL, 'simulated wake write failure'); END",
    )
    .execute(svc.store().write_pool())
    .await
    .unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_retry_payload_save BEFORE UPDATE OF payload ON job \
         WHEN NEW.kind = 'completion.child' AND NEW.payload LIKE '%\"origin\":\"live\"%' \
         BEGIN SELECT RAISE(FAIL, 'simulated retry payload save failure'); END",
    )
    .execute(svc.store().write_pool())
    .await
    .unwrap();

    // Clear PendingScriptWake and run the deferred job immediately.
    sqlx::query("DELETE FROM script_notification_job WHERE agent_id = ?")
        .bind(&child.0)
        .execute(svc.store().write_pool())
        .await
        .unwrap();
    let _ = svc
        .store()
        .age_job(COMPLETION_CHILD_JOB_KIND, &child.0, Duration::from_secs(10))
        .await
        .unwrap();
    let _ = svc.wake_job(COMPLETION_CHILD_JOB_KIND, &child.0).await;

    // Wait for the attempt to fail on retry-payload save AND restore the interim marker.
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if let Some(status) = svc
                    .store()
                    .job_status(COMPLETION_CHILD_JOB_KIND, &child.0)
                    .await
                    .unwrap()
                {
                    if status.attempt >= 1
                        && status
                            .last_error
                            .as_deref()
                            .is_some_and(|e| e.contains("retry payload save failed"))
                        && svc.has_interim_skipped_idle(&child)
                    {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("retry payload save failure restored interim marker and recorded retry");

    // Clear both faults WITHOUT publishing another child event.
    sqlx::query("DROP TRIGGER fail_retry_payload_save")
        .execute(svc.store().write_pool())
        .await
        .unwrap();
    sqlx::query("DROP TRIGGER fail_save_fail_wake")
        .execute(svc.store().write_pool())
        .await
        .unwrap();

    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if parent_message_count(&svc, &parent).await == 1
                    && svc.find_watches_for_child(&child).is_empty()
                    && svc
                        .store()
                        .job_status(COMPLETION_CHILD_JOB_KIND, &child.0)
                        .await
                        .unwrap()
                        .is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("restored marker delivered completion and retired watch without another event");
    svc.shutdown_settings().await;
}

/// Regression (PR #4261 follow-up review): a wake-only update
/// (`wake_job`/`ensure_completion_child_pending_job` setting `wake_due_at`
/// while keeping `origin: "pending_redelivery"`) must not block persisting the
/// synthesized retry payload after marker consumption.
#[intent_test_macros::daemon_test]
async fn pending_redelivery_persists_retry_payload_despite_concurrent_wake() {
    let (_tmp, svc, ws) = setup().await;
    let park = crate::CompletionClassifyPark::new("concurrent-wake");
    let svc = svc.with_completion_claim_park_for_test(park.clone());
    let parent = create_agent(&svc, &ws, "ParentConcWake").await;
    let child = create_agent(&svc, &ws, "ChildConcWake").await;
    svc.register_completion_watch_durable(
        &ws,
        &ws,
        parent.clone(),
        "ParentConcWake".into(),
        child.clone(),
        None,
    )
    .await
    .unwrap();

    // Seed a pending-redelivery job row with the interim marker already armed.
    svc.mark_interim_skipped_idle(&child, None);
    svc.store()
        .ensure_completion_child_pending_job(&child.0, Duration::ZERO)
        .await
        .unwrap();

    // Inject a wake-write failure so the parked attempt fails after consuming the marker.
    sqlx::query(
        "CREATE TRIGGER fail_conc_wake BEFORE INSERT ON agent_message BEGIN \
         SELECT RAISE(FAIL, 'simulated wake write failure'); END",
    )
    .execute(svc.store().write_pool())
    .await
    .unwrap();

    let _runner = svc.spawn_completion_job_runner_for_test();
    park.wait_reached().await;

    // While the `pending_redelivery` job is mid-run (marker already consumed),
    // simulate a concurrent wake-only update setting `wake_due_at`.
    svc.store()
        .ensure_completion_child_pending_job(&child.0, Duration::ZERO)
        .await
        .unwrap();
    assert!(!svc.has_interim_skipped_idle(&child));

    // Drop the wake-write fault after the first attempt fails.
    park.open();
    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if let Some(status) = svc
                    .store()
                    .job_status(COMPLETION_CHILD_JOB_KIND, &child.0)
                    .await
                    .unwrap()
                {
                    if status.attempt >= 1 && status.last_error.is_some() {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("first attempt failed and persisted synthesized retry payload");

    sqlx::query("DROP TRIGGER fail_conc_wake")
        .execute(svc.store().write_pool())
        .await
        .unwrap();

    timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if parent_message_count(&svc, &parent).await == 1
                    && svc.find_watches_for_child(&child).is_empty()
                    && svc
                        .store()
                        .job_status(COMPLETION_CHILD_JOB_KIND, &child.0)
                        .await
                        .unwrap()
                        .is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("synthesized payload survived concurrent wake and delivered without another event");
    svc.shutdown_settings().await;
}

/// Design §8: a runner that does not host runtimes refuses `RuntimeHost`
/// completion kinds and leaves their rows untouched.
#[intent_test_macros::daemon_test]
async fn non_host_runner_takes_no_completion_jobs() {
    let (_tmp, svc, _ws) = setup().await;
    svc.store()
        .ensure_keyed_job(
            COMPLETION_CHILD_JOB_KIND,
            "child-1",
            Duration::ZERO,
            None,
            Some(r#"{"origin":"live"}"#),
        )
        .await
        .unwrap();
    svc.store()
        .ensure_completion_group_job("group-1", Duration::ZERO, false)
        .await
        .unwrap();

    let non_host = svc.clone().with_runtime_host(false);
    let limits = JobLimits {
        poll_min: Duration::from_millis(20),
        poll_max: Duration::from_millis(50),
        ..JobLimits::default()
    };
    if let Some(runner) = non_host.spawn_job_runner(completion_job_handlers(), limits) {
        tokio::time::sleep(Duration::from_millis(120)).await;
        non_host.shutdown_settings().await;
        let _ = runner.await;
    }
    let child_row = svc
        .store()
        .job_status(COMPLETION_CHILD_JOB_KIND, "child-1")
        .await
        .unwrap()
        .expect("completion.child row left untouched by non-host runner");
    assert_eq!(child_row.attempt, 0);
    let group_row = svc
        .store()
        .job_status(COMPLETION_GROUP_JOB_KIND, "group-1")
        .await
        .unwrap()
        .expect("completion.group row left untouched by non-host runner");
    assert_eq!(group_row.attempt, 0);
}

/// Regression (PR #4335 review): when `try_fire_group_inner` loses the
/// `delegation-group` delivery claim (`Ok(None)`) for a live caller
/// (`from_job = false`), it releases the in-memory `delivered` flag before
/// awaiting `enqueue_completion_group_job`. Its `GroupDeliveryGuard` must be
/// disarmed before that `.await` so a second caller that claims the group
/// while the enqueue is suspended does not have its `delivered` flag cleared
/// when the first call returns or is cancelled.
#[tokio::test]
async fn try_fire_group_contended_enqueue_does_not_clobber_later_owner_flag() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    let (_tmp, svc, ws) = setup().await;
    let parent = create_agent(&svc, &ws, "ParentGroupContend").await;
    let child = create_agent(&svc, &ws, "ChildGroupContend").await;
    let group_id = "grp-contend-guard".to_owned();
    let now = now_iso();
    svc.store()
        .upsert_delegation_group(&intent_store::PersistedDelegationGroup {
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
    svc.prepare_startup_completion_recovery().await;

    // Hold the delegation-group lease from another claimant so
    // `try_fire_group_inner` deterministically enters the `Ok(None)` arm.
    let holder = svc
        .store()
        .claim_delegation_group_as(&group_id, Duration::from_secs(60), "other-holder")
        .await
        .unwrap()
        .expect("pre-claim delegation-group lease");

    // Case 1: first caller finishes returning after the enqueue await resumes.
    let write_conn = svc.store().write_pool().acquire().await.unwrap();
    let mut first_return = Box::pin(svc.try_fire_group_inner(&group_id, false));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        matches!(first_return.as_mut().poll(&mut cx), Poll::Pending),
        "first caller should suspend inside enqueue_completion_group_job while write_pool is held"
    );
    // Second caller claims the group once the first released its flag.
    assert!(
        svc.take_group_if_ready(&group_id).is_some(),
        "second caller should claim group after first called release_group_delivery"
    );
    assert!(
        svc.take_group_if_ready(&group_id).is_none(),
        "second caller now owns the in-memory delivered flag"
    );
    drop(write_conn);
    let outcome = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        first_return,
    )
    .await
    .expect("first caller completes after write_pool released");
    assert_eq!(outcome, super::GroupFireOutcome::ClaimContended);
    assert!(
        svc.take_group_if_ready(&group_id).is_none(),
        "returning from contended try_fire_group_inner must not clear second caller's delivered flag"
    );

    // Case 2: first caller is cancelled (dropped) while parked on enqueue.
    svc.release_group_delivery(&group_id);
    let write_conn = svc.store().write_pool().acquire().await.unwrap();
    let mut first_cancel = Box::pin(svc.try_fire_group_inner(&group_id, false));
    assert!(
        matches!(first_cancel.as_mut().poll(&mut cx), Poll::Pending),
        "first caller should suspend inside enqueue_completion_group_job while write_pool is held"
    );
    assert!(
        svc.take_group_if_ready(&group_id).is_some(),
        "second caller should claim group before first is cancelled"
    );
    drop(first_cancel);
    drop(write_conn);
    assert!(
        svc.take_group_if_ready(&group_id).is_none(),
        "cancelling contended try_fire_group_inner during enqueue must not clear second caller's delivered flag"
    );

    holder.release(svc.store()).await;
    svc.shutdown_settings().await;
}

fn collect_non_test_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if path.is_dir() {
            if name == "tests" || name == "target" {
                continue;
            }
            collect_non_test_rs_files(&path, out);
        } else if name.ends_with(".rs")
            && !name.ends_with("_tests.rs")
            && !name.starts_with("tests_")
            && name != "tests.rs"
        {
            out.push(path);
        }
    }
}

fn production_code_before_cfg_test(src: &str) -> &str {
    // Strip inline `#[cfg(test)] mod tests` tails so unit tests in the same
    // file don't trigger production-code lints.
    src.split("\n#[cfg(test)]").next().unwrap_or(src)
}

/// Design §10 gone guards: deleted completion delivery loop, retry maps,
/// reconcile task, and direct publishes of the four completion event types
/// outside the two choke points (`publish_agent_event`,
/// `publish_agent_mutation_event`).
#[test]
fn gone_guards_and_publish_choke_points() {
    let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("workspace root");
    let crates_dir = workspace_root.join("crates");
    let mut files = Vec::new();
    for entry in std::fs::read_dir(&crates_dir)
        .expect("read crates")
        .flatten()
    {
        let src_dir = entry.path().join("src");
        if src_dir.is_dir() {
            collect_non_test_rs_files(&src_dir, &mut files);
        }
    }

    let forbidden = [
        "spawn_completion_delivery_loop",
        "completion_delivery_retries",
        "pending_completion_retries",
        "completion_group_delivery_retries",
        "reconcile_startup_completions",
        "fn reconcile_completions",
        "spawn_idle_pr_refresh_loop",
        "spawn_auto_commit_loop",
        "pr_monitor_queued_wakes",
    ];

    let mut violations = Vec::new();
    for path in &files {
        let rel = path
            .strip_prefix(workspace_root)
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/");
        let content = std::fs::read_to_string(path).expect("read source");
        let prod = production_code_before_cfg_test(&content);

        for sym in forbidden {
            if prod.contains(sym) {
                violations.push(format!("{rel}: forbidden deleted symbol `{sym}`"));
            }
        }

        // Publish choke-point check: outside `agent_session.rs`
        // (`publish_agent_event`) and `agent_ops.rs`
        // (`publish_agent_mutation_event`), no production code may pass any of
        // the four completion event types directly to `publish_event(` or
        // `.publish(`.
        let allowed_choke_file = rel == "crates/intent-services/src/agent_session.rs"
            || rel == "crates/intent-services/src/agent_ops.rs";
        if !allowed_choke_file {
            let lines: Vec<&str> = prod.lines().collect();
            for (idx, line) in lines.iter().enumerate() {
                if !(line.contains("publish_event(") || line.contains(".publish(")) {
                    continue;
                }
                let end = (idx + 12).min(lines.len());
                let window = lines[idx..end].join("\n");
                for ev in [
                    "AGENT_IDLE",
                    "AGENT_FAILED",
                    "AGENT_DELETED",
                    "AGENT_RETIRED",
                    "\"agent:idle\"",
                    "\"agent:failed\"",
                    "\"agent:deleted\"",
                    "\"agent:retired\"",
                ] {
                    if window.contains(ev) {
                        violations.push(format!(
                            "{rel}:{}: direct publish of {ev} outside publish_agent_event / publish_agent_mutation_event",
                            idx + 1
                        ));
                    }
                }
            }
        }
    }

    assert!(
        violations.is_empty(),
        "slice 4a gone-guard / publish-choke-point violations:\n{}",
        violations.join("\n")
    );
}
