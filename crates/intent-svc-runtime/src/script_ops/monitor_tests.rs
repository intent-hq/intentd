use crate::runtime::RuntimeStateExt;
use crate::script_monitor::ScriptMonitorExt;
// Terminal decisions are observed through their post-commit lifecycle event in tests,
// never through a retained monitor row or a new production history API.
async fn monitor_snapshot(
    store: &Store,
    ws: &WorkspaceId,
    id: &str,
) -> Result<intent_core::ScriptMonitor> {
    if let Ok(row) = store.script_monitor(ws, id).await {
        return Ok(row);
    }
    let events = store
        .query_events(&EventQuery {
            workspace_id: Some(ws.clone()),
            event_type_prefix: Some("scriptMonitor:".into()),
            limit: Some(10000),
            ..Default::default()
        })
        .await?;
    events
        .into_iter()
        .filter_map(|e| {
            serde_json::from_value::<intent_core::ScriptMonitor>(e.data["monitor"].clone()).ok()
        })
        .find(|row| row.monitor_id == id && row.state != "active")
        .ok_or_else(|| Error::InvalidParams("no terminal event".into()))
}

async fn monitor_owner(h: &Harness, name: &str) -> intent_core::AgentId {
    let value = h
        .services
        .agent_create(
            h.ws.clone(),
            Some(name.into()),
            Some("sonnet4.5".into()),
            None,
            None,
            None,
            intent_core::AgentCreateExtra {
                provider: Some("auggie".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    intent_core::AgentId::from(value["agent"]["id"].as_str().unwrap())
}

// Use the real process owner and finalizer, but drive maintenance explicitly.
// Drain both one-shot finalizers before releasing the write fault so a late
// original attempt cannot accidentally make the retry regression pass.
async fn monitor_failed_settlement() -> (Harness, ScriptManager, intent_core::ScriptMonitor) {
    let h = harness().await;
    let owner = monitor_owner(&h, "retry owner").await;
    let id = create_simple(&h, "failed settlement", "exit 7", ScriptMode::Command).await;
    let mut mgr = h.services.script_manager();
    mgr.owner_services = None;
    mgr.tasks = Arc::default();
    sqlx::query("CREATE TRIGGER refuse_result BEFORE UPDATE OF latest_run_result ON script WHEN NEW.latest_run_result IS NOT NULL BEGIN SELECT RAISE(FAIL,'injected'); END")
        .execute(h.services.store().write_pool()).await.unwrap();
    assert_eq!(
        mgr.run(&h.ws, &id, None, Some(5)).await.unwrap()["exitCode"],
        7
    );
    tokio::time::timeout(LIVENESS, mgr.tasks.drain_finite_for_test())
        .await
        .unwrap();
    mgr.tasks = Arc::default();
    let watch = mgr
        .monitor(&h.ws, &owner, &id, json!({"ttlMs":60000}))
        .await
        .unwrap();
    let row: intent_core::ScriptMonitor = serde_json::from_value(watch["monitor"].clone()).unwrap();
    assert_eq!(row.state, "active");
    assert!(h
        .services
        .store()
        .latest_script_run(&h.ws, &id)
        .await
        .unwrap()
        .unwrap()
        .1
        .is_none());
    sqlx::query("DROP TRIGGER refuse_result")
        .execute(h.services.store().write_pool())
        .await
        .unwrap();
    (h, mgr, row)
}

#[intent_test_macros::daemon_test]
async fn monitor_retries_pending_result_after_write_and_pre_settlement_failure() {
    let (h, mgr, row) = monitor_failed_settlement().await;
    // A corrupt deadline makes pre-settlement reconciliation fail before the
    // script UPDATE. Neither that failure nor repeated maintenance may discard
    // the observed result. Repair the isolated fault and retry the same run.
    sqlx::query(
        "UPDATE script_monitor SET row_json=json_set(row_json,'$.expiresAt','invalid') WHERE id=?",
    )
    .bind(&row.monitor_id)
    .execute(h.services.store().write_pool())
    .await
    .unwrap();
    assert!(mgr.reconcile_monitor(&h.ws, &row.monitor_id).await.is_err());
    assert!(mgr
        .scripts
        .lock()
        .unwrap()
        .get(&(h.ws.clone(), row.script_id.clone()))
        .unwrap()
        .pending_result
        .is_some());
    assert!(h
        .services
        .store()
        .latest_script_run(&h.ws, &row.script_id)
        .await
        .unwrap()
        .unwrap()
        .1
        .is_none());
    sqlx::query("UPDATE script_monitor SET row_json=? WHERE id=?")
        .bind(serde_json::to_string(&row).unwrap())
        .bind(&row.monitor_id)
        .execute(h.services.store().write_pool())
        .await
        .unwrap();
    for _ in 0..3 {
        mgr.reconcile_monitor(&h.ws, &row.monitor_id).await.unwrap();
    }
    let completed = monitor_snapshot(h.services.store(), &h.ws, &row.monitor_id)
        .await
        .unwrap();
    assert_eq!(completed.state, "completed");
    assert_eq!(completed.run_id, row.run_id);
    assert_eq!(completed.result.unwrap().exit_code, Some(7));
    assert!(mgr
        .scripts
        .lock()
        .unwrap()
        .get(&(h.ws.clone(), row.script_id))
        .unwrap()
        .pending_result
        .is_none());
}

#[intent_test_macros::daemon_test]
async fn monitor_pending_retry_preserves_ttl_and_cleanup() {
    for scenario in ["ttl", "cancel", "retired", "deleted", "archived"] {
        let (h, mut mgr, row) = monitor_failed_settlement().await;
        match scenario {
            "ttl" => {
                let deadline = chrono::DateTime::parse_from_rfc3339(&row.expires_at)
                    .unwrap()
                    .timestamp_millis();
                mgr.parks.monitor_clock =
                    Some(Arc::new(std::sync::atomic::AtomicI64::new(deadline)));
            }
            "cancel" => {
                mgr.cancel_monitor(&h.ws, &row.monitor_id, None, false)
                    .await
                    .unwrap();
            }
            "retired" => {
                h.services
                    .store()
                    .set_agent_session_retired_at(
                        &h.ws,
                        &row.agent_id,
                        Some(&now_iso()),
                        &now_iso(),
                    )
                    .await
                    .unwrap();
            }
            "deleted" => {
                h.services
                    .store()
                    .delete_agent_session(&h.ws, &row.agent_id)
                    .await
                    .unwrap();
            }
            "archived" => {
                sqlx::query("UPDATE workspace SET archived=1 WHERE id=?")
                    .bind(h.ws.as_str())
                    .execute(h.services.store().write_pool())
                    .await
                    .unwrap();
            }
            _ => unreachable!(),
        }
        mgr.reconcile_monitor(&h.ws, &row.monitor_id).await.unwrap();
        if matches!(scenario, "retired" | "deleted" | "archived") {
            assert!(h
                .services
                .store()
                .script_monitor(&h.ws, &row.monitor_id)
                .await
                .is_err());
            assert!(!h
                .services
                .store()
                .script_monitor_wake_allowed(&row.monitor_id)
                .await
                .unwrap());
            continue;
        }
        let terminal = monitor_snapshot(h.services.store(), &h.ws, &row.monitor_id)
            .await
            .unwrap();
        assert_eq!(
            terminal.state,
            if scenario == "ttl" {
                "expired"
            } else {
                "cancelled"
            },
            "{scenario}"
        );
        assert!(terminal.result.is_none(), "{scenario}");
        mgr.reconcile_monitor(&h.ws, &row.monitor_id).await.unwrap();
        assert_eq!(
            monitor_snapshot(h.services.store(), &h.ws, &row.monitor_id)
                .await
                .unwrap(),
            terminal
        );
        if scenario != "ttl" {
            assert!(
                !h.services
                    .store()
                    .script_monitor_wake_pending(&row.monitor_id)
                    .await
                    .unwrap(),
                "{scenario}"
            );
        }
    }
}

#[intent_test_macros::daemon_test]
async fn monitor_pending_retry_does_not_settle_replacement_or_wait_for_definition() {
    let (h, mgr, row) = monitor_failed_settlement().await;
    let definition = mgr.locks.definition_lock(&row.script_id);
    let guard = definition.lock().await;
    // Busy definition operations cannot stall the global maintenance sweep.
    tokio::time::timeout(LIVENESS, mgr.reconcile_monitor(&h.ws, &row.monitor_id))
        .await
        .unwrap()
        .unwrap();
    drop(guard);
    h.services
        .store()
        .admit_script_run(&h.ws, &row.script_id, "replacement")
        .await
        .unwrap();
    {
        let mut scripts = mgr.scripts.lock().unwrap();
        let managed = scripts
            .get_mut(&(h.ws.clone(), row.script_id.clone()))
            .unwrap();
        managed.generation += 1;
        managed.run_generation = Some(managed.generation);
        managed.run_id = Some("replacement".into());
        managed.pending_result.as_mut().unwrap().run_id = Some("replacement".into());
    }
    mgr.reconcile_monitor(&h.ws, &row.monitor_id).await.unwrap();
    let latest = h
        .services
        .store()
        .latest_script_run(&h.ws, &row.script_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.0, "replacement");
    assert!(
        latest.1.is_none(),
        "an old monitor must not finalize a different run"
    );
    assert_eq!(
        monitor_snapshot(h.services.store(), &h.ws, &row.monitor_id)
            .await
            .unwrap()
            .state,
        "active"
    );
}

#[intent_test_macros::daemon_test]
async fn monitor_reconciles_durable_result_without_notification_and_after_restart() {
    for restart in [false, true] {
        let (h, mut mgr, row) = monitor_failed_settlement().await;
        let result = mgr
            .scripts
            .lock()
            .unwrap()
            .get(&(h.ws.clone(), row.script_id.clone()))
            .unwrap()
            .pending_result
            .clone()
            .unwrap();
        // Persist directly: no completion event or finalizer notification.
        h.services
            .store()
            .settle_script_run(&h.ws, &row.script_id, &row.run_id, &result, false)
            .await
            .unwrap();
        if restart {
            mgr.locks = ScriptLocks::default();
            mgr.scripts = Arc::default();
            mgr.recover_monitors().await.unwrap();
        }
        mgr.reconcile_monitor(&h.ws, &row.monitor_id).await.unwrap();
        let terminal = monitor_snapshot(h.services.store(), &h.ws, &row.monitor_id)
            .await
            .unwrap();
        assert_eq!(terminal.state, "completed");
        assert_eq!(terminal.result.unwrap().exit_code, Some(7));
        assert_eq!(terminal.run_id, row.run_id);
    }
}

async fn monitor_row(h: &Harness, id: &str, state: &str) -> intent_core::ScriptMonitor {
    tokio::time::timeout(LIVENESS, async {
        loop {
            if let Ok(row) = monitor_snapshot(h.services.store(), &h.ws, id).await {
                if row.state == state {
                    return row;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("monitor terminal deadline")
}

#[intent_test_macros::daemon_test]
async fn monitor_terminal_wait_tolerates_settlement_publication_gap() {
    let h = harness().await;
    let owner = monitor_owner(&h, "owner").await;
    let id = create_simple(&h, "publication gap", "true", ScriptMode::Command).await;
    h.services
        .store()
        .admit_script_run(&h.ws, &id, "publication-gap-run")
        .await
        .unwrap();
    let mut mgr = h.services.script_manager();
    // Drive the two production settlement/publication phases explicitly, with
    // no maintenance task able to close the gap before it is observed.
    mgr.owner_services = None;
    let registered = mgr
        .monitor(&h.ws, &owner, &id, json!({"ttlMs":60000}))
        .await
        .unwrap();
    let mut terminal: intent_core::ScriptMonitor =
        serde_json::from_value(registered["monitor"].clone()).unwrap();
    terminal.state = "completed".into();
    terminal.settled_at = Some(now_iso());
    terminal.result = Some(intent_core::ScriptLastRun {
        run_id: Some(terminal.run_id.clone()),
        outcome: intent_core::ScriptRunOutcome::Failed,
        exit_code: Some(-1),
        started_at: None,
        stopped_at: now_iso(),
        error: Some("spawn failed before start".into()),
        started_by: None,
        exit_reason: None,
    });
    assert!(h
        .services
        .store()
        .settle_script_monitor(&terminal)
        .await
        .unwrap());
    assert!(matches!(
        h.services
            .store()
            .script_monitor(&h.ws, &terminal.monitor_id)
            .await,
        Err(Error::InvalidParams(message)) if message == "unknown monitor ID"
    ));
    assert!(matches!(
        monitor_snapshot(h.services.store(), &h.ws, &terminal.monitor_id).await,
        Err(Error::InvalidParams(message)) if message == "no terminal event"
    ));
    let (observed, ()) = tokio::join!(monitor_row(&h, &terminal.monitor_id, "completed"), async {
        // The waiter may be reading while neither row nor event exists.
        // Publication, rather than a fixed delay, ends that valid gap.
        h.bus
            .publish(&script_event(
                &h.ws,
                "scriptMonitor:completed",
                json!({"monitor": terminal}),
            ))
            .await
            .unwrap();
    });
    assert_eq!(observed, terminal);
    assert!(h
        .services
        .store()
        .script_monitors(&h.ws, None)
        .await
        .unwrap()
        .is_empty());
}

#[intent_test_macros::daemon_test]
async fn monitor_registration_owner_retry_cancel_and_run_token_are_atomic() {
    let h = harness().await;
    let owner = monitor_owner(&h, "owner").await;
    let other = monitor_owner(&h, "other").await;
    let id = create_simple(&h, "blocked", "read value", ScriptMode::Command).await;
    let start = h
        .services
        .script_start(h.ws.clone(), id.clone())
        .await
        .unwrap();
    let (a, b) = tokio::join!(
        h.services.script_monitor(
            h.ws.clone(),
            owner.clone(),
            id.clone(),
            json!({"ttlMs":60000})
        ),
        h.services.script_monitor(
            h.ws.clone(),
            other.clone(),
            id.clone(),
            json!({"ttlMs":60000})
        )
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_ne!(a["ok"], b["ok"]);
    let winner = if a["ok"] == true { a } else { b };
    let owner = intent_core::AgentId::from(winner["monitor"]["agentId"].as_str().unwrap());
    let mid = winner["monitor"]["monitorId"].as_str().unwrap().to_owned();
    assert_eq!(winner["monitor"]["runId"], start["runId"]);
    assert_eq!(
        h.services
            .script_monitor(
                h.ws.clone(),
                owner.clone(),
                id.clone(),
                json!({"ttlMs":1,"lineCount":2})
            )
            .await
            .unwrap(),
        winner
    );
    assert!(h
        .services
        .script_monitor(
            h.ws.clone(),
            owner.clone(),
            id.clone(),
            json!({"ttlMs":null})
        )
        .await
        .is_err());
    assert_eq!(
        h.services
            .active_script_monitors_for_agent(&owner)
            .await
            .len(),
        1
    );
    let stopped = h
        .services
        .script_monitor_cancel(h.ws.clone(), mid.clone(), None, true)
        .await
        .unwrap();
    assert_eq!(stopped["runStopped"], true);
    assert_eq!(stopped["monitorId"], mid);
    assert_eq!(
        monitor_row(&h, &mid, "completed")
            .await
            .result
            .unwrap()
            .outcome,
        intent_core::ScriptRunOutcome::Cancelled
    );
    assert!(h
        .services
        .active_script_monitors_for_agent(&owner)
        .await
        .is_empty());
    let next = h
        .services
        .script_start(h.ws.clone(), id.clone())
        .await
        .unwrap();
    assert_ne!(next["runId"], start["runId"]);
    assert!(h
        .services
        .script_monitor_cancel(h.ws.clone(), mid, None, true)
        .await
        .is_err());
    h.services.script_stop(h.ws.clone(), id).await.unwrap();
}

#[intent_test_macros::daemon_test]
async fn monitor_fast_completion_retries_have_one_durable_message() {
    let h = harness().await;
    let owner = monitor_owner(&h, "owner").await;
    let id = one_off(&h, "printf hidden-output").await;
    h.services
        .script_start(h.ws.clone(), id.clone())
        .await
        .unwrap();
    let final_run = retired(&h, &id).await;
    assert!(final_run.last_run.unwrap().run_id.is_some());
    // Terminal registration must survive explicit PTY/output eviction.
    h.services.script_manager().pty.kill_all().await;
    let first = h
        .services
        .script_monitor(
            h.ws.clone(),
            owner.clone(),
            id.clone(),
            json!({"ttlMs":60000}),
        )
        .await
        .unwrap();
    assert_eq!(first["ok"], false);
    assert_eq!(first["reason"], "run-finished");
    assert!(first.get("monitor").is_none());
    assert!(!first.to_string().contains("hidden-output"));
    assert_eq!(
        h.services
            .script_monitor(h.ws.clone(), owner, id, json!({"ttlMs":100}))
            .await
            .unwrap(),
        first
    );
    assert!(h
        .services
        .store()
        .script_monitors(&h.ws, None)
        .await
        .unwrap()
        .is_empty());
    assert!(h
        .services
        .store()
        .script_notification_jobs()
        .await
        .unwrap()
        .is_empty());
}

#[intent_test_macros::daemon_test]
async fn monitor_output_fresh_window_regex_priority_rearm_and_eof() {
    let h = harness().await;
    let owner = monitor_owner(&h, "owner").await;
    let id = create_simple(&h, "controlled", "read value", ScriptMode::Command).await;
    h.services
        .script_start(h.ws.clone(), id.clone())
        .await
        .unwrap();
    let mgr = h.services.script_manager();
    let pty = tokio::time::timeout(LIVENESS, async {
        loop {
            let pty = mgr
                .scripts
                .lock()
                .unwrap()
                .get(&(h.ws.clone(), id.clone()))
                .and_then(|m| m.pty_id);
            if let Some(p) = pty {
                break p;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let value = h
        .services
        .script_monitor(
            h.ws.clone(),
            owner.clone(),
            id.clone(),
            json!({"ttlMs":60000,"outputPattern":"^ready$","lineCount":1}),
        )
        .await
        .unwrap();
    let mid = value["monitor"]["monitorId"].as_str().unwrap();
    mgr.monitor_output(
        &h.ws,
        &id,
        pty,
        Some(&intent_pty::OutputChunk {
            bytes: b"rea".to_vec(),
            start_offset: 0,
            end_offset: 3,
        }),
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        monitor_snapshot(h.services.store(), &h.ws, mid)
            .await
            .unwrap()
            .state,
        "active"
    );
    mgr.monitor_output(
        &h.ws,
        &id,
        pty,
        Some(&intent_pty::OutputChunk {
            bytes: b"dy\r\n".to_vec(),
            start_offset: 3,
            end_offset: 7,
        }),
        false,
    )
    .await
    .unwrap();
    let row = monitor_row(&h, mid, "triggered").await;
    assert_eq!(row.reason.as_deref(), Some("output-match"));
    assert_eq!(row.trigger.unwrap().matched_line.as_deref(), Some("ready"));
    let next = h
        .services
        .script_monitor(
            h.ws.clone(),
            owner,
            id.clone(),
            json!({"ttlMs":60000,"lineCount":1}),
        )
        .await
        .unwrap();
    assert_ne!(next["monitor"]["monitorId"], value["monitor"]["monitorId"]);
    mgr.monitor_output(
        &h.ws,
        &id,
        pty,
        Some(&intent_pty::OutputChunk {
            bytes: b"tail".to_vec(),
            start_offset: 0,
            end_offset: 4,
        }),
        false,
    )
    .await
    .unwrap();
    mgr.monitor_output(&h.ws, &id, pty, None, true)
        .await
        .unwrap();
    let row = monitor_row(
        &h,
        next["monitor"]["monitorId"].as_str().unwrap(),
        "triggered",
    )
    .await;
    assert_eq!(row.reason.as_deref(), Some("line-count"));
    assert_eq!(row.trigger.unwrap().observed_line_count, 1);
    h.services.script_stop(h.ws.clone(), id).await.unwrap();
}

#[intent_test_macros::daemon_test]
async fn monitor_cleanup_suppresses_pending_outbox_and_never_revives() {
    let h = harness().await;
    let owner = monitor_owner(&h, "owner").await;
    let id = create_simple(&h, "controlled", "read value", ScriptMode::Command).await;
    h.services
        .script_start(h.ws.clone(), id.clone())
        .await
        .unwrap();
    let value = h
        .services
        .script_monitor(
            h.ws.clone(),
            owner.clone(),
            id.clone(),
            json!({"ttlMs":60000}),
        )
        .await
        .unwrap();
    let mid = value["monitor"]["monitorId"].as_str().unwrap();
    h.services
        .cancel_script_monitors(&h.ws, Some(&owner), "owner-retired")
        .await
        .unwrap();
    let row = monitor_snapshot(h.services.store(), &h.ws, mid)
        .await
        .unwrap();
    assert_eq!(row.state, "cancelled");
    h.services.script_stop(h.ws.clone(), id).await.unwrap();
    h.services.dispatch_script_monitor(&row).await;
    h.services
        .script_manager()
        .recover_monitors()
        .await
        .unwrap();
    assert!(h
        .services
        .store()
        .get_agent_message_by_id_with_pruned(&owner, &format!("script-monitor:{mid}"))
        .await
        .unwrap()
        .is_none());
    assert!(h
        .services
        .active_script_monitors_for_agent(&owner)
        .await
        .is_empty());
}

#[intent_test_macros::daemon_test]
async fn monitor_exact_deadline_beats_new_cancel_without_stopping_run() {
    let h = harness().await;
    let owner = monitor_owner(&h, "owner").await;
    let id = create_simple(&h, "controlled", "read value", ScriptMode::Command).await;
    h.services
        .script_start(h.ws.clone(), id.clone())
        .await
        .unwrap();
    let now = chrono::Utc::now().timestamp_millis() + 60000;
    let clock = Arc::new(std::sync::atomic::AtomicI64::new(now));
    let mut mgr = h.services.script_manager();
    mgr.parks.monitor_clock = Some(clock.clone());
    let row = mgr
        .monitor(&h.ws, &owner, &id, json!({"ttlMs":1000}))
        .await
        .unwrap()["monitor"]
        .clone();
    clock.store(now + 1000, Ordering::SeqCst);
    let result = mgr
        .cancel_monitor(&h.ws, row["monitorId"].as_str().unwrap(), None, true)
        .await
        .unwrap();
    assert_eq!(
        monitor_row(&h, row["monitorId"].as_str().unwrap(), "expired")
            .await
            .state,
        "expired"
    );
    assert_eq!(result["runStopped"], false);
    assert!(mgr.is_live(&h.ws, &id).unwrap());
    h.services.script_stop(h.ws.clone(), id).await.unwrap();
}

#[intent_test_macros::daemon_test]
async fn monitor_cancel_before_spawn_reserves_outcome_against_deadline() {
    let h = harness().await;
    let owner = monitor_owner(&h, "owner").await;
    let id = create_simple(&h, "controlled", "read value", ScriptMode::Command).await;
    let now = chrono::Utc::now().timestamp_millis() + 60000;
    let clock = Arc::new(std::sync::atomic::AtomicI64::new(now));
    let park = script_park("before spawn");
    let mut mgr = h.services.script_manager();
    mgr.parks.before_spawn = Some(park.clone());
    mgr.parks.monitor_clock = Some(clock.clone());
    mgr.start(&h.ws, &id).await.unwrap();
    park.wait_reached().await;
    let row = mgr
        .monitor(&h.ws, &owner, &id, json!({"ttlMs":1000}))
        .await
        .unwrap()["monitor"]
        .clone();
    let mid = row["monitorId"].as_str().unwrap().to_owned();
    let stop_mgr = mgr.clone();
    let ws = h.ws.clone();
    let stop_mid = mid.clone();
    let stopped =
        tokio::spawn(async move { stop_mgr.cancel_monitor(&ws, &stop_mid, None, true).await });
    tokio::time::timeout(LIVENESS, async {
        loop {
            if h.services
                .store()
                .pending_script_monitors()
                .await
                .unwrap()
                .iter()
                .any(|(row, reserved)| row.monitor_id == mid && *reserved)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    clock.store(now + 1000, Ordering::SeqCst);
    mgr.reconcile_monitor(&h.ws, &mid).await.unwrap();
    assert_eq!(
        monitor_snapshot(h.services.store(), &h.ws, &mid)
            .await
            .unwrap()
            .state,
        "active"
    );
    park.release();
    let result = tokio::time::timeout(LIVENESS, stopped)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(result["runStopped"], true);
    assert!(result.get("monitor").is_none());
    let snapshot = serde_json::to_value(
        monitor_row(&h, result["monitorId"].as_str().unwrap(), "completed").await,
    )
    .unwrap();
    assert_eq!(snapshot["result"]["outcome"], "cancelled");
    assert!(snapshot["result"].get("startedAt").is_none());
    assert!(snapshot["result"].get("exitCode").is_none());
}

#[intent_test_macros::daemon_test]
async fn monitor_restart_cancel_before_spawn_does_not_reuse_predecessor_timing() {
    let h = harness().await;
    let owner = monitor_owner(&h, "owner").await;
    let id = create_simple(&h, "controlled", "read value", ScriptMode::Command).await;
    let mut sub = subscribe(&h);
    let prior = h
        .services
        .script_start(h.ws.clone(), id.clone())
        .await
        .unwrap();
    await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
    let old = h
        .services
        .script_status(h.ws.clone(), id.clone())
        .await
        .unwrap();
    assert!(old["startedAt"].is_string());
    let now = chrono::Utc::now().timestamp_millis() + 60000;
    let clock = Arc::new(std::sync::atomic::AtomicI64::new(now));
    let park = script_park("before spawn");
    let mut mgr = h.services.script_manager();
    mgr.parks.before_spawn = Some(park.clone());
    mgr.parks.monitor_clock = Some(clock.clone());
    let successor = mgr.restart(&h.ws, &id).await.unwrap();
    assert_ne!(successor["runId"], prior["runId"]);
    park.wait_reached().await;
    let row = mgr
        .monitor(&h.ws, &owner, &id, json!({"ttlMs":1000}))
        .await
        .unwrap()["monitor"]
        .clone();
    let mid = row["monitorId"].as_str().unwrap().to_owned();
    let stop_mgr = mgr.clone();
    let ws = h.ws.clone();
    let stop_mid = mid.clone();
    let stopped =
        tokio::spawn(async move { stop_mgr.cancel_monitor(&ws, &stop_mid, None, true).await });
    tokio::time::timeout(LIVENESS, async {
        loop {
            if h.services
                .store()
                .pending_script_monitors()
                .await
                .unwrap()
                .iter()
                .any(|(row, reserved)| row.monitor_id == mid && *reserved)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    clock.store(now + 1000, Ordering::SeqCst);
    mgr.reconcile_monitor(&h.ws, &mid).await.unwrap();
    assert_eq!(
        monitor_snapshot(h.services.store(), &h.ws, &mid)
            .await
            .unwrap()
            .state,
        "active"
    );
    park.release();
    let result = tokio::time::timeout(LIVENESS, stopped)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(result["runStopped"], true);
    assert!(result.get("monitor").is_none());
    let snapshot = serde_json::to_value(
        monitor_row(&h, result["monitorId"].as_str().unwrap(), "completed").await,
    )
    .unwrap();
    assert_eq!(snapshot["runId"], successor["runId"]);
    assert_ne!(snapshot["runId"], prior["runId"]);
    assert_eq!(snapshot["result"]["outcome"], "cancelled");
    assert!(snapshot["result"].get("startedAt").is_none());
    assert!(snapshot["result"].get("exitCode").is_none());
}

#[intent_test_macros::daemon_test]
async fn monitor_restart_spawn_failure_does_not_reuse_predecessor_timing() {
    let h = harness().await;
    let owner = monitor_owner(&h, "owner").await;
    let id = create_simple(&h, "controlled", "read value", ScriptMode::Command).await;
    let mut sub = subscribe(&h);
    let prior = h
        .services
        .script_start(h.ws.clone(), id.clone())
        .await
        .unwrap();
    await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
    let park = script_park("before spawn");
    let mut mgr = h.services.script_manager();
    mgr.parks.before_spawn = Some(park.clone());
    let successor = mgr.restart(&h.ws, &id).await.unwrap();
    assert_ne!(successor["runId"], prior["runId"]);
    park.wait_reached().await;
    let row = mgr
        .monitor(&h.ws, &owner, &id, json!({"ttlMs":60000}))
        .await
        .unwrap()["monitor"]
        .clone();
    let mid = row["monitorId"].as_str().unwrap();
    // Closing the isolated PTY host forces spawn to fail before a process exists.
    h.services.pty().kill_all_sync();
    park.release();
    // Settlement deletes the active row before publishing the terminal event.
    let result = serde_json::to_value(monitor_row(&h, mid, "completed").await).unwrap();
    assert_eq!(result["runId"], successor["runId"]);
    assert_eq!(result["result"]["outcome"], "failed");
    assert!(result["result"].get("startedAt").is_none());
    assert_eq!(result["result"]["exitCode"], -1);
    assert!(result["result"]["error"].is_string());
}

#[intent_test_macros::daemon_test]
async fn monitor_recovery_prior_result_deadline_interruption_and_cancel_intent() {
    for scenario in ["result", "deadline", "interrupted", "cancel-intent"] {
        let h = harness().await;
        let owner = monitor_owner(&h, "recovered owner").await;
        let id = create_simple(&h, "prior boot", "true", ScriptMode::Command).await;
        h.services
            .store()
            .admit_script_run(&h.ws, &id, "prior-boot-token")
            .await
            .unwrap();
        let now = chrono::Utc::now().timestamp_millis() + 60000;
        let clock = Arc::new(std::sync::atomic::AtomicI64::new(now));
        let mut mgr = h.services.script_manager();
        // Drive recovery and dispatch explicitly below. An old-boot maintenance
        // task would retain the original locks and race the recovered manager
        // between deleting the active row and publishing its terminal event.
        mgr.owner_services = None;
        mgr.parks.monitor_clock = Some(clock.clone());
        let registered = mgr
            .monitor(
                &h.ws,
                &owner,
                &id,
                json!({"ttlMs":1000,"outputPattern":"ready"}),
            )
            .await
            .unwrap();
        let mid = registered["monitor"]["monitorId"].as_str().unwrap();
        if scenario == "result" {
            let result = intent_core::ScriptLastRun {
                run_id: Some("prior-boot-token".into()),
                outcome: intent_core::ScriptRunOutcome::Succeeded,
                exit_code: Some(0),
                started_at: None,
                stopped_at: now_iso(),
                error: None,
                started_by: None,
                exit_reason: None,
            };
            h.services
                .store()
                .settle_script_run(&h.ws, &id, "prior-boot-token", &result, false)
                .await
                .unwrap();
        }
        if scenario == "cancel-intent" {
            h.services
                .store()
                .script_monitor_cancel_intent(&h.ws, mid, true)
                .await
                .unwrap();
        }
        if scenario != "interrupted" {
            clock.store(now + 1000, Ordering::SeqCst);
        }
        // New runtime locks model a daemon boot; the same isolated database is
        // the durable boundary. No process from the original boot is attached.
        mgr.locks = ScriptLocks::default();
        mgr.recover_monitors().await.unwrap();
        let row = monitor_snapshot(h.services.store(), &h.ws, mid)
            .await
            .unwrap();
        if scenario == "deadline" {
            assert_eq!(row.state, "expired");
            assert!(row.result.is_none());
        } else {
            assert_eq!(row.state, "completed");
            assert_eq!(
                row.result.as_ref().unwrap().outcome,
                match scenario {
                    "result" => intent_core::ScriptRunOutcome::Succeeded,
                    "cancel-intent" => intent_core::ScriptRunOutcome::Cancelled,
                    _ => intent_core::ScriptRunOutcome::Interrupted,
                }
            );
        }
        h.services.dispatch_script_monitor(&row).await;
        mgr.recover_monitors().await.unwrap();
        assert!(h
            .services
            .store()
            .script_monitor_wake_pending(mid)
            .await
            .unwrap());
        assert!(h.services.store().script_monitor(&h.ws, mid).await.is_err());
    }
}

#[intent_test_macros::daemon_test]
async fn monitor_active_cap_retry_and_failed_registration_leave_no_memory_watch() {
    let h = harness().await;
    let owner = monitor_owner(&h, "bounded owner").await;
    let mut ids = Vec::new();
    for index in 0..6 {
        let id = create_simple(&h, &format!("run {index}"), "true", ScriptMode::Command).await;
        h.services
            .store()
            .admit_script_run(&h.ws, &id, &format!("token-{index}"))
            .await
            .unwrap();
        ids.push(id);
    }
    for id in &ids[..5] {
        h.services
            .script_monitor(
                h.ws.clone(),
                owner.clone(),
                id.clone(),
                json!({"ttlMs":60000}),
            )
            .await
            .unwrap();
    }
    assert!(h
        .services
        .script_monitor(
            h.ws.clone(),
            owner.clone(),
            ids[5].clone(),
            json!({"ttlMs":60000})
        )
        .await
        .is_err());
    assert_eq!(
        h.services
            .script_monitor(
                h.ws.clone(),
                owner.clone(),
                ids[0].clone(),
                json!({"ttlMs":1})
            )
            .await
            .unwrap()["ok"],
        true
    );
    assert_eq!(
        h.services
            .runtime()
            .script_locks
            .monitor_windows
            .lock()
            .unwrap()
            .len(),
        5
    );
    h.services
        .cancel_script_monitors(&h.ws, Some(&owner), "owner-retired")
        .await
        .unwrap();
    assert!(h
        .services
        .runtime()
        .script_locks
        .monitor_windows
        .lock()
        .unwrap()
        .is_empty());
    // Retiring in durable storage prevents admission even if the runtime is
    // still present; no acknowledged memory-only watcher may survive.
    h.services
        .store()
        .set_agent_session_retired_at(&h.ws, &owner, Some(&now_iso()), &now_iso())
        .await
        .unwrap();
    assert!(h
        .services
        .script_monitor(h.ws.clone(), owner, ids[5].clone(), json!({"ttlMs":60000}))
        .await
        .is_err());
    assert!(h
        .services
        .runtime()
        .script_locks
        .monitor_windows
        .lock()
        .unwrap()
        .is_empty());
}

#[intent_test_macros::daemon_test]
async fn monitor_service_backoff_keeps_token_and_manual_restart_settles_predecessor() {
    let h = harness().await;
    let owner = monitor_owner(&h, "service owner").await;
    let id = create_simple(&h, "retrying service", "true", ScriptMode::Service).await;
    let mut mgr = h.services.script_manager();
    mgr.too_fast_ms = 0;
    let started = mgr.start(&h.ws, &id).await.unwrap();
    let watch = mgr
        .monitor(&h.ws, &owner, &id, json!({"ttlMs":60000}))
        .await
        .unwrap();
    tokio::time::timeout(LIVENESS, async {
        loop {
            if mgr.status(&h.ws, &id).unwrap()["status"] == "restarting" {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(mgr.status(&h.ws, &id).unwrap()["runId"], started["runId"]);
    assert_eq!(
        monitor_snapshot(
            h.services.store(),
            &h.ws,
            watch["monitor"]["monitorId"].as_str().unwrap()
        )
        .await
        .unwrap()
        .state,
        "active"
    );
    let restarted = mgr.restart(&h.ws, &id).await.unwrap();
    assert_ne!(restarted["runId"], started["runId"]);
    let predecessor = monitor_snapshot(
        h.services.store(),
        &h.ws,
        watch["monitor"]["monitorId"].as_str().unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(predecessor.state, "completed");
    assert_eq!(
        predecessor.result.unwrap().outcome,
        intent_core::ScriptRunOutcome::Cancelled
    );
    assert!(h
        .services
        .store()
        .get_script_in_workspace(&h.ws, &id)
        .await
        .unwrap()
        .unwrap()
        .last_run
        .is_none());
    mgr.stop(&h.ws, &id).await.unwrap();
}

#[intent_test_macros::daemon_test]
async fn monitor_storage_failure_retries_reserved_trigger_without_duplicate_or_ttl_substitution() {
    let h = harness().await;
    let owner = monitor_owner(&h, "fault owner").await;
    let id = create_simple(&h, "controlled", "read value", ScriptMode::Command).await;
    h.services
        .script_start(h.ws.clone(), id.clone())
        .await
        .unwrap();
    let now = chrono::Utc::now().timestamp_millis() + 60000;
    let clock = Arc::new(std::sync::atomic::AtomicI64::new(now));
    let mut mgr = h.services.script_manager();
    mgr.parks.monitor_clock = Some(clock.clone());
    let pty = tokio::time::timeout(LIVENESS, async {
        loop {
            let pty = mgr
                .scripts
                .lock()
                .unwrap()
                .get(&(h.ws.clone(), id.clone()))
                .and_then(|m| m.pty_id);
            if let Some(p) = pty {
                break p;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    sqlx::query("CREATE TRIGGER refuse_monitor_insert BEFORE INSERT ON script_monitor BEGIN SELECT RAISE(FAIL,'injected'); END").execute(h.services.store().write_pool()).await.unwrap();
    assert!(mgr
        .monitor(&h.ws, &owner, &id, json!({"ttlMs":1000,"lineCount":1}))
        .await
        .is_err());
    assert!(mgr.locks.monitor_windows.lock().unwrap().is_empty());
    sqlx::query("DROP TRIGGER refuse_monitor_insert")
        .execute(h.services.store().write_pool())
        .await
        .unwrap();
    let watch = mgr
        .monitor(&h.ws, &owner, &id, json!({"ttlMs":1000,"lineCount":1}))
        .await
        .unwrap();
    let mid = watch["monitor"]["monitorId"].as_str().unwrap();
    sqlx::query("CREATE TRIGGER refuse_monitor_result BEFORE DELETE ON script_monitor BEGIN SELECT RAISE(FAIL,'injected'); END").execute(h.services.store().write_pool()).await.unwrap();
    assert!(mgr
        .monitor_output(
            &h.ws,
            &id,
            pty,
            Some(&intent_pty::OutputChunk {
                bytes: b"line\n".to_vec(),
                start_offset: 0,
                end_offset: 5
            }),
            false
        )
        .await
        .is_err());
    clock.store(now + 1000, Ordering::SeqCst);
    sqlx::query("DROP TRIGGER refuse_monitor_result")
        .execute(h.services.store().write_pool())
        .await
        .unwrap();
    mgr.reconcile_monitor(&h.ws, mid).await.unwrap();
    // Maintenance may win settlement before its terminal event is published.
    let row = monitor_row(&h, mid, "triggered").await;
    assert_eq!(row.state, "triggered");
    assert_eq!(row.trigger.unwrap().observed_line_count, 1);
    mgr.stop(&h.ws, &id).await.unwrap();
}

#[intent_test_macros::daemon_test]
async fn monitor_restore_failure_keeps_legacy_marker_and_compact_failure() {
    let h = harness_with_worktree(true).await;
    let owner = monitor_owner(&h, "restore owner").await;
    let id = hydrate_legacy_script(
        &h,
        ScriptCreateParams {
            name: "restore failure".into(),
            command: "true".into(),
            mode: ScriptMode::Service,
            cwd: Some("../escape".into()),
            ..Default::default()
        },
    )
    .await;
    let mgr = h.services.script_manager();
    mgr.scripts
        .lock()
        .unwrap()
        .get_mut(&(h.ws.clone(), id.clone()))
        .unwrap()
        .state
        .previously_running = Some(true);
    h.services
        .store()
        .set_script_was_running(h.ws.as_str(), &id, true)
        .await
        .unwrap();
    mgr.start_as(&h.ws, &id, StartKind::Restore, None)
        .await
        .unwrap();
    let watch = mgr
        .monitor(&h.ws, &owner, &id, json!({"ttlMs":60000}))
        .await
        .unwrap();
    let result = if watch["ok"] == true {
        monitor_row(
            &h,
            watch["monitor"]["monitorId"].as_str().unwrap(),
            "completed",
        )
        .await
        .result
        .unwrap()
    } else {
        assert_eq!(watch["reason"], "run-finished");
        let (run, result) = h
            .services
            .store()
            .latest_script_run(&h.ws, &id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(watch["runId"], run);
        assert!(h
            .services
            .store()
            .script_monitors(&h.ws, None)
            .await
            .unwrap()
            .is_empty());
        result.unwrap()
    };
    assert_eq!(result.outcome, intent_core::ScriptRunOutcome::Failed);
    assert_eq!(result.exit_code, Some(-1));
    assert!(result.error.is_some());
    assert!(result.started_at.is_none());
    assert_eq!(mgr.status(&h.ws, &id).unwrap()["previouslyRunning"], true);
    assert_eq!(
        h.services
            .store()
            .list_was_running_script_ids()
            .await
            .unwrap(),
        vec![(h.ws.to_string(), id)]
    );
}

#[intent_test_macros::daemon_test]
async fn monitor_cancel_terminal_write_failure_reconciles_reserved_result() {
    let h = harness().await;
    let owner = monitor_owner(&h, "cancel write failure").await;
    let id = create_simple(
        &h,
        "cancel write failure",
        "read value",
        ScriptMode::Command,
    )
    .await;
    let mgr = h.services.script_manager();
    mgr.start(&h.ws, &id).await.unwrap();
    let watch = mgr
        .monitor(&h.ws, &owner, &id, json!({"ttlMs":60000}))
        .await
        .unwrap();
    let mid = watch["monitor"]["monitorId"].as_str().unwrap();
    sqlx::query("CREATE TRIGGER refuse_cancel_result BEFORE DELETE ON script_monitor BEGIN SELECT RAISE(FAIL,'injected'); END").execute(h.services.store().write_pool()).await.unwrap();
    assert!(mgr.cancel_monitor(&h.ws, mid, None, true).await.is_err());
    sqlx::query("DROP TRIGGER refuse_cancel_result")
        .execute(h.services.store().write_pool())
        .await
        .unwrap();
    mgr.reconcile_monitor(&h.ws, mid).await.unwrap();
    let row = monitor_snapshot(h.services.store(), &h.ws, mid)
        .await
        .unwrap();
    assert_eq!(row.state, "completed");
    assert_eq!(
        row.result.unwrap().outcome,
        intent_core::ScriptRunOutcome::Cancelled
    );
    assert!(mgr.cancel_monitor(&h.ws, mid, None, true).await.is_err());
}

#[intent_test_macros::daemon_test]
async fn monitor_transfer_round_trip_preserves_deadline_outbox_and_reimport_fences() {
    for pending in [false, true] {
        let h = harness().await;
        let owner = monitor_owner(&h, "transfer owner").await;
        let id = create_simple(&h, "transfer", "read value", ScriptMode::Command).await;
        h.services
            .store()
            .admit_script_run(&h.ws, &id, "source-run")
            .await
            .unwrap();
        let registration = h
            .services
            .script_manager()
            .monitor(&h.ws, &owner, &id, json!({"ttlMs":60000}))
            .await
            .unwrap();
        let mut row: intent_core::ScriptMonitor =
            serde_json::from_value(registration["monitor"].clone()).unwrap();
        if pending {
            row.state = "expired".into();
            row.reason = Some("ttl-expired".into());
            row.settled_at = Some(now_iso());
            h.services
                .store()
                .settle_script_monitor(&row)
                .await
                .unwrap();
        }
        let exported = h
            .services
            .store()
            .transfer_export_rows(&h.ws)
            .await
            .unwrap();
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.unwrap();
        store.transfer_import_rows(&exported).await.unwrap();
        if !pending {
            assert_eq!(
                store.script_monitor(&h.ws, &row.monitor_id).await.unwrap(),
                row
            );
        }
        let services = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()));
        services.script_manager().recover_monitors().await.unwrap();
        assert!(store.script_monitor(&h.ws, &row.monitor_id).await.is_err());
        let jobs = store.script_notification_jobs().await.unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].metadata["runId"], "source-run");
        assert_eq!(jobs[0].metadata["expiresAt"], row.expires_at);
        services.dispatch_script_monitor(&row).await;
        assert!(
            store
                .script_monitor_wake_pending(&row.monitor_id)
                .await
                .unwrap(),
            "without a worker delivery remains pending"
        );
        store.delete_workspace(&h.ws).await.unwrap();
        store.transfer_import_rows(&exported).await.unwrap();
        services.script_manager().recover_monitors().await.unwrap();
        assert!(store.script_monitors(&h.ws, None).await.unwrap().is_empty());
        assert!(store.script_notification_jobs().await.unwrap().is_empty());
        assert!(!store
            .script_monitor_wake_allowed(&row.monitor_id)
            .await
            .unwrap());
    }
}

#[intent_test_macros::daemon_test]
async fn monitor_export_defers_delivery_and_queue_drain_until_abort() {
    let h = harness().await;
    let owner = monitor_owner(&h, "export owner").await;
    let id = create_simple(&h, "source command", "true", ScriptMode::Command).await;
    h.services
        .store()
        .admit_script_run(&h.ws, &id, "source-run")
        .await
        .unwrap();
    let registered = h
        .services
        .script_manager()
        .monitor(&h.ws, &owner, &id, json!({"ttlMs":60_000}))
        .await
        .unwrap();
    let mut row: intent_core::ScriptMonitor =
        serde_json::from_value(registered["monitor"].clone()).unwrap();
    row.state = "expired".into();
    row.reason = Some("ttl-expired".into());
    row.settled_at = Some(now_iso());
    h.services
        .store()
        .settle_script_monitor(&row)
        .await
        .unwrap();
    h.services
        .feature_transfer_port()
        .park_building_export_for_test("export-test", &h.ws, None, std::env::temp_dir());
    h.services.dispatch_script_monitor(&row).await;
    assert!(h
        .services
        .store()
        .script_monitor_wake_pending(&row.monitor_id)
        .await
        .unwrap());
    let metadata =
        json!({"type":"script_monitor_wake","monitorId":row.monitor_id,"workspaceId":h.ws});
    assert!(h
        .services
        .defer_script_monitor_for_export(&owner, "wake", Some(&metadata)));
    assert!(!h.services.has_ready_to_send_for_test(&owner));
    assert!(h.services.dequeue_message(&owner).is_none());
    h.services
        .feature_transfer_port()
        .remove_export_for_test("export-test");
    assert!(h.services.has_ready_to_send_for_test(&owner));
    let queued = h.services.dequeue_message(&owner).unwrap();
    assert_eq!(queued.id, format!("script-monitor:{}", row.monitor_id));
    h.services.dispatch_script_monitor(&row).await;
    assert!(h
        .services
        .store()
        .script_monitor_wake_pending(&row.monitor_id)
        .await
        .unwrap());
}

/// The maintenance loop writes to the store every second; it must exit once
/// shutdown closes the settings task group, before the store closes.
#[intent_test_macros::daemon_test]
async fn script_monitor_maintenance_loop_exits_once_settings_tasks_close() {
    let h = harness().await;
    let running = || {
        h.services
            .runtime()
            .script_locks
            .monitor_maintenance
            .load(Ordering::SeqCst)
    };
    h.services.start_script_monitor_maintenance();
    assert!(running(), "maintenance loop started");
    h.services.feature_settings_tasks().close();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            while running() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("the maintenance loop exits after settings tasks close");
}

// Deleting a running script from the app stops it first; its monitors must
// settle as a cancelled run so the watching agent is woken, not orphaned.
#[intent_test_macros::daemon_test]
async fn script_remove_of_running_script_completes_its_monitor_as_cancelled() {
    let h = harness().await;
    let owner = monitor_owner(&h, "owner").await;
    let id = create_simple(
        &h,
        "removed while running",
        "read value",
        ScriptMode::Command,
    )
    .await;
    h.services
        .script_start(h.ws.clone(), id.clone())
        .await
        .unwrap();
    let value = h
        .services
        .script_monitor(
            h.ws.clone(),
            owner.clone(),
            id.clone(),
            json!({"ttlMs":60000}),
        )
        .await
        .unwrap();
    let mid = value["monitor"]["monitorId"].as_str().unwrap().to_owned();
    h.services
        .script_remove(h.ws.clone(), id.clone())
        .await
        .unwrap();
    let row = monitor_row(&h, &mid, "completed").await;
    assert_eq!(
        row.result.unwrap().outcome,
        intent_core::ScriptRunOutcome::Cancelled
    );
    assert!(h
        .services
        .active_script_monitors_for_agent(&owner)
        .await
        .is_empty());
    assert!(h
        .services
        .store()
        .script_monitor_wake_allowed(&mid)
        .await
        .unwrap());
}

/// While idle, the maintenance loop backs off exponentially instead of polling
/// every `min_poll`, and wakes immediately when a new script monitor settles
/// even while sleeping on a long `max_poll`.
#[intent_test_macros::daemon_test]
async fn script_monitor_maintenance_backs_off_when_idle_and_wakes_immediately_on_work() {
    let h = harness().await;
    let owner = monitor_owner(&h, "owner").await;
    *h.services
        .runtime()
        .script_locks
        .monitor_maintenance_timing
        .lock()
        .unwrap() = Some((Duration::from_millis(20), Duration::from_secs(60)));
    h.services.start_script_monitor_maintenance();

    // Wait for the loop to run initial empty passes and enter its longer
    // backoff sleep (2x -> 4x from 20 ms: 40 + 160 = 200 ms elapsed, then
    // sleeping 640 ms until ~840 ms).
    // timing-guard: observe exponential backoff over a short bounded test window
    tokio::time::sleep(Duration::from_millis(750)).await;
    let passes_after_backoff = h
        .services
        .runtime()
        .script_locks
        .monitor_maintenance_passes
        .load(Ordering::SeqCst);
    assert!(
        passes_after_backoff <= 10,
        "idle loop must back off instead of firing every 20 ms (saw {passes_after_backoff} passes in 750 ms)"
    );

    // Now create and complete a script monitor while the loop is backed off;
    // it must wake immediately rather than waiting for the 60 s max_poll.
    let id = create_simple(
        &h,
        "wake while backed off",
        // timing-guard: keep command alive long enough for script_monitor registration
        "sleep 0.25 && echo ok",
        ScriptMode::Command,
    )
    .await;
    h.services
        .script_start(h.ws.clone(), id.clone())
        .await
        .unwrap();
    let value = h
        .services
        .script_monitor(
            h.ws.clone(),
            owner.clone(),
            id.clone(),
            json!({"ttlMs":60000}),
        )
        .await
        .unwrap();
    assert_eq!(
        value["ok"], true,
        "script_monitor must register while command is running: {value}"
    );
    let mid = value["monitor"]["monitorId"].as_str().unwrap().to_owned();
    let row = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        monitor_row(&h, &mid, "completed"),
    )
    .await
    .expect("backed-off monitor must settle via wake rather than waiting 60 s");
    assert_eq!(row.state, "completed");
    assert!(
        h.services
            .runtime()
            .script_locks
            .monitor_maintenance_passes
            .load(Ordering::SeqCst)
            > passes_after_backoff,
        "writing a monitor must wake the backed-off maintenance loop"
    );
    h.services.feature_settings_tasks().close();
}

/// A direct store write (without calling an in-process wake) is still picked
/// up by the fallback poll, and racing a wake against a maintenance pass
/// delivers the notification exactly once.
#[intent_test_macros::daemon_test]
async fn script_monitor_maintenance_fallback_catches_external_write_and_delivers_once_under_race() {
    use intent_services::feature_api::agent_manager::{AgentManager, BusEventSink};
    let h = harness().await;
    let bus = h
        .services
        .feature_event_bus()
        .cloned()
        .unwrap_or_else(|| intent_services::EventBus::new(h.services.store().clone()));
    let mgr = Arc::new(AgentManager::new(
        h.services.clone(),
        Arc::new(BusEventSink::new(bus)),
        4,
    ));
    h.services.attach_agent_manager(&mgr);
    let owner = monitor_owner(&h, "owner").await;
    *h.services
        .runtime()
        .script_locks
        .monitor_maintenance_timing
        .lock()
        .unwrap() = Some((Duration::from_millis(20), Duration::from_millis(120)));
    h.services.start_script_monitor_maintenance();

    // Let the loop back off to max_poll (120 ms).
    // timing-guard: let short test backoff settle before external store write
    tokio::time::sleep(Duration::from_millis(200)).await;

    // 1. Direct store insert without in-process wake: fallback poll admits it.
    let ext_mid = "ext-fallback-monitor";
    let ext_meta = json!({
        "type": "script_monitor_wake",
        "monitorId": ext_mid,
        "workspaceId": h.ws,
        "agentId": owner,
        "scriptId": "s-ext",
        "runId": "run-ext",
    });
    assert!(h
        .services
        .store()
        .insert_script_notification_job(
            &h.ws,
            &owner,
            "s-ext",
            "run-ext",
            ext_mid,
            &ext_meta,
            "external write body",
            &intent_core::now_iso(),
        )
        .await
        .unwrap());

    let ext_wake = format!("script-monitor:{ext_mid}");
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while h
                .services
                .store()
                .script_notification_jobs()
                .await
                .unwrap()
                .iter()
                .any(|job| job.wake_id == ext_wake)
            {
                // timing-guard: wait for fallback poll to admit external job
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("fallback poll must admit externally inserted script_notification_job");

    let queued_ext = h
        .services
        .store()
        .load_all_agent_queues()
        .await
        .unwrap()
        .into_iter()
        .filter(|row| row.id == ext_wake)
        .count();
    assert_eq!(queued_ext, 1, "external job queued exactly once");

    // 2. Race concurrent maintenance passes + wake on a second notification job.
    let race_mid = "race-once-monitor";
    let race_meta = json!({
        "type": "script_monitor_wake",
        "monitorId": race_mid,
        "workspaceId": h.ws,
        "agentId": owner,
        "scriptId": "s-race",
        "runId": "run-race",
    });
    assert!(h
        .services
        .store()
        .insert_script_notification_job(
            &h.ws,
            &owner,
            "s-race",
            "run-race",
            race_mid,
            &race_meta,
            "raced write body",
            &intent_core::now_iso(),
        )
        .await
        .unwrap());
    h.services.wake_script_monitor_maintenance();
    let _ = tokio::join!(
        h.services.run_script_monitor_maintenance_pass(),
        h.services.run_script_monitor_maintenance_pass(),
    );

    let race_wake = format!("script-monitor:{race_mid}");
    assert!(!h
        .services
        .store()
        .script_notification_jobs()
        .await
        .unwrap()
        .iter()
        .any(|job| job.wake_id == race_wake));
    let queued_race = h
        .services
        .store()
        .load_all_agent_queues()
        .await
        .unwrap()
        .into_iter()
        .filter(|row| row.id == race_wake)
        .count();
    assert_eq!(
        queued_race, 1,
        "wake + fallback poll race must queue notification exactly once"
    );
    h.services.feature_settings_tasks().close();
}
