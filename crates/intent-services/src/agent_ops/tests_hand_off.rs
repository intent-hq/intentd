//! `agent.handOff` (PROTOCOL §5.5 "Resume cost") against a real store: the
//! successor and its kickoff, the per-category transfers, the retirement
//! skips, keyed replay, and the injected transfer failure the end-to-end
//! suite cannot force.

use intent_core::{AgentId, AgentStatus, Error, NoteId, WorkspaceApi, WorkspaceId};
use serde_json::json;

use super::tests::{create_agent, link_child, seed_active_pr_monitor, seed_task, setup};
use crate::hand_off::{
    fail_hand_off_at, fail_hand_off_step, HandOffFault, HandOffParams, HandOffStep,
};
use crate::Services;

fn params(from: &AgentId, message: &str) -> HandOffParams {
    HandOffParams {
        from_agent_id: from.clone(),
        message: message.to_string(),
        ..Default::default()
    }
}

async fn assigned(svc: &Services, ws: &WorkspaceId, note: &NoteId) -> Vec<String> {
    let note = svc.store.get_note_metadata(ws, note).await.expect("note");
    note.metadata
        .task
        .map(|t| t.assigned_agent_ids.into_iter().map(|a| a.0).collect())
        .unwrap_or_default()
}

/// User rows in an agent's transcript, as text.
async fn user_turns(svc: &Services, agent: &AgentId) -> Vec<String> {
    let session = svc
        .store
        .get_agent_session_with_transcript(agent)
        .await
        .expect("session");
    session
        .messages
        .iter()
        .filter(|m| m.role == "user")
        .map(|m| m.content.to_string())
        .collect()
}

/// The full path: a successor with the source's name runs the kickoff as its
/// only turn; the monitor, both watch directions and the task move; the
/// source gets nothing and is retired.
#[intent_test_macros::daemon_test]
async fn hand_off_moves_everything_and_retires_the_source() {
    let (_t, svc, ws) = setup().await;
    let source = create_agent(&svc, &ws, "Builder").await;
    let watcher = create_agent(&svc, &ws, "Watcher").await;
    let watched = create_agent(&svc, &ws, "Watched").await;
    let monitor = seed_active_pr_monitor(&svc, &ws, &source, 42).await;
    svc.register_completion_watch_durable(
        &ws,
        &ws,
        watcher.clone(),
        "Watcher".into(),
        source.clone(),
        None,
    )
    .await
    .expect("watch on source");
    svc.register_completion_watch_durable(
        &ws,
        &ws,
        source.clone(),
        "Builder".into(),
        watched.clone(),
        None,
    )
    .await
    .expect("watch by source");
    let task = seed_task(&svc, &ws, "ship it").await;
    svc.assign_agent(ws.clone(), task.clone(), source.0.clone(), None)
        .await
        .expect("assign");
    let source_turns = user_turns(&svc, &source).await;

    let result = svc
        .agent_hand_off_op(params(&source, "Continue from the summary: KICKOFF-1"))
        .await
        .expect("hand off");

    let to = AgentId::from(result["agentId"].as_str().expect("agentId"));
    assert_ne!(to, source);
    assert_eq!(result["agentName"], "Builder");
    assert_eq!(result["retired"], true, "{result}");
    assert!(result.get("retireSkippedReason").is_none(), "{result}");
    assert!(result.get("failedStep").is_none(), "{result}");
    assert_eq!(
        result["transferred"],
        json!({ "prMonitors": 1, "watches": 2, "taskNoteId": task.0 })
    );

    let turns = user_turns(&svc, &to).await;
    assert_eq!(turns.len(), 1, "one first turn: {turns:?}");
    assert!(turns[0].contains("KICKOFF-1"), "{turns:?}");
    assert_eq!(
        user_turns(&svc, &source).await,
        source_turns,
        "the source gets no message"
    );
    let successor = svc.store.get_agent_session_summary(&to).await.unwrap();
    assert_eq!(successor.provider.as_deref(), Some("auggie"));
    assert_eq!(successor.model.as_deref(), Some("sonnet4.5"));
    assert!(successor.parent_agent_id.is_none());

    let moved = svc.store.list_pr_monitors_by_agent(&to).await.unwrap();
    assert_eq!(moved.len(), 1);
    assert_eq!(moved[0].monitor_id, monitor.monitor_id);
    assert!(matches!(
        moved[0].state,
        intent_core::PrMonitorState::Active
    ));

    let watches = svc.store.list_completion_watches().await.unwrap();
    assert!(watches
        .iter()
        .any(|w| w.parent_agent_id == watcher && w.child_agent_id == to));
    assert!(watches.iter().any(|w| w.parent_agent_id == to
        && w.child_agent_id == watched
        && w.parent_agent_name == "Builder"));
    assert!(!watches
        .iter()
        .any(|w| w.parent_agent_id == source || w.child_agent_id == source));
    assert_eq!(svc.list_watches_for_parent(&to).len(), 1);
    assert!(svc.list_watches_for_parent(&source).is_empty());
    let on_successor = svc.find_watches_for_child(&to);
    assert_eq!(on_successor.len(), 1);
    assert_eq!(on_successor[0].parent_agent_id, watcher);
    assert!(svc.find_watches_for_child(&source).is_empty());

    assert_eq!(assigned(&svc, &ws, &task).await, vec![to.0.clone()]);
    let retired = svc.store.get_agent_session_summary(&source).await.unwrap();
    assert!(retired.retired_at.is_some(), "source retired");
}

/// A descendant still running a turn: the successor exists and holds the
/// transfers, but the source stays.
#[intent_test_macros::daemon_test]
async fn hand_off_skips_retirement_while_a_child_runs() {
    let (_t, svc, ws) = setup().await;
    let source = create_agent(&svc, &ws, "Parent").await;
    let child = create_agent(&svc, &ws, "Child").await;
    link_child(&svc, &ws, &child, &source, AgentStatus::Active).await;

    let result = svc
        .agent_hand_off_op(params(&source, "kickoff"))
        .await
        .expect("hand off");

    assert_eq!(result["retired"], false);
    assert_eq!(result["retireSkippedReason"], "active_children");
    assert!(result.get("failedStep").is_none());
    let to = AgentId::from(result["agentId"].as_str().unwrap());
    assert_eq!(user_turns(&svc, &to).await.len(), 1);
    let kept = svc.store.get_agent_session_summary(&source).await.unwrap();
    assert!(kept.retired_at.is_none(), "source kept");
}

/// A failed category leaves the others moved and the source unretired, and
/// names the step.
#[intent_test_macros::daemon_test]
async fn hand_off_transfer_failure_skips_retirement() {
    let (_t, svc, ws) = setup().await;
    let source = create_agent(&svc, &ws, "Flaky").await;
    seed_active_pr_monitor(&svc, &ws, &source, 7).await;
    let task = seed_task(&svc, &ws, "task").await;
    svc.assign_agent(ws.clone(), task.clone(), source.0.clone(), None)
        .await
        .expect("assign");
    fail_hand_off_step(&source, HandOffStep::TransferWatches);

    let result = svc
        .agent_hand_off_op(params(&source, "kickoff"))
        .await
        .expect("hand off");

    assert_eq!(result["retired"], false);
    assert_eq!(result["retireSkippedReason"], "transfer_failed");
    assert_eq!(result["failedStep"], "transfer_watches");
    let to = AgentId::from(result["agentId"].as_str().unwrap());
    assert_eq!(result["transferred"]["prMonitors"], 1, "{result}");
    assert_eq!(result["transferred"]["taskNoteId"], task.0, "{result}");
    assert_eq!(assigned(&svc, &ws, &task).await, vec![to.0.clone()]);
    let kept = svc.store.get_agent_session_summary(&source).await.unwrap();
    assert!(kept.retired_at.is_none(), "source kept");
}

/// A keyed retry after the source was retired returns the same successor and
/// never sends a second kickoff; an unkeyed call on a retired source fails.
#[intent_test_macros::daemon_test]
async fn keyed_replay_after_retirement_returns_the_same_successor() {
    let (_t, svc, ws) = setup().await;
    let source = create_agent(&svc, &ws, "Replay").await;
    let keyed = HandOffParams {
        idempotency_key: Some("k-1".into()),
        ..params(&source, "kickoff once")
    };

    let first = svc.agent_hand_off_op(keyed.clone()).await.expect("first");
    assert_eq!(first["retired"], true);
    let second = svc.agent_hand_off_op(keyed).await.expect("replay");
    assert_eq!(first, second);
    let to = AgentId::from(first["agentId"].as_str().unwrap());
    assert_eq!(user_turns(&svc, &to).await.len(), 1, "one kickoff");

    let err = svc
        .agent_hand_off_op(params(&source, "again"))
        .await
        .expect_err("retired source");
    assert!(!matches!(err, Error::Internal(_)), "{err:?}");
}

/// Sub-agents and agent callers are refused; the source gets nothing.
#[intent_test_macros::daemon_test]
async fn hand_off_refuses_sub_agents_and_agent_callers() {
    let (_t, svc, ws) = setup().await;
    let parent = create_agent(&svc, &ws, "Parent").await;
    let child = create_agent(&svc, &ws, "Child").await;
    link_child(&svc, &ws, &child, &parent, AgentStatus::Idle).await;
    let err = svc
        .agent_hand_off_op(params(&child, "kickoff"))
        .await
        .expect_err("sub-agent");
    assert!(matches!(err, Error::InvalidParams(_)), "{err:?}");

    let agent_caller = intent_core::caller::Caller::Agent {
        agent_id: parent.clone(),
    };
    let err = intent_core::with_caller(agent_caller, svc.agent_hand_off_op(params(&parent, "x")))
        .await
        .expect_err("agent caller");
    assert!(matches!(err, Error::Forbidden(_)), "{err:?}");
    let agents = svc.agent_list(ws.clone()).await.unwrap();
    assert_eq!(agents.len(), 2, "no successor created: {agents:?}");
}

#[test]
fn from_wire_requires_source_and_message() {
    let ok = HandOffParams::from_wire(&json!({
        "fromAgentId": "a-1",
        "message": "go",
        "model": "",
        "provider": "codex",
        "idempotencyKey": "k",
        "noteIds": ["n-1"],
    }))
    .expect("parse");
    assert_eq!(ok.from_agent_id.0, "a-1");
    assert_eq!(ok.model, None, "empty strings are absent");
    assert_eq!(ok.provider.as_deref(), Some("codex"));
    assert_eq!(ok.note_ids, Some(json!(["n-1"])));
    for bad in [
        json!({ "message": "go" }),
        json!({ "fromAgentId": "a-1" }),
        json!({ "fromAgentId": "a-1", "message": "  " }),
        json!({ "fromAgentId": 3, "message": "go" }),
        json!({ "fromAgentId": "a-1", "message": "go", "placement": 5 }),
    ] {
        assert!(
            matches!(HandOffParams::from_wire(&bad), Err(Error::InvalidParams(_))),
            "{bad}"
        );
    }
}

/// The kickoff is a human-authored row: it carries the calling person's
/// principal stamp (a user-origin entry point, catalog
/// `USER_ORIGIN_MESSAGE_ENTRY_POINTS`).
#[intent_test_macros::daemon_test]
async fn kickoff_is_stamped_with_the_calling_person() {
    use intent_core::{now_iso, with_caller, Caller, Principal, PrincipalId};

    let (_t, svc, ws) = setup().await;
    let alice = PrincipalId::new();
    svc.store()
        .upsert_principal(&Principal {
            id: alice.clone(),
            identity: None,
            github_user_id: None,
            login: Some("alice".into()),
            display_name: None,
            avatar_url: None,
            is_primary: false,
            created_at: now_iso(),
            updated_at: now_iso(),
        })
        .await
        .expect("principal");
    svc.store()
        .add_workspace_member(&ws, &alice, intent_core::WorkspaceRole::Manager)
        .await
        .expect("membership");
    let source = create_agent(&svc, &ws, "Stamped").await;
    let caller = Caller::Wire {
        principal_id: alice.clone(),
        host_role: intent_core::HostRole::Guest,
    };
    let result = with_caller(
        caller,
        svc.agent_hand_off_op(params(&source, "KICKOFF-STAMP")),
    )
    .await
    .expect("hand off");
    let to = AgentId::from(result["agentId"].as_str().unwrap());
    let session = svc
        .store
        .get_agent_session_with_transcript(&to)
        .await
        .expect("session");
    let kickoff = session
        .messages
        .iter()
        .find(|m| m.role == "user" && m.content.to_string().contains("KICKOFF-STAMP"))
        .expect("kickoff row");
    assert_eq!(
        kickoff
            .metadata
            .as_ref()
            .and_then(|m| m.get("fromPrincipalId"))
            .and_then(|v| v.as_str()),
        Some(alice.0.as_str()),
        "{:?}",
        kickoff.metadata
    );
}

/// Step 1 is all-or-nothing (PROTOCOL §5.5: "When step 1 fails, nothing
/// changed and the call errors"): a kickoff the send path rejects leaves no
/// successor behind, and the source keeps its work.
#[intent_test_macros::daemon_test]
async fn a_rejected_kickoff_leaves_no_successor() {
    let (_t, svc, ws) = setup().await;
    let source = create_agent(&svc, &ws, "Keeper").await;
    seed_active_pr_monitor(&svc, &ws, &source, 9).await;
    let bad = HandOffParams {
        // Neither `data` nor `attachmentId`: refused by the send.
        image_blocks: Some(json!([{ "type": "image", "mimeType": "image/png" }])),
        ..params(&source, "kickoff")
    };
    let err = svc
        .agent_hand_off_op(bad)
        .await
        .expect_err("kickoff refused");
    assert!(matches!(err, Error::InvalidParams(_)), "{err:?}");
    let agents = svc.agent_list(ws.clone()).await.unwrap();
    assert_eq!(agents.len(), 1, "no stray successor: {agents:?}");
    assert_eq!(
        svc.store
            .list_pr_monitors_by_agent(&source)
            .await
            .unwrap()
            .len(),
        1
    );
    let kept = svc.store.get_agent_session_summary(&source).await.unwrap();
    assert!(kept.retired_at.is_none());
}

/// Step 1 still changes nothing when the send fails after the successor
/// was created: the successor is deleted, no record is kept under the key,
/// and a retry with the same key creates exactly one agent and finishes.
#[intent_test_macros::daemon_test]
async fn a_failed_kickoff_send_deletes_the_successor_and_a_retry_creates_one() {
    let (_t, svc, ws) = setup().await;
    let source = create_agent(&svc, &ws, "Retry").await;
    let keyed = HandOffParams {
        idempotency_key: Some("k-send".into()),
        ..params(&source, "KICKOFF-ONCE")
    };
    fail_hand_off_at(&source, HandOffFault::KickoffSend);
    svc.agent_hand_off_op(keyed.clone())
        .await
        .expect_err("kickoff send rejected");
    let agents = svc.agent_list(ws.clone()).await.unwrap();
    assert_eq!(agents.len(), 1, "no successor exists: {agents:?}");
    assert_eq!(agents[0].id, source);

    let result = svc.agent_hand_off_op(keyed).await.expect("retry");
    assert_eq!(result["retired"], true, "{result}");
    let to = AgentId::from(result["agentId"].as_str().unwrap());
    let agents = svc.agent_list(ws.clone()).await.unwrap();
    assert_eq!(
        agents.iter().map(|a| a.id.clone()).collect::<Vec<_>>(),
        vec![to.clone()],
        "exactly one successor, source retired"
    );
    let kickoffs: Vec<_> = user_turns(&svc, &to)
        .await
        .into_iter()
        .filter(|t| t.contains("KICKOFF-ONCE"))
        .collect();
    assert_eq!(kickoffs.len(), 1, "one kickoff: {kickoffs:?}");
}

/// The kickoff-sent mark failing to save after a successful send: the
/// retry with the same key finds the kickoff in the successor's
/// transcript, sends no second kickoff and creates no second agent.
#[intent_test_macros::daemon_test]
async fn a_lost_kickoff_mark_does_not_resend_the_kickoff() {
    let (_t, svc, ws) = setup().await;
    let source = create_agent(&svc, &ws, "Marker").await;
    let keyed = HandOffParams {
        idempotency_key: Some("k-mark".into()),
        ..params(&source, "KICKOFF-MARK")
    };
    fail_hand_off_at(&source, HandOffFault::KickoffMarkSave);
    svc.agent_hand_off_op(keyed.clone())
        .await
        .expect_err("the mark failed to save");
    let agents = svc.agent_list(ws.clone()).await.unwrap();
    assert_eq!(agents.len(), 2, "the successor exists: {agents:?}");

    let result = svc.agent_hand_off_op(keyed).await.expect("retry");
    assert_eq!(result["retired"], true, "{result}");
    let to = AgentId::from(result["agentId"].as_str().unwrap());
    let agents = svc.agent_list(ws.clone()).await.unwrap();
    assert_eq!(
        agents.iter().map(|a| a.id.clone()).collect::<Vec<_>>(),
        vec![to.clone()],
        "no second successor"
    );
    let kickoffs: Vec<_> = user_turns(&svc, &to)
        .await
        .into_iter()
        .filter(|t| t.contains("KICKOFF-MARK"))
        .collect();
    assert_eq!(kickoffs.len(), 1, "one kickoff: {kickoffs:?}");
}

/// A call that dies between reserving the successor and sending its
/// kickoff: the retry with the same key sends exactly one kickoff, to the
/// same successor.
#[intent_test_macros::daemon_test]
async fn a_crash_before_the_kickoff_sends_it_once_on_retry() {
    let (_t, svc, ws) = setup().await;
    let source = create_agent(&svc, &ws, "Crashy").await;
    let keyed = HandOffParams {
        idempotency_key: Some("k-crash".into()),
        ..params(&source, "KICKOFF-CRASH")
    };
    fail_hand_off_at(&source, HandOffFault::CrashBeforeKickoff);
    svc.agent_hand_off_op(keyed.clone())
        .await
        .expect_err("simulated crash before the kickoff");
    let agents = svc.agent_list(ws.clone()).await.unwrap();
    let reserved = agents
        .iter()
        .find(|a| a.id != source)
        .expect("the reserved successor exists")
        .id
        .clone();
    assert!(
        user_turns(&svc, &reserved).await.is_empty(),
        "no kickoff yet"
    );

    let result = svc.agent_hand_off_op(keyed).await.expect("retry");
    assert_eq!(result["agentId"], reserved.0, "same successor: {result}");
    assert_eq!(result["retired"], true, "{result}");
    let kickoffs: Vec<_> = user_turns(&svc, &reserved)
        .await
        .into_iter()
        .filter(|t| t.contains("KICKOFF-CRASH"))
        .collect();
    assert_eq!(kickoffs.len(), 1, "one kickoff: {kickoffs:?}");
    let agents = svc.agent_list(ws.clone()).await.unwrap();
    assert_eq!(agents.len(), 1, "no second successor: {agents:?}");
}

/// A delegation-group save that fails after the watches moved reports the
/// watches that moved, names `transfer_watches` and keeps the source. A
/// retry with the same key saves the group again and only then retires.
#[intent_test_macros::daemon_test]
async fn a_group_save_failure_reports_the_moved_watches_and_a_retry_finishes() {
    let (_t, svc, ws) = setup().await;
    let source = create_agent(&svc, &ws, "Grouper").await;
    let child = create_agent(&svc, &ws, "Member").await;
    let group = svc.get_or_create_delegation_group(&ws, &source);
    svc.enroll_child_in_group(&group, &child);
    svc.register_completion_watch_durable(
        &ws,
        &ws,
        source.clone(),
        "Grouper".into(),
        child.clone(),
        None,
    )
    .await
    .expect("watch");
    let keyed = HandOffParams {
        idempotency_key: Some("k-group".into()),
        ..params(&source, "kickoff")
    };
    fail_hand_off_at(&source, HandOffFault::GroupSave);

    let first = svc
        .agent_hand_off_op(keyed.clone())
        .await
        .expect("hand off");
    assert_eq!(first["failedStep"], "transfer_watches", "{first}");
    assert_eq!(first["transferred"]["watches"], 1, "{first}");
    assert_eq!(first["retired"], false, "{first}");
    let kept = svc.store.get_agent_session_summary(&source).await.unwrap();
    assert!(
        kept.retired_at.is_none(),
        "source kept while a group is unsaved"
    );
    let to = AgentId::from(first["agentId"].as_str().unwrap());
    let persisted_parents = || async {
        svc.store
            .list_undelivered_groups(&ws)
            .await
            .unwrap()
            .into_iter()
            .map(|g| g.parent_agent_id)
            .collect::<Vec<_>>()
    };
    assert!(
        !persisted_parents().await.contains(&to),
        "the failed save left no group naming the successor"
    );

    let retry = svc.agent_hand_off_op(keyed).await.expect("retry");
    assert!(retry.get("failedStep").is_none(), "{retry}");
    assert_eq!(retry["agentId"], first["agentId"], "same successor");
    assert_eq!(retry["retired"], true, "{retry}");
    assert_eq!(
        persisted_parents().await,
        vec![to.clone()],
        "saved on the retry (source {source}, child {child})"
    );
    assert_eq!(svc.list_groups_for_parent(&to).len(), 1);
    assert_eq!(svc.list_watches_for_parent(&to).len(), 1);
}
