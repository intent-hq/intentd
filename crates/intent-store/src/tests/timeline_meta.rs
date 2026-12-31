//! Compact condensed-timeline index (`agent_message_timeline_meta`, 0223):
//! transactional write-path indexing, retroactive `IS_FAILURE_ECHO` marking,
//! partial-index request boundary lookups, targeted `as_stored` hydration,
//! UPDATE/DELETE trigger invalidation, and lazy per-agent backfill.

use super::*;
use intent_core::condensed_timeline::{
    project_condensed_timeline, timeline_flags, ProjectedTimelineItem, TimelineEntryKind,
    TimelineSessionContext, TIMELINE_CLASSIFIER_VERSION,
};
use serde_json::json;

#[tokio::test]
async fn timeline_meta_write_path_echo_folding_and_request_boundaries() {
    let db = TempDb::new();
    let store = Store::open(&db.path).await.unwrap();
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .unwrap();
    let agent_id = AgentId::from("agent-02230000-0000-0000-0000-000000000001");
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws_id))
        .await
        .unwrap();

    // seq 0: human request
    store
        .append_agent_message(
            &agent_id,
            "user",
            &json!([{"type": "text", "text": "Deploy release"}]),
            "2026-12-10T10:00:00Z",
        )
        .await
        .unwrap();
    // seq 1: hook wake
    store
        .append_agent_message_with_metadata(
            &agent_id,
            "user",
            &json!([{"type": "text", "text": "CI hook fired"}]),
            Some(&json!({"type": "hook_wake", "hookName": "CI Poll", "reason": "dispatched"})),
            "2026-12-10T10:00:05Z",
        )
        .await
        .unwrap();
    // seq 2: assistant error echo
    store
        .append_agent_message(
            &agent_id,
            "assistant",
            &json!([{"type": "text", "text": "Rate limit exceeded"}]),
            "2026-12-10T10:00:08Z",
        )
        .await
        .unwrap();
    // seq 3: system turn-failure notice (must retroactively mark seq 2 as IS_FAILURE_ECHO)
    store
        .append_agent_message(
            &agent_id,
            "system",
            &json!([{"type": "text", "text": "Provider error: Rate limit exceeded", "meta": {"kind": "turn-failure"}}]),
            "2026-12-10T10:00:09Z",
        )
        .await
        .unwrap();
    // seq 4: second human request
    store
        .append_agent_message(
            &agent_id,
            "user",
            &json!([{"type": "text", "text": "Retry now"}]),
            "2026-12-10T10:00:15Z",
        )
        .await
        .unwrap();

    // Already indexed on write -> lazy ensure must be a 0-row no-op.
    assert_eq!(
        store.ensure_agent_timeline_meta(&agent_id).await.unwrap(),
        0
    );

    // Partial index request lookups.
    assert_eq!(
        store
            .find_agent_timeline_request_seqs_before(&agent_id, 5, 10)
            .await
            .unwrap(),
        vec![4, 0]
    );
    assert_eq!(
        store
            .find_agent_timeline_next_request_seq(&agent_id, 1)
            .await
            .unwrap(),
        Some(4)
    );
    assert_eq!(
        store
            .find_agent_timeline_next_request_seq(&agent_id, 5)
            .await
            .unwrap(),
        None
    );

    let metas = store
        .get_agent_timeline_meta_range(&agent_id, 0, 4)
        .await
        .unwrap();
    assert_eq!(metas.len(), 5);
    assert_eq!(metas[0].entry_kind, TimelineEntryKind::Request);
    assert_eq!(metas[1].entry_kind, TimelineEntryKind::AutoHook);
    assert_eq!(metas[1].sender_label.as_deref(), Some("CI Poll"));
    assert!(
        metas[2].has_flag(timeline_flags::IS_FAILURE_ECHO),
        "seq 2 should be retroactively flagged as IS_FAILURE_ECHO"
    );
    assert_eq!(metas[3].entry_kind, TimelineEntryKind::NoticeTurnFailure);
    assert_eq!(metas[4].entry_kind, TimelineEntryKind::Request);

    // Targeted hydration fetches only requested seqs in ascending order.
    let hydrated = store
        .get_agent_messages_by_seqs_as_stored(&agent_id, &[4, 0])
        .await
        .unwrap();
    assert_eq!(hydrated.len(), 2);
    assert_eq!(hydrated[0].seq, 0);
    assert_eq!(hydrated[1].seq, 4);

    // Projecting produces request -> updates -> folded turn-failure notice -> request.
    let items = project_condensed_timeline(&metas, &TimelineSessionContext::default());
    assert_eq!(items.len(), 4);
    assert!(matches!(
        items[0],
        ProjectedTimelineItem::Request { start_seq: 0, .. }
    ));
    assert!(matches!(
        items[1],
        ProjectedTimelineItem::Updates {
            start_seq: 1,
            end_seq: 1,
            ..
        }
    ));
    match &items[2] {
        ProjectedTimelineItem::Notice {
            start_seq,
            end_seq,
            notice_kind,
            failure_run,
            ..
        } => {
            assert_eq!((*start_seq, *end_seq), (2, 3));
            assert_eq!(*notice_kind, "turn-failure");
            assert_eq!(failure_run.as_ref().unwrap().folded_echo_count, 1);
        }
        other => panic!("expected turn-failure notice, got {other:?}"),
    }
    assert!(matches!(
        items[3],
        ProjectedTimelineItem::Request { start_seq: 4, .. }
    ));
}

#[tokio::test]
async fn timeline_meta_lazy_backfill_version_bump_and_trigger_invalidation() {
    let db = TempDb::new();
    let store = Store::open(&db.path).await.unwrap();
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .unwrap();
    let agent_id = AgentId::from("agent-02230000-0000-0000-0000-000000000002");
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws_id))
        .await
        .unwrap();

    store
        .append_agent_message(
            &agent_id,
            "user",
            &json!([{"type": "text", "text": "First prompt"}]),
            "2026-12-10T10:10:00Z",
        )
        .await
        .unwrap();
    store
        .append_agent_message(
            &agent_id,
            "assistant",
            &json!([{"type": "text", "text": "Timeout error"}]),
            "2026-12-10T10:10:05Z",
        )
        .await
        .unwrap();
    store
        .append_agent_message(
            &agent_id,
            "system",
            &json!([{"type": "text", "text": "Provider failed: Timeout error", "meta": {"kind": "turn-failure"}}]),
            "2026-12-10T10:10:06Z",
        )
        .await
        .unwrap();

    // Simulate a legacy database upgraded from pre-0223 (empty side table).
    sqlx::query("DELETE FROM agent_message_timeline_meta WHERE agent_id = ?")
        .bind(&agent_id.0)
        .execute(store.write_pool())
        .await
        .unwrap();

    let backfilled = store.ensure_agent_timeline_meta(&agent_id).await.unwrap();
    assert_eq!(backfilled, 3);
    assert_eq!(
        store.ensure_agent_timeline_meta(&agent_id).await.unwrap(),
        0
    );

    let metas = store
        .get_agent_timeline_meta_range(&agent_id, 0, 2)
        .await
        .unwrap();
    assert_eq!(metas.len(), 3);
    assert!(metas[1].has_flag(timeline_flags::IS_FAILURE_ECHO));

    // Simulate a classifier_version bump on row 0: only stale rows re-backfill.
    sqlx::query(
        "UPDATE agent_message_timeline_meta SET classifier_version = ? \
         WHERE agent_id = ? AND seq = 0",
    )
    .bind(TIMELINE_CLASSIFIER_VERSION - 1)
    .bind(&agent_id.0)
    .execute(store.write_pool())
    .await
    .unwrap();
    assert_eq!(
        store.ensure_agent_timeline_meta(&agent_id).await.unwrap(),
        1
    );

    // Direct UPDATE on agent_message invalidates its derived meta row via trigger.
    sqlx::query("UPDATE agent_message SET content = ? WHERE agent_id = ? AND seq = 0")
        .bind(r#"[{"type":"text","text":"Edited prompt"}]"#)
        .bind(&agent_id.0)
        .execute(store.write_pool())
        .await
        .unwrap();
    let after_update = store
        .get_agent_timeline_meta_range(&agent_id, 0, 0)
        .await
        .unwrap();
    assert!(after_update.is_empty());
    assert_eq!(
        store.ensure_agent_timeline_meta(&agent_id).await.unwrap(),
        1
    );

    // Truncating the NoticeTurnFailure at seq=2 clears IS_FAILURE_ECHO on seq=1 via trigger.
    store
        .truncate_agent_messages_from(&agent_id, 2)
        .await
        .unwrap();
    let after_notice_delete = store
        .get_agent_timeline_meta_range(&agent_id, 0, 5)
        .await
        .unwrap();
    assert_eq!(after_notice_delete.len(), 2);
    assert!(
        !after_notice_delete[1].has_flag(timeline_flags::IS_FAILURE_ECHO),
        "deleting NoticeTurnFailure must clear stale IS_FAILURE_ECHO on seq - 1"
    );

    // Truncating removes derived rows via AFTER DELETE trigger.
    store
        .truncate_agent_messages_from(&agent_id, 1)
        .await
        .unwrap();
    let remaining = store
        .get_agent_timeline_meta_range(&agent_id, 0, 5)
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].seq, 0);
}

#[tokio::test]
async fn timeline_meta_promotes_only_initial_agent_message_for_top_level_agent() {
    let db = TempDb::new();
    let store = Store::open(&db.path).await.unwrap();
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .unwrap();
    let agent_id = AgentId::from("agent-02230000-0000-0000-0000-000000000099");
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws_id))
        .await
        .unwrap();

    // seq 0: initial kickoff from another agent on a parentless top-level agent
    store
        .append_agent_message_with_metadata(
            &agent_id,
            "user",
            &json!([{"type": "text", "text": "Build Engine v1.1"}]),
            Some(&json!({"type": "agent_message", "fromAgentId": "agent-sponsor", "fromAgentName": "Spec PM"})),
            "2026-12-10T10:00:00Z",
        )
        .await
        .unwrap();
    // seq 1: assistant reply
    store
        .append_agent_message(
            &agent_id,
            "assistant",
            &json!([{"type": "text", "text": "Working on Engine v1.1."}]),
            "2026-12-10T10:00:02Z",
        )
        .await
        .unwrap();
    // seq 2: later message from the same sponsor stays an update, not a request
    store
        .append_agent_message_with_metadata(
            &agent_id,
            "user",
            &json!([{"type": "text", "text": "Status check"}]),
            Some(&json!({"type": "agent_message", "fromAgentId": "agent-sponsor", "fromAgentName": "Spec PM"})),
            "2026-12-10T10:00:10Z",
        )
        .await
        .unwrap();

    let metas = store
        .get_agent_timeline_meta_range(&agent_id, 0, 2)
        .await
        .unwrap();
    assert_eq!(metas[0].entry_kind, TimelineEntryKind::ParentRequest);
    assert_eq!(metas[1].entry_kind, TimelineEntryKind::Assistant);
    assert_eq!(metas[2].entry_kind, TimelineEntryKind::AutoAgent);
    assert_eq!(
        store
            .find_agent_timeline_request_seqs_before(&agent_id, 3, 10)
            .await
            .unwrap(),
        vec![0]
    );
}
