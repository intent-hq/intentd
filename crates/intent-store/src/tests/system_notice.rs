//! In-place `system` notice rewrite (intent-hq/intent#10787): the row keeps
//! its id and seq, and only `system` rows of the named agent change.
use super::*;
use serde_json::json;

#[tokio::test]
async fn system_notice_updates_in_place_and_only_system_rows() {
    let db = TempDb::new();
    let store = Store::open(&db.path).await.unwrap();
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .unwrap();
    let agent_id = AgentId::from("agent-10787001-0000-0000-0000-000000000000");
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws_id))
        .await
        .unwrap();
    let before = store
        .get_agent_session_summary(&agent_id)
        .await
        .unwrap()
        .updated_at
        .clone();
    let running = json!([{ "type": "text", "text": "Compacting context…" }]);
    let notice = store
        .append_agent_message_with_metadata(
            &agent_id,
            "system",
            &running,
            Some(&json!({ "type": "context_compaction", "status": "running" })),
            "2026-12-06T00:00:00Z",
        )
        .await
        .unwrap();
    // The notice is not activity: the session's `updatedAt` (served as
    // `lastActivity`) stays put.
    let session = store.get_agent_session_summary(&agent_id).await.unwrap();
    assert_eq!(
        session.updated_at, before,
        "a notice append never advances updatedAt"
    );
    let user = store
        .append_agent_message(
            &agent_id,
            "user",
            &json!([{ "type": "text", "text": "hi" }]),
            "2026-12-06T00:00:01Z",
        )
        .await
        .unwrap();

    let done = json!([{ "type": "text", "text": "Context compacted." }]);
    let meta = json!({ "type": "context_compaction", "status": "completed", "usedAfter": 8122 });
    assert!(store
        .update_agent_system_notice(&agent_id, &notice.id, &done, &meta)
        .await
        .unwrap());
    let row = store
        .get_agent_message_by_id(&agent_id, &notice.id)
        .await
        .unwrap()
        .expect("notice row");
    assert_eq!(row.seq, notice.seq, "updated in place");
    assert_eq!(
        store
            .get_agent_session_summary(&agent_id)
            .await
            .unwrap()
            .updated_at
            .clone(),
        before,
        "a notice rewrite never advances updatedAt"
    );
    assert_eq!(row.content[0]["text"], "Context compacted.");
    assert_eq!(row.metadata.as_ref().unwrap()["status"], "completed");

    // A user row and another agent's id are never rewritten.
    assert!(!store
        .update_agent_system_notice(&agent_id, &user.id, &done, &meta)
        .await
        .unwrap());
    let other = AgentId::from("agent-10787002-0000-0000-0000-000000000000");
    assert!(!store
        .update_agent_system_notice(&other, &notice.id, &done, &meta)
        .await
        .unwrap());
    let user_row = store
        .get_agent_message_by_id(&agent_id, &user.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(user_row.content[0]["text"], "hi");
}
