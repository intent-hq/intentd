//! Persisted per-agent context state (intent-hq/intent#10787): latest-wins
//! upsert, a compact flag without usage, idempotent delete, and the row goes
//! with the agent.
use super::*;
use crate::{AgentContextUsageRow, StoredContextUsage};

#[tokio::test]
async fn context_usage_is_latest_wins_and_follows_the_agent() {
    let db = TempDb::new();
    let store = Store::open(&db.path).await.unwrap();
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .unwrap();
    let agent_id = AgentId::from("agent-10787000-0000-0000-0000-000000000000");
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws_id))
        .await
        .unwrap();

    let commands_only = AgentContextUsageRow {
        agent_id: agent_id.clone(),
        usage: None,
        compactable: true,
    };
    store
        .upsert_agent_context_usage(&commands_only)
        .await
        .unwrap();
    assert_eq!(
        store.list_agent_context_usages().await.unwrap(),
        vec![commands_only.clone()]
    );

    let with_usage = AgentContextUsageRow {
        usage: Some(StoredContextUsage {
            used: 352_000,
            size: 1_000_000,
            updated_at: "2026-12-06T10:00:00Z".into(),
        }),
        ..commands_only
    };
    store.upsert_agent_context_usage(&with_usage).await.unwrap();
    assert_eq!(
        store.list_agent_context_usages().await.unwrap(),
        vec![with_usage.clone()]
    );

    store.delete_agent_context_usage(&agent_id).await.unwrap();
    assert!(store.list_agent_context_usages().await.unwrap().is_empty());
    store.delete_agent_context_usage(&agent_id).await.unwrap();

    store.upsert_agent_context_usage(&with_usage).await.unwrap();
    store.delete_agent_session(&ws_id, &agent_id).await.unwrap();
    assert!(store.list_agent_context_usages().await.unwrap().is_empty());
}
