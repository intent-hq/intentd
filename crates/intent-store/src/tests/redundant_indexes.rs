//! Regression tests verifying that the four redundant left-prefix indexes
//! (`idx_diffs_ws`, `idx_note_workspace`, `idx_note_line_attribution_workspace`,
//! `idx_task_agent_link_workspace`) are dropped by migration and that every
//! workspace-scoped query on those four tables still uses a covering index after
//! `ANALYZE`.

use intent_core::{
    now_iso, ContentType, LineAttributionData, Note, NoteId, NoteMetadata, NoteVisibility,
    TaskAgentLink, WorkspaceId,
};
use sqlx::Row;

use super::{sample_workspace, TempDb};
use crate::{NewDiff, Store};

const DROPPED_INDEXES: [&str; 4] = [
    "idx_diffs_ws",
    "idx_note_workspace",
    "idx_note_line_attribution_workspace",
    "idx_task_agent_link_workspace",
];

async fn explain_details(store: &Store, sql: &str, binds: &[&str]) -> Vec<String> {
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
    for b in binds {
        query = query.bind(*b);
    }
    query
        .fetch_all(store.write_pool())
        .await
        .unwrap_or_else(|e| panic!("EXPLAIN QUERY PLAN failed for `{sql}`: {e}"))
        .iter()
        .map(|row| row.get::<String, _>("detail"))
        .collect()
}

#[track_caller]
fn assert_uses_index(label: &str, details: &[String], expected_any: &[&str]) {
    assert!(
        details
            .iter()
            .any(|d| expected_any.iter().any(|idx| d.contains(idx))),
        "{label}: expected plan to use one of {expected_any:?}, got: {details:?}"
    );
    assert!(
        !details
            .iter()
            .any(|d| d.starts_with("SCAN ") && !d.contains("USING ")),
        "{label}: unexpected full table scan in plan: {details:?}"
    );
}

#[tokio::test]
async fn redundant_workspace_indexes_are_dropped_and_queries_keep_using_indexes() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    // 1. All four redundant indexes must be absent from sqlite_master.
    for index_name in DROPPED_INDEXES {
        let present: Option<String> =
            sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'index' AND name = ?")
                .bind(index_name)
                .fetch_optional(store.read_pool())
                .await
                .expect("check sqlite_master");
        assert!(
            present.is_none(),
            "redundant index `{index_name}` must be dropped"
        );
    }

    // 2. Seed multi-workspace rows so ANALYZE has realistic cardinality across
    //    workspaces and the planner must choose a real index over a table scan.
    let ts = now_iso();
    for ws_idx in 0..12 {
        let ws_id = WorkspaceId::from(format!("ws-{ws_idx}"));
        store
            .insert_workspace(&sample_workspace(&ws_id, &format!("WS {ws_idx}"), false))
            .await
            .expect("insert workspace");

        for item_idx in 0..15 {
            let note_id = NoteId::from(format!("n-{item_idx}"));
            let note = Note {
                id: note_id.clone(),
                workspace_id: ws_id.clone(),
                title: format!("Note {item_idx}"),
                content: format!("Body {item_idx}"),
                content_type: ContentType::Markdown,
                tags: vec![],
                is_pinned: false,
                is_archived: false,
                is_default: false,
                parent_id: None,
                visibility: NoteVisibility::Workspace,
                metadata: NoteMetadata::default(),
                created_at: ts.clone(),
                updated_at: ts.clone(),
                rev: 0,
            };
            store.insert_note(&note).await.expect("insert note");

            store
                .upsert_note_line_attribution(&LineAttributionData {
                    note_id: note_id.clone(),
                    workspace_id: ws_id.clone(),
                    computed_at: ts.clone(),
                    attributions: std::collections::BTreeMap::new(),
                })
                .await
                .expect("upsert note_line_attribution");

            store
                .upsert_diff(&NewDiff {
                    workspace_id: ws_id.clone(),
                    file_path: format!("src/file_{item_idx}.rs"),
                    staged: false,
                    old_content: None,
                    new_content: Some("fn main() {}".to_string()),
                    hunks_json: "[]".to_string(),
                })
                .await
                .expect("upsert diff");

            store
                .upsert_task_agent_link(&TaskAgentLink {
                    workspace_id: ws_id.clone(),
                    note_id,
                    task_key: format!("task-{item_idx}"),
                    task_text: format!("Task {item_idx}"),
                    agent_id: format!("agent-{}", item_idx % 3),
                    created_at: i64::from(item_idx),
                })
                .await
                .expect("upsert task_agent_link");
        }
    }

    sqlx::query("ANALYZE")
        .execute(store.write_pool())
        .await
        .expect("analyze");

    // 3. Verify EXPLAIN QUERY PLAN for representative queries on each table.

    // --- diffs (covered by UNIQUE(workspace_id, file_path, staged) -> sqlite_autoindex_diffs_2)
    let diffs_list = explain_details(
        &store,
        "EXPLAIN QUERY PLAN SELECT id, workspace_id, file_path, staged, old_content, new_content, \
         hunks_json, created_at, updated_at FROM diffs WHERE workspace_id = ? ORDER BY created_at",
        &["ws-0"],
    )
    .await;
    assert_uses_index(
        "diffs::list_diffs",
        &diffs_list,
        &["sqlite_autoindex_diffs_2"],
    );

    let diffs_delete = explain_details(
        &store,
        "EXPLAIN QUERY PLAN DELETE FROM diffs WHERE rowid IN \
         (SELECT rowid FROM diffs WHERE workspace_id = ? LIMIT 100)",
        &["ws-0"],
    )
    .await;
    assert_uses_index(
        "diffs::workspace_delete_batch",
        &diffs_delete,
        &["sqlite_autoindex_diffs_2"],
    );

    // --- note (covered by idx_note_workspace_updated_at(workspace_id, updated_at))
    let note_list = explain_details(
        &store,
        "EXPLAIN QUERY PLAN SELECT id, workspace_id, title FROM note \
         WHERE workspace_id = ? ORDER BY created_at",
        &["ws-0"],
    )
    .await;
    assert_uses_index(
        "note::list_notes",
        &note_list,
        &["idx_note_workspace_updated_at"],
    );

    let note_spec_or_task = explain_details(
        &store,
        "EXPLAIN QUERY PLAN SELECT id, workspace_id, title, task_json FROM note \
         WHERE workspace_id = ?1 AND (id = 'spec' OR task_json IS NOT NULL)",
        &["ws-0"],
    )
    .await;
    assert_uses_index(
        "note::spec_and_task_notes",
        &note_spec_or_task,
        &[
            "idx_note_workspace_updated_at",
            "idx_note_task",
            "sqlite_autoindex_note_1",
        ],
    );

    let note_stray_spec = explain_details(
        &store,
        "EXPLAIN QUERY PLAN SELECT id, title, tags FROM note \
         WHERE workspace_id = ? AND id != 'spec' AND parent_id IS NULL \
           AND task_json IS NULL AND is_archived = 0 AND LOWER(TRIM(title)) = 'spec' LIMIT 2",
        &["ws-0"],
    )
    .await;
    assert_uses_index(
        "note::adopt_stray_spec_note",
        &note_stray_spec,
        &["idx_note_workspace_updated_at"],
    );

    let note_delete = explain_details(
        &store,
        "EXPLAIN QUERY PLAN DELETE FROM note WHERE rowid IN \
         (SELECT rowid FROM note WHERE workspace_id = ? LIMIT 100)",
        &["ws-0"],
    )
    .await;
    assert_uses_index(
        "note::workspace_delete_batch",
        &note_delete,
        &["idx_note_workspace_updated_at"],
    );

    // --- note_line_attribution (covered by PK(workspace_id, note_id) -> sqlite_autoindex_note_line_attribution_1)
    let nla_get = explain_details(
        &store,
        "EXPLAIN QUERY PLAN SELECT workspace_id, computed_at, attributions_json \
         FROM note_line_attribution WHERE note_id = ? AND workspace_id = ?",
        &["n-0", "ws-0"],
    )
    .await;
    assert_uses_index(
        "note_line_attribution::get",
        &nla_get,
        &["sqlite_autoindex_note_line_attribution_1"],
    );

    let nla_delete = explain_details(
        &store,
        "EXPLAIN QUERY PLAN DELETE FROM note_line_attribution WHERE rowid IN \
         (SELECT rowid FROM note_line_attribution WHERE workspace_id = ? LIMIT 100)",
        &["ws-0"],
    )
    .await;
    assert_uses_index(
        "note_line_attribution::workspace_delete_batch",
        &nla_delete,
        &["sqlite_autoindex_note_line_attribution_1"],
    );

    let nla_transfer = explain_details(
        &store,
        "EXPLAIN QUERY PLAN SELECT note_id, workspace_id, computed_at, attributions_json \
         FROM note_line_attribution WHERE workspace_id = ?",
        &["ws-0"],
    )
    .await;
    assert_uses_index(
        "note_line_attribution::transfer_export",
        &nla_transfer,
        &["sqlite_autoindex_note_line_attribution_1"],
    );

    // --- task_agent_link (covered by PK(workspace_id, note_id, task_key) -> sqlite_autoindex_task_agent_link_1
    //     or idx_task_agent_link_agent(workspace_id, agent_id))
    let tal_list = explain_details(
        &store,
        "EXPLAIN QUERY PLAN SELECT workspace_id, note_id, task_key, task_text, agent_id, created_at \
         FROM task_agent_link WHERE workspace_id = ? ORDER BY created_at, note_id, task_key",
        &["ws-0"],
    )
    .await;
    assert_uses_index(
        "task_agent_link::list",
        &tal_list,
        &[
            "sqlite_autoindex_task_agent_link_1",
            "idx_task_agent_link_agent",
        ],
    );

    let tal_delete = explain_details(
        &store,
        "EXPLAIN QUERY PLAN DELETE FROM task_agent_link WHERE rowid IN \
         (SELECT rowid FROM task_agent_link WHERE workspace_id = ? LIMIT 100)",
        &["ws-0"],
    )
    .await;
    assert_uses_index(
        "task_agent_link::workspace_delete_batch",
        &tal_delete,
        &[
            "sqlite_autoindex_task_agent_link_1",
            "idx_task_agent_link_agent",
        ],
    );
}
