//! Regression tests verifying that the four redundant left-prefix indexes
//! (`idx_diffs_ws`, `idx_note_workspace`, `idx_note_line_attribution_workspace`,
//! `idx_task_agent_link_workspace`) are absent from Postgres `0001_schema.sql`
//! and that every workspace-scoped query on those four tables still uses a
//! covering index after `ANALYZE`.

use intent_core::{
    now_iso, ContentType, LineAttributionData, Note, NoteId, NoteMetadata, NoteVisibility,
    TaskAgentLink, Workspace, WorkspaceId,
};
use intent_store::postgres::PgPool;
use intent_store::NewDiff;

use crate::harness::{open, test_db};

const DROPPED_INDEXES: [&str; 4] = [
    "idx_diffs_ws",
    "idx_note_workspace",
    "idx_note_line_attribution_workspace",
    "idx_task_agent_link_workspace",
];

fn sample_workspace(id: &WorkspaceId, name: &str) -> Workspace {
    let ts = now_iso();
    Workspace {
        id: id.clone(),
        title: name.to_string(),
        branch: "main".into(),
        created_at: ts.clone(),
        updated_at: ts,
        ..Default::default()
    }
}

async fn explain_lines(pool: &PgPool, sql: &str, binds: &[&str]) -> Vec<String> {
    let mut query = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql));
    for b in binds {
        query = query.bind(*b);
    }
    query
        .fetch_all(pool)
        .await
        .unwrap_or_else(|e| panic!("EXPLAIN failed for `{sql}`: {e}"))
}

#[track_caller]
fn assert_uses_index(label: &str, lines: &[String], expected_any: &[&str]) {
    let joined = lines.join("\n");
    assert!(
        expected_any.iter().any(|idx| joined.contains(idx)),
        "{label}: expected plan to use one of {expected_any:?}, got:\n{joined}"
    );
    assert!(
        !lines.iter().any(|l| l.contains("Seq Scan")),
        "{label}: unexpected Seq Scan in plan:\n{joined}"
    );
}

#[tokio::test]
async fn redundant_workspace_indexes_are_absent_and_queries_keep_using_indexes() {
    let Some(db) = test_db(false).await else {
        return;
    };

    // 1. All four redundant indexes must be absent from pg_indexes.
    for index_name in DROPPED_INDEXES {
        let present: Option<String> = sqlx::query_scalar(
            "SELECT indexname FROM pg_indexes WHERE schemaname = 'public' AND indexname = $1",
        )
        .bind(index_name)
        .fetch_optional(&db.admin)
        .await
        .expect("check pg_indexes");
        assert!(
            present.is_none(),
            "redundant index `{index_name}` must not exist in Postgres schema"
        );
    }

    // 2. Seed enough multi-workspace rows across 20 workspaces so Postgres
    //    naturally chooses index scans after ANALYZE without disabling seqscan.
    let tenant = "tenant-idx-plan";
    let store = open(&db, tenant).await;
    let ts = now_iso();
    for ws_idx in 0..20 {
        let ws_id = WorkspaceId::from(format!("ws-{ws_idx}"));
        store
            .insert_workspace(&sample_workspace(&ws_id, &format!("WS {ws_idx}")))
            .await
            .expect("insert workspace");

        for item_idx in 0..25 {
            let note_id = NoteId::from(format!("n-{item_idx}"));
            let note = Note {
                id: note_id.clone(),
                workspace_id: ws_id.clone(),
                title: format!("Note {item_idx}"),
                content: format!("Body {item_idx} padding to give realistic heap pages"),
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

    sqlx::query("ANALYZE diffs, note, note_line_attribution, task_agent_link")
        .execute(&db.admin)
        .await
        .expect("analyze tables");

    // 3. Verify EXPLAIN for representative queries on each table.

    // --- diffs (covered by UNIQUE (tenant_id, workspace_id, file_path, staged))
    let diffs_list = explain_lines(
        &db.admin,
        "EXPLAIN SELECT id, workspace_id, file_path, staged, old_content, new_content, \
         hunks_json, created_at, updated_at FROM diffs \
         WHERE tenant_id = $1 AND workspace_id = $2 ORDER BY created_at COLLATE \"C\", row_seq",
        &[tenant, "ws-0"],
    )
    .await;
    assert_uses_index(
        "pg diffs::list_diffs",
        &diffs_list,
        &["diffs_tenant_id_workspace_id_file_path_staged_key"],
    );

    let diffs_purge = explain_lines(
        &db.admin,
        "EXPLAIN DELETE FROM diffs WHERE tenant_id = $1 AND workspace_id = $2 \
         AND id IN (SELECT d.id FROM diffs d WHERE d.tenant_id = $1 AND d.workspace_id = $2 LIMIT 100)",
        &[tenant, "ws-0"],
    )
    .await;
    assert_uses_index(
        "pg diffs::purge_batch",
        &diffs_purge,
        &["diffs_tenant_id_workspace_id_file_path_staged_key"],
    );

    // --- note (covered by idx_note_workspace_updated_at (tenant_id, workspace_id, updated_at))
    let note_list = explain_lines(
        &db.admin,
        "EXPLAIN SELECT id, workspace_id, title FROM note \
         WHERE tenant_id = $1 AND workspace_id = $2 ORDER BY created_at COLLATE \"C\", row_seq",
        &[tenant, "ws-0"],
    )
    .await;
    assert_uses_index(
        "pg note::list_notes",
        &note_list,
        &["idx_note_workspace_updated_at"],
    );

    let note_max_updated = explain_lines(
        &db.admin,
        "EXPLAIN SELECT MAX(updated_at COLLATE \"C\") FROM note \
         WHERE tenant_id = $1 AND workspace_id = $2",
        &[tenant, "ws-0"],
    )
    .await;
    assert_uses_index(
        "pg note::max_note_updated_at",
        &note_max_updated,
        &["idx_note_workspace_updated_at"],
    );

    let note_stray_spec = explain_lines(
        &db.admin,
        "EXPLAIN SELECT id, title, tags FROM note \
         WHERE tenant_id = $1 AND workspace_id = $2 AND id <> 'spec' AND parent_id IS NULL \
           AND task_json IS NULL AND is_archived = 0 AND LOWER(BTRIM(title)) = 'spec' LIMIT 2",
        &[tenant, "ws-0"],
    )
    .await;
    assert_uses_index(
        "pg note::adopt_stray_spec_note",
        &note_stray_spec,
        &["idx_note_workspace_updated_at"],
    );

    let note_purge = explain_lines(
        &db.admin,
        "EXPLAIN DELETE FROM note WHERE tenant_id = $1 AND workspace_id = $2 \
         AND id IN (SELECT n.id FROM note n WHERE n.tenant_id = $1 AND n.workspace_id = $2 LIMIT 100)",
        &[tenant, "ws-0"],
    )
    .await;
    assert_uses_index(
        "pg note::purge_batch",
        &note_purge,
        &["idx_note_workspace_updated_at"],
    );

    // --- note_line_attribution (covered by note_line_attribution_pkey (tenant_id, workspace_id, note_id))
    let nla_get = explain_lines(
        &db.admin,
        "EXPLAIN SELECT workspace_id, computed_at, attributions_json \
         FROM note_line_attribution WHERE tenant_id = $1 AND note_id = $2 AND workspace_id = $3",
        &[tenant, "n-0", "ws-0"],
    )
    .await;
    assert_uses_index(
        "pg note_line_attribution::get",
        &nla_get,
        &["note_line_attribution_pkey"],
    );

    let nla_purge = explain_lines(
        &db.admin,
        "EXPLAIN DELETE FROM note_line_attribution WHERE tenant_id = $1 AND workspace_id = $2 \
         AND note_id IN (SELECT la.note_id FROM note_line_attribution la \
           WHERE la.tenant_id = $1 AND la.workspace_id = $2 LIMIT 100)",
        &[tenant, "ws-0"],
    )
    .await;
    assert_uses_index(
        "pg note_line_attribution::purge_batch",
        &nla_purge,
        &["note_line_attribution_pkey"],
    );

    let nla_transfer = explain_lines(
        &db.admin,
        "EXPLAIN SELECT note_id, workspace_id, computed_at, attributions_json \
         FROM note_line_attribution WHERE tenant_id = $1 AND workspace_id = $2",
        &[tenant, "ws-0"],
    )
    .await;
    assert_uses_index(
        "pg note_line_attribution::transfer_export",
        &nla_transfer,
        &["note_line_attribution_pkey"],
    );

    // --- task_agent_link (covered by task_agent_link_pkey (tenant_id, workspace_id, note_id, task_key)
    //     or idx_task_agent_link_agent (tenant_id, workspace_id, agent_id))
    let tal_list = explain_lines(
        &db.admin,
        "EXPLAIN SELECT workspace_id, note_id, task_key, task_text, agent_id, created_at \
         FROM task_agent_link WHERE tenant_id = $1 AND workspace_id = $2 \
         ORDER BY created_at, note_id COLLATE \"C\", task_key COLLATE \"C\"",
        &[tenant, "ws-0"],
    )
    .await;
    assert_uses_index(
        "pg task_agent_link::list",
        &tal_list,
        &["task_agent_link_pkey", "idx_task_agent_link_agent"],
    );

    let tal_purge = explain_lines(
        &db.admin,
        "EXPLAIN DELETE FROM task_agent_link WHERE tenant_id = $1 AND workspace_id = $2 \
         AND (note_id, task_key) IN (SELECT l.note_id, l.task_key FROM task_agent_link l \
           WHERE l.tenant_id = $1 AND l.workspace_id = $2 LIMIT 100)",
        &[tenant, "ws-0"],
    )
    .await;
    assert_uses_index(
        "pg task_agent_link::purge_batch",
        &tal_purge,
        &["task_agent_link_pkey", "idx_task_agent_link_agent"],
    );
}
