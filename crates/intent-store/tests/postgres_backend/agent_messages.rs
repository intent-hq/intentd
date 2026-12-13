//! Agent messages, payloads, paging, projections, unread probes, search and
//! monitor provenance on both backends. Sessions are not on the Postgres
//! store yet, so every run seeds its `agent_session` rows with SQL. Bodies use
//! fixed ids, leave their rows behind and assert exact values from an empty
//! start, so a Postgres statement without its tenant filter fails the
//! subject run; the decoy snapshot catches writes that cross tenants.

use std::collections::{HashMap, HashSet};

use base64::Engine as _;
use intent_core::{AgentId, AgentListRowScope, Workspace, WorkspaceId};
use intent_store::{
    PrunedToolField, ReplaceMessage, Store, UsageMessageOrigin, UserMessageIndexPageRequest,
};
use serde_json::{json, Value};

use crate::harness::{admin_write, exec, TestDb};

const WS: &str = "__chief__";
/// An archived workspace, for the search ranking penalty.
const ARCHIVED_WS: &str = "ws-arch";

/// `(id, workspace, parent, is_background, metadata, created_at)`.
type Session = (
    &'static str,
    &'static str,
    Option<&'static str>,
    i64,
    Option<&'static str>,
    &'static str,
);

const SESSIONS: &[Session] = &[
    ("a1", WS, None, 0, None, "2026-01-01T00:00:00Z"),
    (
        "a2",
        WS,
        None,
        0,
        Some(r#"{"lastSeenMessageId":"x"}"#),
        "2026-01-02T00:00:00Z",
    ),
    ("c1", WS, Some("a1"), 0, None, "2026-01-03T00:00:00Z"),
    ("bg", WS, None, 1, None, "2026-01-04T00:00:00Z"),
    ("z1", ARCHIVED_WS, None, 0, None, "2026-01-05T00:00:00Z"),
];

fn session_values(tenant: Option<&str>) -> String {
    SESSIONS
        .iter()
        .map(|(id, workspace, parent, bg, metadata, at)| {
            let lit = |v: Option<&str>| v.map_or("NULL".to_owned(), |v| format!("'{v}'"));
            let tenant = tenant.map_or(String::new(), |t| format!("'{t}', "));
            format!(
                "({tenant}'{id}', '{workspace}', 'Agent {id}', 'idle', '{at}', '{at}', \
                 'model-{id}', {}, {bg}, {})",
                lit(*parent),
                lit(*metadata)
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

const SESSION_COLUMNS: &str =
    "id, workspace_id, name, status, created_at, updated_at, model, parent_agent_id, \
     is_background, metadata";

/// The archived workspace, through the (ported) workspace store.
async fn seed_workspace(store: &Store) {
    store
        .insert_workspace(&Workspace {
            id: WorkspaceId(ARCHIVED_WS.into()),
            title: "Archived".into(),
            branch: "main".into(),
            archived: true,
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            ..Default::default()
        })
        .await
        .expect("seed archived workspace");
}

async fn seed_sqlite(store: &Store) {
    seed_workspace(store).await;
    let sql = format!(
        "INSERT INTO agent_session ({SESSION_COLUMNS}) VALUES {}",
        session_values(None)
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(store.write_pool())
        .await
        .expect("seed sqlite sessions");
}

async fn seed_postgres(db: &TestDb, store: &Store, tenant: &str) {
    seed_workspace(store).await;
    admin_write(
        &db.admin,
        tenant,
        format!(
            "INSERT INTO agent_session (tenant_id, {SESSION_COLUMNS}) VALUES {}",
            session_values(Some(tenant))
        ),
    )
    .await;
}

/// `agent_usage_cell` message counts of one agent, `(model, human, agent)`.
async fn usage_cells(store: &Store, db: Option<&TestDb>, tenant: &str) -> Vec<(String, i64, i64)> {
    let sql = "SELECT model, human_messages, agent_messages FROM agent_usage_cell \
               WHERE agent_id = 'a1' ORDER BY model";
    match db {
        None => sqlx::query_as(sql).fetch_all(store.read_pool()).await,
        Some(db) => {
            sqlx::query_as(
                "SELECT model, human_messages, agent_messages FROM agent_usage_cell \
                 WHERE tenant_id = $1 AND agent_id = 'a1' ORDER BY model",
            )
            .bind(tenant)
            .fetch_all(&db.admin)
            .await
        }
    }
    .expect("read usage cells")
}

/// [`parity_test!`] with the sessions seeded before each run. `$db` is
/// `None` on `SQLite` and the test database on Postgres.
macro_rules! message_test {
    ($name:ident, |$store:ident, $tenant:ident| $body:block) => {
        message_test!($name, |$store, $tenant, _db| $body);
    };
    ($name:ident, |$store:ident, $tenant:ident, $db:ident| $body:block) => {
        $crate::harness::parity_test!($name, |$store, $tenant, $db| {
            match $db {
                None => seed_sqlite(&$store).await,
                Some(db) => seed_postgres(db, &$store, $tenant).await,
            }
            $body
        });
    };
}

fn agent(id: &str) -> AgentId {
    AgentId(id.into())
}

fn ws() -> WorkspaceId {
    WorkspaceId(WS.into())
}

fn text(t: &str) -> Value {
    json!([{ "type": "text", "text": t }])
}

fn ids(messages: &[intent_core::AgentMessage]) -> Vec<&str> {
    messages.iter().map(|m| m.id.as_str()).collect()
}

/// A `tool_use` block whose input is past the inline limit, so it is
/// stored in `agent_message_payload`.
fn heavy_tool_use(tenant: &str) -> Value {
    json!({
        "type": "tool_use",
        "id": "tu1",
        "name": "write",
        "input": { "body": format!("{tenant} {}", "x".repeat(20_000)) },
    })
}

/// Base64 PNG of noise, past the slim budget, so it gets a thumbnail.
fn noise_png_base64(width: u32, height: u32) -> String {
    let img = image::RgbImage::from_fn(width, height, |x, y| {
        let v = u8::try_from(x.wrapping_mul(31).wrapping_add(y.wrapping_mul(17)) % 251).unwrap();
        image::Rgb([v, v.wrapping_add(97), v.wrapping_add(193)])
    });
    let mut buf = Vec::new();
    image::DynamicImage::ImageRgb8(img)
        .write_to(&mut std::io::Cursor::new(&mut buf), image::ImageFormat::Png)
        .expect("encode test png");
    base64::engine::general_purpose::STANDARD.encode(&buf)
}

// A turn that ended before any output leaves an empty `[]` row: not an
// answer on either backend; a later real answer is.
message_test!(empty_assistant_row_is_not_an_answer, |store, _tenant| {
    let c1 = agent("c1");
    store
        .append_agent_message(&c1, "user", &text("q"), "2026-02-01T00:00:00Z")
        .await
        .unwrap();
    store
        .append_agent_message(&c1, "assistant", &json!([]), "2026-02-01T00:00:01Z")
        .await
        .unwrap();
    assert!(!store.agent_has_assistant_message(&c1).await.unwrap());
    store
        .append_agent_message(&c1, "assistant", &text("a"), "2026-02-01T00:00:02Z")
        .await
        .unwrap();
    assert!(store.agent_has_assistant_message(&c1).await.unwrap());
});

message_test!(messages_append_read_and_page, |store, tenant| {
    let a1 = agent("a1");
    assert_eq!(store.count_agent_messages(&a1).await.unwrap(), 0);
    assert!(store
        .get_agent_messages(&a1, None)
        .await
        .unwrap()
        .is_empty());
    assert!(!store.agent_has_assistant_message(&a1).await.unwrap());
    assert!(store
        .persisted_queue_message_ids(&a1)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        store.get_workspace_message_watermark(&ws()).await.unwrap(),
        0
    );

    let meta = json!({
        "type": "chat",
        "extra": tenant,
        "queueInfo": { "queuedMessageId": "q1", "waitedMs": 5 },
    });
    let m1 = store
        .append_agent_message_with_id(
            &a1,
            "m1",
            "user",
            &text(&format!("hello {tenant}")),
            Some(&meta),
            "2026-02-01T00:00:00Z",
        )
        .await
        .unwrap();
    assert_eq!((m1.seq, m1.metadata.as_ref()), (0, Some(&meta)));
    store
        .append_agent_message_with_provenance(
            &a1,
            "m2",
            "assistant",
            &text("answer"),
            None,
            "2026-02-01T00:00:01Z",
            UsageMessageOrigin::Agent,
        )
        .await
        .unwrap();
    let sys = store
        .append_agent_message_with_metadata(
            &a1,
            "system",
            &json!("note"),
            None,
            "2026-02-01T00:00:02Z",
        )
        .await
        .unwrap();
    assert_eq!(sys.seq, 2);
    assert!(store.agent_has_assistant_message(&a1).await.unwrap());
    assert!(store
        .agent_has_assistant_after_last_user(&a1)
        .await
        .unwrap());
    store
        .append_agent_message_with_id(
            &a1,
            "m4",
            "user",
            &text("again"),
            None,
            "2026-02-01T00:00:03Z",
        )
        .await
        .unwrap();
    assert!(!store
        .agent_has_assistant_after_last_user(&a1)
        .await
        .unwrap());

    let all = store.get_agent_messages(&a1, None).await.unwrap();
    assert_eq!(ids(&all), ["m1", "m2", sys.id.as_str(), "m4"]);
    assert_eq!(all[0].content, text(&format!("hello {tenant}")));
    let tail = store.get_agent_messages(&a1, Some(2)).await.unwrap();
    assert_eq!(ids(&tail), [sys.id.as_str(), "m4"]);
    assert_eq!(store.count_agent_messages(&a1).await.unwrap(), 4);
    assert_eq!(
        store
            .get_last_non_system_message(&a1)
            .await
            .unwrap()
            .unwrap()
            .id,
        "m4"
    );
    assert_eq!(
        store.persisted_queue_message_ids(&a1).await.unwrap(),
        HashSet::from(["q1".to_owned()])
    );
    assert_eq!(
        store
            .get_agent_message_by_id(&a1, "m2")
            .await
            .unwrap()
            .unwrap()
            .role,
        "assistant"
    );
    assert!(store
        .get_agent_message_by_id(&agent("a2"), "m2")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        store.get_agent_message_index(&a1, "m2").await.unwrap(),
        Some(1)
    );
    assert_eq!(
        store.get_agent_message_index(&a1, "nope").await.unwrap(),
        None
    );
    let page = store.get_agent_messages_page(&a1, 1, 2).await.unwrap();
    assert_eq!(ids(&page), ["m2", sys.id.as_str()]);
    let stored = store
        .get_agent_messages_page_as_stored(&a1, 3, 10)
        .await
        .unwrap();
    assert_eq!(ids(&stored), ["m4"]);

    let (batch, total) = store.get_agent_history_batch(&a1, None, 8).await.unwrap();
    assert_eq!(
        (ids(&batch), total),
        (vec!["m4", sys.id.as_str(), "m2", "m1"], 4)
    );
    let (batch, _) = store
        .get_agent_history_batch(&a1, Some(2), 1)
        .await
        .unwrap();
    assert_eq!(ids(&batch), ["m2"]);

    let index = store.get_agent_user_message_index(&a1, 5).await.unwrap();
    let rows: Vec<_> = index
        .iter()
        .map(|i| {
            (
                i.id.as_str(),
                i.seq,
                i.preview.as_str(),
                i.qualified_monitor,
            )
        })
        .collect();
    assert_eq!(rows, [("m1", 0, "hello", false), ("m4", 3, "again", false)]);
    assert_eq!(
        index[0].metadata,
        Some(json!({ "type": "chat", "queueInfo": { "waitedMs": 5 } }))
    );
    let request = |before_seq| UserMessageIndexPageRequest {
        limit: 1,
        before_seq,
    };
    let newest = store
        .get_agent_user_message_index_page(&a1, 50, Some(request(None)))
        .await
        .unwrap();
    assert_eq!(
        newest
            .items
            .iter()
            .map(|i| i.id.as_str())
            .collect::<Vec<_>>(),
        ["m4"]
    );
    assert_eq!(newest.next_before_seq, Some(3));
    let older = store
        .get_agent_user_message_index_page(&a1, 50, Some(request(Some(3))))
        .await
        .unwrap();
    assert_eq!(older.items[0].preview, format!("hello {tenant}"));
    assert_eq!((older.items.len(), older.next_before_seq), (1, None));

    let projection = store
        .get_agent_session_message_projection(&a1)
        .await
        .unwrap();
    assert_eq!(projection.message_count, 4);
    assert_eq!(projection.last_message_role.as_deref(), Some("user"));
    assert_eq!(projection.last_message_id.as_deref(), Some("m4"));
    assert_eq!(
        projection.last_user_text_blocks,
        Some(vec!["again".to_owned()])
    );
    assert_eq!(
        projection.last_assistant_text_blocks,
        Some(vec!["answer".to_owned()])
    );
    assert_eq!(
        store
            .get_agent_session_message_projection(&agent("none"))
            .await
            .unwrap(),
        intent_store::SessionMessageProjection::default()
    );
    let all_projections = store
        .get_agent_session_message_projections(&ws())
        .await
        .unwrap();
    assert_eq!(all_projections.len(), 4);
    assert_eq!(all_projections["a1"], projection);
    assert_eq!(all_projections["a2"].message_count, 0);
    let stats = store.get_agent_session_message_stats(&ws()).await.unwrap();
    assert_eq!(stats.len(), 4);
    assert!(matches!(stats["a1"], (4, true, bytes) if bytes > 0));
    assert_eq!(stats["a2"], (0, false, 0));
    assert_eq!(
        store.get_workspace_message_watermark(&ws()).await.unwrap(),
        4
    );
});

message_test!(scoped_session_projections, |store, _tenant| {
    let keys = |map: HashMap<String, _>| {
        let mut k: Vec<String> = map.into_keys().collect();
        k.sort();
        k
    };
    let scoped = |scope| {
        let store = &store;
        async move {
            keys(
                store
                    .get_scoped_agent_session_message_projections(&ws(), &scope)
                    .await
                    .unwrap(),
            )
        }
    };
    assert_eq!(scoped(AgentListRowScope::TopLevel).await, ["a1", "a2"]);
    assert_eq!(scoped(AgentListRowScope::Background).await, ["bg"]);
    let delegated = |parent: Option<&str>, orphaned_only| AgentListRowScope::Delegated {
        parent_agent_id: parent.map(agent),
        orphaned_only,
    };
    assert_eq!(scoped(delegated(None, false)).await, ["c1"]);
    assert_eq!(scoped(delegated(Some("a1"), false)).await, ["c1"]);
    assert!(scoped(delegated(Some("a2"), false)).await.is_empty());
    assert!(scoped(delegated(None, true)).await.is_empty());
    assert_eq!(
        keys(
            store
                .get_active_agent_session_message_projections(&ws())
                .await
                .unwrap()
        ),
        ["a1", "a2", "bg", "c1"]
    );
    assert!(store
        .get_retired_agent_session_message_projections(&ws())
        .await
        .unwrap()
        .is_empty());
    assert!(store
        .get_agent_session_message_projections(&WorkspaceId("ws-none".into()))
        .await
        .unwrap()
        .is_empty());
});

message_test!(unread_probes_and_question_tails, |store, tenant| {
    let other = WorkspaceId("ws-none".into());
    assert!(!store
        .workspace_has_unread_top_level_session(&ws())
        .await
        .unwrap());
    assert!(store
        .workspaces_with_unread_top_level_sessions()
        .await
        .unwrap()
        .is_empty());
    assert!(store
        .list_top_level_sessions_with_unseen_last_message(&ws())
        .await
        .unwrap()
        .is_empty());
    assert!(store
        .list_legacy_question_tail_candidates_by_workspace(&[ws()])
        .await
        .unwrap()
        .is_empty());

    let answer = text(&format!("done {tenant}"));
    for (id, msg) in [("a1", "u1"), ("a2", "u2"), ("c1", "u3"), ("bg", "u4")] {
        store
            .append_agent_message_with_id(
                &agent(id),
                msg,
                "assistant",
                &answer,
                None,
                "2026-03-01T00:00:00Z",
            )
            .await
            .unwrap();
    }
    store
        .append_agent_message_with_id(
            &agent("a2"),
            "u5",
            "system",
            &json!("sys"),
            None,
            "2026-03-01T00:00:01Z",
        )
        .await
        .unwrap();
    assert!(store
        .workspace_has_unread_top_level_session(&ws())
        .await
        .unwrap());
    assert!(!store
        .workspace_has_unread_top_level_session(&other)
        .await
        .unwrap());
    assert_eq!(
        store
            .workspaces_with_unread_top_level_sessions()
            .await
            .unwrap(),
        HashSet::from([WS.to_owned()])
    );
    assert_eq!(
        store
            .workspaces_with_unread_top_level_sessions_by_workspace(&[ws(), other.clone()])
            .await
            .unwrap(),
        HashSet::from([ws()])
    );
    assert!(store
        .workspaces_with_unread_top_level_sessions_by_workspace(&[])
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .list_top_level_sessions_with_unseen_last_message(&ws())
            .await
            .unwrap(),
        [
            ("a1".to_owned(), "u1".to_owned()),
            ("a2".to_owned(), "u2".to_owned())
        ]
    );
    let mut tails = store
        .list_legacy_question_tail_candidates_by_workspace(&[ws(), other])
        .await
        .unwrap();
    tails.sort_by(|a, b| a.0 .0.cmp(&b.0 .0));
    assert_eq!(
        tails,
        [
            (
                agent("a1"),
                "u1".to_owned(),
                "assistant".to_owned(),
                answer.clone()
            ),
            (agent("a2"), "u2".to_owned(), "assistant".to_owned(), answer),
        ]
    );
});

/// A small `tool_use` block with the same id as [`heavy_tool_use`]: kept
/// inline, so it has no payload row.
fn small_tool_use() -> Value {
    json!({ "type": "tool_use", "id": "tu1", "name": "write", "input": { "body": "small" } })
}

// Message `h2` is heavy only in the decoy: a hydration or replay read
// without its tenant filter would splice the decoy's body into the
// subject's inline block.
message_test!(
    payload_reads_splice_only_the_tenants_rows,
    |store, tenant| {
        let a1 = agent("a1");
        let h1 = json!([heavy_tool_use(tenant)]);
        let h2 = if tenant == "decoy" {
            json!([heavy_tool_use("decoy only")])
        } else {
            json!([small_tool_use()])
        };
        for (id, content) in [("h1", &h1), ("h2", &h2)] {
            store
                .append_agent_message_with_id(
                    &a1,
                    id,
                    "assistant",
                    content,
                    None,
                    "2026-04-01T00:00:00Z",
                )
                .await
                .unwrap();
        }
        let by_id = store
            .get_agent_message_by_id(&a1, "h2")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(by_id.content, h2);
        let all = store.get_agent_messages(&a1, None).await.unwrap();
        assert_eq!(
            all.iter().map(|m| &m.content).collect::<Vec<_>>(),
            [&h1, &h2]
        );
        let page = store.get_agent_messages_page(&a1, 1, 1).await.unwrap();
        assert_eq!(page[0].content, h2);
        assert_eq!(
            store
                .get_last_non_system_message(&a1)
                .await
                .unwrap()
                .unwrap()
                .content,
            h2
        );
        let stored = store
            .get_agent_messages_page_as_stored(&a1, 0, 10)
            .await
            .unwrap();
        assert_eq!(stored[0].content[0]["inputTruncated"], json!(true));
        let replay = store.get_agent_messages_for_replay(&a1, 100).await.unwrap();
        assert_eq!(ids(&replay), ["h1", "h2"]);
        assert_ne!(replay[0].content, h1);
        if tenant != "decoy" {
            assert_eq!(replay[1].content, h2);
        }
    }
);

// Decoy-only rows left after the decoy run share keys with rows the
// subject run compacts and deletes, so a compaction or prestaged-payload
// DELETE without its tenant filter changes the decoy's rows.
message_test!(compaction_and_prestaged_payloads, |store, tenant, db| {
    let a1 = agent("a1");
    let heavy = heavy_tool_use(tenant);
    let content = json!([heavy.clone()]);
    let append = |id: &'static str, content: Value| {
        let (store, a1) = (&store, &a1);
        async move {
            store
                .append_agent_message_with_id(
                    a1,
                    id,
                    "assistant",
                    &content,
                    None,
                    "2026-04-01T00:00:00Z",
                )
                .await
                .unwrap();
        }
    };
    if tenant != "decoy" {
        append("h3", content.clone()).await;
    }
    append("h1", content.clone()).await;
    let (_, pruned) = store
        .get_agent_message_by_id_with_pruned(&a1, "h1")
        .await
        .unwrap()
        .unwrap();
    assert!(pruned.is_empty());
    assert_eq!(
        store
            .compact_tool_payloads_before("2026-03-01T00:00:00Z", 100)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .compact_tool_payloads_before("2026-05-01T00:00:00Z", 100)
            .await
            .unwrap(),
        if tenant == "decoy" { 1 } else { 2 }
    );
    assert_eq!(
        store
            .compact_tool_payloads_before("2026-05-01T00:00:00Z", 100)
            .await
            .unwrap(),
        0
    );
    let (pruned_message, pruned) = store
        .get_agent_message_by_id_with_pruned(&a1, "h1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        pruned
            .iter()
            .map(|p| (p.block_ordinal, p.field))
            .collect::<Vec<_>>(),
        [(0, PrunedToolField::ToolUseInput)]
    );
    assert_eq!(pruned_message.content[0]["inputTruncated"], json!(true));

    // An orphan staged row is deleted; an adopted one stays.
    let slim = store
        .prestage_agent_message_payload(&a1, "p1", 0, &heavy)
        .await
        .unwrap()
        .expect("heavy block is staged");
    assert!(store
        .prestage_agent_message_payload(&a1, "p1", 1, &json!({"type": "text", "text": "small"}))
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .delete_prestaged_agent_message_payloads("p1")
            .await
            .unwrap(),
        1
    );
    store
        .prestage_agent_message_payload(&a1, "p2", 0, &heavy)
        .await
        .unwrap();
    store
        .append_agent_message_prestaged(
            &a1,
            "p2",
            "assistant",
            &json!([slim.clone()]),
            None,
            "2026-04-01T00:00:01Z",
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .delete_prestaged_agent_message_payloads("p2")
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .get_agent_message_by_id(&a1, "p2")
            .await
            .unwrap()
            .unwrap()
            .content,
        content
    );
    let replay = store.get_agent_messages_for_replay(&a1, 100).await.unwrap();
    let expected = if tenant == "decoy" {
        vec!["h1", "p2"]
    } else {
        vec!["h3", "h1", "p2"]
    };
    assert_eq!(ids(&replay), expected);

    if tenant == "decoy" {
        // An uncompacted h3 and an adopted p1, with the subject's keys.
        append("h3", content.clone()).await;
        // And the replay row the subject's compacted h3 keeps.
        if let Some(db) = db {
            let mut locked = crate::harness::hold_writer_lock(&db.admin, "decoy").await;
            sqlx::query(
                "INSERT INTO agent_message_payload \
                 (tenant_id, message_id, agent_id, block_ordinal, kind, encoding, body) \
                 SELECT tenant_id, message_id, agent_id, block_ordinal, 'tool_use_input_replay', \
                        encoding, body \
                 FROM agent_message_payload WHERE tenant_id = 'decoy' AND message_id = 'h3' \
                 LIMIT 1 ON CONFLICT DO NOTHING",
            )
            .execute(&mut *locked)
            .await
            .unwrap();
            locked.commit().await.unwrap();
        }
        store
            .prestage_agent_message_payload(&a1, "p1", 0, &heavy)
            .await
            .unwrap();
        store
            .append_agent_message_prestaged(
                &a1,
                "p1",
                "assistant",
                &json!([slim]),
                None,
                "2026-06-01T00:00:00Z",
            )
            .await
            .unwrap();
    }
});

// A staged row the final content no longer uses (block 1, re-patched
// small) is deleted at append, or hydration would splice it back.
message_test!(prestaged_append_drops_stale_staged_rows, |store, tenant| {
    let a1 = agent("a1");
    let heavy = heavy_tool_use(tenant);
    let slim = store
        .prestage_agent_message_payload(&a1, "p3", 0, &heavy)
        .await
        .unwrap()
        .unwrap();
    store
        .prestage_agent_message_payload(&a1, "p3", 1, &heavy_tool_use("stale"))
        .await
        .unwrap()
        .unwrap();
    store
        .append_agent_message_prestaged(
            &a1,
            "p3",
            "assistant",
            &json!([slim, small_tool_use()]),
            None,
            "2026-04-03T00:00:00Z",
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .get_agent_message_by_id(&a1, "p3")
            .await
            .unwrap()
            .unwrap()
            .content,
        json!([heavy, small_tool_use()])
    );
    assert_eq!(
        store
            .delete_prestaged_agent_message_payloads("p3")
            .await
            .unwrap(),
        0
    );
    if tenant == "decoy" {
        // A decoy row with the stale key the subject's append deletes.
        store
            .prestage_agent_message_payload(&a1, "p3", 1, &heavy_tool_use("stale"))
            .await
            .unwrap();
    }
});

message_test!(
    usage_cells_follow_appends_replace_and_truncate,
    |store, tenant, db| {
        let a1 = agent("a1");
        let cells = |human, agent| vec![("model-a1".to_owned(), human, agent)];
        assert!(usage_cells(&store, db, tenant).await.is_empty());
        let first = text("first");
        store
            .append_agent_message_with_id(&a1, "m1", "user", &first, None, "2026-08-01T00:00:00Z")
            .await
            .unwrap();
        store
            .append_agent_message_with_id(
                &a1,
                "m2",
                "assistant",
                &text(tenant),
                None,
                "2026-08-01T00:00:01Z",
            )
            .await
            .unwrap();
        store
            .append_agent_message_with_id(
                &a1,
                "m3",
                "system",
                &json!("sys"),
                None,
                "2026-08-01T00:00:02Z",
            )
            .await
            .unwrap();
        store
            .append_agent_message_with_provenance(
                &a1,
                "m4",
                "user",
                &text("relay"),
                None,
                "2026-08-01T00:00:03Z",
                UsageMessageOrigin::Agent,
            )
            .await
            .unwrap();
        assert_eq!(usage_cells(&store, db, tenant).await, cells(1, 2));
        store.truncate_agent_messages_from(&a1, 3).await.unwrap();
        assert_eq!(usage_cells(&store, db, tenant).await, cells(1, 1));
        // m1 keeps its provenance; the relayed user row is new, so human.
        let relayed = json!({ "fromAgentId": "c1" });
        let fresh = text("fresh");
        store
            .replace_agent_messages(
                &a1,
                &[
                    ReplaceMessage {
                        role: "user",
                        content: &first,
                        metadata: None,
                        created_at: "2026-08-01T00:00:00Z",
                    },
                    ReplaceMessage {
                        role: "user",
                        content: &fresh,
                        metadata: Some(&relayed),
                        created_at: "2026-08-02T00:00:00Z",
                    },
                    ReplaceMessage {
                        role: "assistant",
                        content: &fresh,
                        metadata: None,
                        created_at: "2026-08-02T00:00:01Z",
                    },
                ],
            )
            .await
            .unwrap();
        assert_eq!(usage_cells(&store, db, tenant).await, cells(2, 1));
    }
);

// The workspace boost and archived penalty are soft on both backends:
// identical matches order active before archived, and a match with more
// hits of the term in an archived workspace beats a single hit in an
// active one. With `SQLite`'s 1.0 in `ts_rank` units the second fails.
message_test!(message_search_boosts_are_soft, |store, _tenant| {
    let (a1, a2, z1) = (agent("a1"), agent("a2"), agent("z1"));
    let filler = "the build pipeline runs tests and then we check the logs for errors";
    for i in 0..30 {
        store
            .append_agent_message_with_id(
                &a2,
                &format!("f{i}"),
                "user",
                &text(&format!("lunch menu notes {i}")),
                None,
                "2026-09-01T00:00:00Z",
            )
            .await
            .unwrap();
    }
    let docs = [
        (&z1, "strong", "rocket rocket rocket".to_owned()),
        (
            &a1,
            "weak",
            format!("{filler} {filler} {filler} {filler} {filler} rocket"),
        ),
        (&a1, "same-active", "rocket fuel".to_owned()),
        (&z1, "same-archived", "rocket fuel".to_owned()),
    ];
    for (agent_id, id, body) in &docs {
        store
            .append_agent_message_with_id(
                agent_id,
                id,
                "user",
                &text(body),
                None,
                "2026-09-02T00:00:00Z",
            )
            .await
            .unwrap();
    }
    let hits: Vec<String> = store
        .search_agent_messages_fts("\"rocket\"", None, None, None, None, None)
        .await
        .unwrap()
        .into_iter()
        .map(|h| h.message_id)
        .collect();
    let at = |id: &str| hits.iter().position(|h| h == id).unwrap();
    assert_eq!(hits.len(), 4, "{hits:?}");
    assert!(at("strong") < at("weak"), "{hits:?}");
    assert!(at("same-active") < at("same-archived"), "{hits:?}");
});

// jsonb rejects \u0000; SQLite JSON1 accepts it. A document with one still
// classifies, extracts and previews like on SQLite, and an escaped
// backslash before "u0000" is not a NUL.
message_test!(
    nul_escapes_keep_json_documents_readable,
    |store, _tenant| {
        let a1 = agent("a1");
        let n1 = json!([{ "type": "text", "text": "hello" }, { "type": "note", "raw": "a\u{0}b" }]);
        let n1_meta = json!({ "nul": "\u{0}", "queueInfo": { "queuedMessageId": "qn" } });
        let wake = json!({ "type": "pr_monitor_wake", "resource": { "n": 1 }, "nul": "\u{0}" });
        let n3 = text("x\\u0000y");
        store
            .append_agent_message_with_id(
                &a1,
                "n1",
                "user",
                &n1,
                Some(&n1_meta),
                "2026-10-01T00:00:00Z",
            )
            .await
            .unwrap();
        store
            .append_agent_message_with_id(
                &a1,
                "n2",
                "user",
                &text("wake"),
                Some(&wake),
                "2026-10-01T00:00:01Z",
            )
            .await
            .unwrap();
        store
            .append_agent_message_with_id(&a1, "n3", "user", &n3, None, "2026-10-01T00:00:02Z")
            .await
            .unwrap();
        assert_eq!(
            store
                .get_agent_message_by_id(&a1, "n1")
                .await
                .unwrap()
                .unwrap()
                .content,
            n1
        );
        assert_eq!(
            store.persisted_queue_message_ids(&a1).await.unwrap(),
            HashSet::from(["qn".to_owned()])
        );
        let index = store.get_agent_user_message_index(&a1, 50).await.unwrap();
        let rows: Vec<_> = index
            .iter()
            .map(|i| (i.id.as_str(), i.preview.as_str(), i.qualified_monitor))
            .collect();
        assert_eq!(
            rows,
            [
                ("n1", "hello", false),
                ("n2", "wake", true),
                ("n3", "x\\u0000y", false)
            ]
        );
    }
);

message_test!(thumbnails_are_read_per_message, |store, _tenant| {
    let a1 = agent("a1");
    let image =
        json!([{ "type": "image", "mimeType": "image/png", "data": noise_png_base64(64, 64) }]);
    store
        .append_agent_message_with_id(&a1, "i1", "user", &image, None, "2026-04-02T00:00:00Z")
        .await
        .unwrap();
    store
        .append_agent_message_with_id(
            &a1,
            "i2",
            "user",
            &text("plain"),
            None,
            "2026-04-02T00:00:01Z",
        )
        .await
        .unwrap();
    assert!(store
        .get_agent_message_thumbnails(&a1, &[])
        .await
        .unwrap()
        .is_empty());
    let thumbs = store
        .get_agent_message_thumbnails(&a1, &["i1".into(), "i2".into(), "none".into()])
        .await
        .unwrap();
    assert_eq!(thumbs.keys().collect::<Vec<_>>(), ["i1"]);
    assert!(thumbs["i1"]["0"]["data"].is_string());
    assert!(store
        .get_agent_message_thumbnails(&agent("a2"), &["i1".into()])
        .await
        .unwrap()
        .is_empty());
});

message_test!(replace_and_truncate_transcripts, |store, tenant| {
    let a1 = agent("a1");
    for (i, role) in ["user", "assistant", "user"].iter().enumerate() {
        store
            .append_agent_message_with_id(
                &a1,
                &format!("r{i}"),
                role,
                &text(&format!("{role} {i}")),
                None,
                "2026-05-01T00:00:00Z",
            )
            .await
            .unwrap();
    }
    let first = text("user 0");
    let fresh = text(&format!("fresh {tenant}"));
    let replaced = store
        .replace_agent_messages(
            &a1,
            &[
                ReplaceMessage {
                    role: "user",
                    content: &first,
                    metadata: None,
                    created_at: "2026-05-01T00:00:00Z",
                },
                ReplaceMessage {
                    role: "assistant",
                    content: &fresh,
                    metadata: None,
                    created_at: "2026-05-02T00:00:00Z",
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(replaced.iter().map(|m| m.seq).collect::<Vec<_>>(), [0, 1]);
    let all = store.get_agent_messages(&a1, None).await.unwrap();
    assert_eq!(
        all.iter()
            .map(|m| (m.id.as_str(), &m.content))
            .collect::<Vec<_>>(),
        [
            (replaced[0].id.as_str(), &first),
            (replaced[1].id.as_str(), &fresh)
        ]
    );
    let projection = store
        .get_agent_session_message_projection(&a1)
        .await
        .unwrap();
    assert_eq!(projection.message_count, 2);
    assert_eq!(
        projection.last_message_id.as_deref(),
        Some(replaced[1].id.as_str())
    );
    assert_eq!(projection.last_message_role.as_deref(), Some("assistant"));

    assert_eq!(store.truncate_agent_messages_from(&a1, 1).await.unwrap(), 1);
    assert_eq!(store.truncate_agent_messages_from(&a1, 5).await.unwrap(), 0);
    assert_eq!(store.count_agent_messages(&a1).await.unwrap(), 1);
    let projection = store
        .get_agent_session_message_projection(&a1)
        .await
        .unwrap();
    assert_eq!(projection.last_message_role.as_deref(), Some("user"));
    assert_eq!(projection.last_assistant_text_blocks, None);
    assert_eq!(
        projection.last_message_id.as_deref(),
        Some(replaced[0].id.as_str())
    );
    // Decoy-only rows in the range the subject's truncate deletes.
    if tenant == "decoy" {
        store
            .append_agent_message_with_id(
                &a1,
                "keep",
                "user",
                &text("decoy only"),
                None,
                "2026-05-03T00:00:00Z",
            )
            .await
            .unwrap();
    }
});

message_test!(message_search_matches_and_filters, |store, tenant| {
    let a1 = agent("a1");
    let search =
        |expr: &'static str, agent_id: Option<&'static str>, role: Option<&'static str>| {
            let store = &store;
            async move {
                let mut hits: Vec<String> = store
                    .search_agent_messages_fts(expr, None, agent_id, role, None, None)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|h| h.message_id)
                    .collect();
                hits.sort();
                hits
            }
        };
    assert!(search("\"rocket\"", None, None).await.is_empty());
    store
        .append_agent_message_with_id(
            &a1,
            "s1",
            "user",
            &text(&format!("deploy the rockets {tenant}")),
            None,
            "2026-06-01T00:00:00Z",
        )
        .await
        .unwrap();
    store
        .append_agent_message_with_id(
            &a1,
            "s2",
            "assistant",
            &text("rocket launched"),
            None,
            "2026-06-01T00:00:01Z",
        )
        .await
        .unwrap();
    store
        .append_agent_message_with_id(
            &a1,
            "s3",
            "system",
            &text("rocket system"),
            None,
            "2026-06-01T00:00:02Z",
        )
        .await
        .unwrap();
    assert_eq!(search("\"rocket\"", None, None).await, ["s1", "s2"]);
    assert_eq!(search("\"rocket\"", None, Some("user")).await, ["s1"]);
    assert!(search("\"rocket\"", Some("a2"), None).await.is_empty());
    assert_eq!(
        search("\"deploy\" AND \"rocket\"", None, None).await,
        ["s1"]
    );
    assert_eq!(search("\"the\"", None, None).await, ["s1"]);
    let hits = store
        .search_agent_messages_fts("\"rocket\"", Some(&ws()), None, None, Some(&ws()), Some(1))
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(
        (hits[0].workspace_id.as_str(), hits[0].agent_name.as_str()),
        (WS, "Agent a1")
    );
    assert!(store
        .search_agent_messages_fts(
            "\"rocket\"",
            Some(&WorkspaceId("ws-none".into())),
            None,
            None,
            None,
            None
        )
        .await
        .unwrap()
        .is_empty());
    assert!(store
        .search_agent_messages_fts("\"rocket\"", None, None, None, None, Some(0))
        .await
        .unwrap()
        .is_empty());
});

// Provenance rows are written only by the monitor message path (pr-monitor
// domain, not on Postgres yet); a stored row whose digest does not match
// the message, or no row at all, is not evidence.
message_test!(
    monitor_provenance_needs_matching_evidence,
    |store, _tenant| {
        let a1 = agent("a1");
        store
            .append_agent_message_with_id(
                &a1,
                "pm1",
                "user",
                &text("wake"),
                None,
                "2026-07-01T00:00:00Z",
            )
            .await
            .unwrap();
        assert!(store
            .get_monitor_message_provenance(&a1, "pm1")
            .await
            .unwrap()
            .is_none());
        assert!(store
            .get_monitor_message_provenance(&a1, "none")
            .await
            .unwrap()
            .is_none());
    }
);

// Appending to a session that does not exist fails on both backends.
message_test!(append_to_a_missing_session_fails, |store, _tenant| {
    assert!(store
        .append_agent_message(
            &agent("missing"),
            "user",
            &text("x"),
            "2026-08-01T00:00:00Z"
        )
        .await
        .is_err());
    assert!(store
        .replace_agent_messages(&agent("missing"), &[])
        .await
        .is_err());
});

fn transcript_session(
    id: &str,
    workspace: &str,
    tenant: &str,
    created_at: &str,
) -> intent_core::AgentSession {
    intent_core::AgentSession {
        id: agent(id),
        workspace_id: WorkspaceId(workspace.into()),
        name: format!("{id} of {tenant}"),
        model: Some("claude:opus".into()),
        status: intent_core::AgentStatus::Idle,
        system_prompt: Some(format!("prompt of {tenant}")),
        metadata: Some(json!({ "tenant": tenant })),
        created_at: created_at.into(),
        updated_at: created_at.into(),
        ..Default::default()
    }
}

/// `agent_usage_cell` message counts of one agent, `(model, human, agent)`.
async fn agent_usage_cells(
    store: &Store,
    db: Option<&TestDb>,
    tenant: &str,
    agent_id: &str,
) -> Vec<(String, i64, i64)> {
    match db {
        None => {
            sqlx::query_as(
                "SELECT model, human_messages, agent_messages FROM agent_usage_cell \
                 WHERE agent_id = ? ORDER BY model",
            )
            .bind(agent_id)
            .fetch_all(store.read_pool())
            .await
        }
        Some(db) => {
            sqlx::query_as(
                "SELECT model, human_messages, agent_messages FROM agent_usage_cell \
                 WHERE tenant_id = $1 AND agent_id = $2 ORDER BY model",
            )
            .bind(tenant)
            .bind(agent_id)
            .fetch_all(&db.admin)
            .await
        }
    }
    .expect("read usage cells")
}

/// Make every `agent_message` insert with role `boom` fail, on either
/// backend, to force an error after a transcript insert has written rows.
async fn fail_boom_messages(store: &Store, db: Option<&TestDb>) {
    match db {
        None => {
            sqlx::raw_sql(
                "CREATE TRIGGER IF NOT EXISTS transcript_test_boom BEFORE INSERT ON agent_message \
                 WHEN NEW.role = 'boom' BEGIN SELECT RAISE(ABORT, 'boom'); END;",
            )
            .execute(store.write_pool())
            .await
            .expect("install sqlite boom trigger");
        }
        Some(db) => {
            exec(
                &db.admin,
                "CREATE OR REPLACE FUNCTION transcript_test_boom() RETURNS trigger \
                 LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'boom'; END $$; \
                 DROP TRIGGER IF EXISTS transcript_test_boom ON agent_message; \
                 CREATE TRIGGER transcript_test_boom BEFORE INSERT ON agent_message \
                 FOR EACH ROW WHEN (NEW.role = 'boom') EXECUTE FUNCTION transcript_test_boom();"
                    .to_owned(),
            )
            .await;
        }
    }
}

// Sessions inserted with whole transcripts, then read back one at a time and
// per workspace. Names, prompts and message bodies carry the tenant, and the
// decoy leaves `tr-a`, `tr-b`, `tr-o`, `tr-n` with the same ids plus decoy-only
// `tr-zz` (probed as missing, listed in the same workspace) and `tr-x` (probed
// as missing after its failed insert), so a read
// without its tenant filter returns the decoy's rows on the subject run.
crate::harness::parity_test!(agent_transcripts_insert_and_read, |store, tenant, db| {
    let ws = WorkspaceId(WS.into());
    seed_workspace(&store).await;
    assert!(store
        .list_agent_sessions_with_transcripts(&ws)
        .await
        .unwrap()
        .is_empty());
    assert!(matches!(
        store
            .get_agent_session_with_transcript(&agent("tr-zz"))
            .await,
        Err(intent_core::Error::NotFound(_))
    ));

    let user_meta = json!({ "tenant": tenant });
    let peer_meta = json!({ "fromAgentId": "tr-b" });
    let contents = [
        json!([{ "type": "text", "text": format!("hi from {tenant}") }]),
        json!([
            { "type": "text", "text": format!("reply to {tenant}") },
            heavy_tool_use(tenant)
        ]),
        json!([{ "type": "text", "text": format!("peer of {tenant}") }]),
        json!([{ "type": "text", "text": "system note" }]),
    ];
    let rows = [
        ReplaceMessage {
            role: "user",
            content: &contents[0],
            metadata: Some(&user_meta),
            created_at: "2026-02-01T00:00:00Z",
        },
        ReplaceMessage {
            role: "assistant",
            content: &contents[1],
            metadata: None,
            created_at: "2026-02-01T00:00:01Z",
        },
        ReplaceMessage {
            role: "user",
            content: &contents[2],
            metadata: Some(&peer_meta),
            created_at: "2026-02-01T00:00:02Z",
        },
        ReplaceMessage {
            role: "system",
            content: &contents[3],
            metadata: None,
            created_at: "2026-02-01T00:00:03Z",
        },
    ];
    store
        .insert_agent_session_with_messages(
            &transcript_session("tr-a", WS, tenant, "2026-02-01T00:00:02Z"),
            &rows,
        )
        .await
        .unwrap();
    store
        .insert_agent_session_with_messages(
            &transcript_session("tr-b", WS, tenant, "2026-02-01T00:00:01Z"),
            &[],
        )
        .await
        .unwrap();
    store
        .insert_agent_session_with_messages(
            &transcript_session("tr-o", ARCHIVED_WS, tenant, "2026-02-01T00:00:00Z"),
            &rows[..1],
        )
        .await
        .unwrap();
    // A duplicate id fails wholesale: no message of it lands.
    assert!(matches!(
        store
            .insert_agent_session_with_messages(
                &transcript_session("tr-a", WS, "dup", "2026-02-02T00:00:00Z"),
                &rows[..1],
            )
            .await,
        Err(intent_core::Error::Internal(_))
    ));
    assert_eq!(store.count_agent_messages(&agent("tr-a")).await.unwrap(), 4);
    // A message that fails after the session row and a first message are
    // written rolls the whole insert back.
    fail_boom_messages(&store, db).await;
    let boom = json!([{ "type": "text", "text": "boom" }]);
    let failing = [
        ReplaceMessage {
            role: "user",
            content: &contents[0],
            metadata: Some(&user_meta),
            created_at: "2026-02-01T00:00:00Z",
        },
        ReplaceMessage {
            role: "boom",
            content: &boom,
            metadata: None,
            created_at: "2026-02-01T00:00:04Z",
        },
    ];
    assert!(matches!(
        store
            .insert_agent_session_with_messages(
                &transcript_session("tr-x", WS, tenant, "2026-02-01T00:00:05Z"),
                &failing,
            )
            .await,
        Err(intent_core::Error::Internal(_))
    ));
    assert!(matches!(
        store
            .get_agent_session_with_transcript(&agent("tr-x"))
            .await,
        Err(intent_core::Error::NotFound(_))
    ));
    assert_eq!(store.count_agent_messages(&agent("tr-x")).await.unwrap(), 0);

    let loaded = store
        .get_agent_session_with_transcript(&agent("tr-a"))
        .await
        .unwrap();
    assert_eq!(loaded.name, format!("tr-a of {tenant}"));
    assert_eq!(loaded.model.as_deref(), Some("opus"));
    assert_eq!(
        loaded.system_prompt.as_deref(),
        Some(format!("prompt of {tenant}").as_str())
    );
    let messages: Vec<(i64, &str, &Value, Option<&Value>)> = loaded
        .messages
        .iter()
        .map(|m| (m.seq, m.role.as_str(), &m.content, m.metadata.as_ref()))
        .collect();
    assert_eq!(
        messages,
        vec![
            (0, "user", &contents[0], Some(&user_meta)),
            (1, "assistant", &contents[1], None),
            (2, "user", &contents[2], Some(&peer_meta)),
            (3, "system", &contents[3], None),
        ]
    );
    assert!(loaded.messages.iter().all(|m| m.agent_id == agent("tr-a")));

    let projection = store
        .get_agent_session_message_projection(&agent("tr-a"))
        .await
        .unwrap();
    assert_eq!(projection.message_count, 4);
    assert_eq!(projection.last_message_role.as_deref(), Some("user"));
    assert_eq!(
        projection.last_message_id.as_deref(),
        Some(loaded.messages[2].id.as_str())
    );
    assert_eq!(
        projection.last_assistant_text_blocks,
        Some(vec![format!("reply to {tenant}")])
    );
    assert_eq!(
        projection.last_user_text_blocks,
        Some(vec![format!("peer of {tenant}")])
    );
    assert_eq!(
        agent_usage_cells(&store, db, tenant, "tr-a").await,
        vec![("opus".to_owned(), 1, 2)]
    );
    assert!(agent_usage_cells(&store, db, tenant, "tr-b")
        .await
        .is_empty());
    let mut unknown = transcript_session("tr-n", ARCHIVED_WS, tenant, "2026-02-01T00:00:01Z");
    unknown.model = None;
    store
        .insert_agent_session_with_messages(&unknown, &rows[..2])
        .await
        .unwrap();
    assert_eq!(
        agent_usage_cells(&store, db, tenant, "tr-n").await,
        vec![("unknown".to_owned(), 1, 1)]
    );
    let archived = store
        .list_agent_sessions_with_transcripts(&WorkspaceId(ARCHIVED_WS.into()))
        .await
        .unwrap();
    let archived: Vec<(&str, Option<&str>, Vec<&Value>)> = archived
        .iter()
        .map(|s| {
            (
                s.id.as_str(),
                s.model.as_deref(),
                s.messages.iter().map(|m| &m.content).collect(),
            )
        })
        .collect();
    assert_eq!(
        archived,
        vec![
            ("tr-o", Some("opus"), vec![&contents[0]]),
            ("tr-n", None, vec![&contents[0], &contents[1]]),
        ]
    );

    let listed = store
        .list_agent_sessions_with_transcripts(&ws)
        .await
        .unwrap();
    let shape: Vec<(&str, String, usize)> = listed
        .iter()
        .map(|s| (s.id.as_str(), s.name.clone(), s.messages.len()))
        .collect();
    assert_eq!(
        shape,
        vec![
            ("tr-b", format!("tr-b of {tenant}"), 0),
            ("tr-a", format!("tr-a of {tenant}"), 4),
        ]
    );
    assert_eq!(listed[1].messages, loaded.messages);

    if tenant == "decoy" {
        store
            .insert_agent_session_with_messages(
                &transcript_session("tr-zz", WS, tenant, "2026-02-01T00:00:00Z"),
                &rows[..2],
            )
            .await
            .unwrap();
        store
            .insert_agent_session_with_messages(
                &transcript_session("tr-x", WS, tenant, "2026-02-01T00:00:05Z"),
                &rows[..2],
            )
            .await
            .unwrap();
    }
});

// A steer split's closed row (PROTOCOL §5.5 "Steered row order") moves the
// body staged below a block the split took out, in the append's transaction;
// a duplicate append fails and moves nothing.
message_test!(split_append_moves_staged_bodies, |store, tenant| {
    let a1 = agent("a1");
    let heavy = heavy_tool_use(tenant);
    let slim = store
        .prestage_agent_message_payload(&a1, "s1", 2, &heavy)
        .await
        .unwrap()
        .expect("heavy block is staged");
    let content = json!([{ "type": "text", "text": "before" }, slim]);
    let split = || {
        store.append_split_agent_message(
            &a1,
            "s1",
            &content,
            None,
            "2026-04-01T00:00:02Z",
            &[(2, 1)],
        )
    };
    split().await.unwrap();
    assert!(split().await.is_err(), "the row is already stored");
    let read = store
        .get_agent_message_by_id(&a1, "s1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        read.content,
        json!([{ "type": "text", "text": "before" }, heavy])
    );
});

message_test!(
    timeline_meta_write_echo_and_request_lookup,
    |store, tenant| {
        let a1 = agent("a1");
        let c1 = agent("c1");
        store
            .append_agent_message(
                &a1,
                "user",
                &json!([{"type":"text","text": format!("Check CI for {tenant}")}]),
                "2026-04-02T00:00:00Z",
            )
            .await
            .unwrap();
        store
            .append_agent_message_with_metadata(
                &a1,
                "user",
                &json!([{"type":"text","text":"Hook fired"}]),
                Some(&json!({"type":"hook_wake","hookId":"h1","hookName":"CI Poll","reason":"dispatched"})),
                "2026-04-02T00:00:05Z",
            )
            .await
            .unwrap();
        store
            .append_agent_message(
                &a1,
                "assistant",
                &json!([{"type":"text","text":"Rate limit exceeded"}]),
                "2026-04-02T00:00:08Z",
            )
            .await
            .unwrap();
        store
            .append_agent_message(
                &a1,
                "system",
                &json!([{"type":"text","text":"Provider error: Rate limit exceeded","meta":{"kind":"turn-failure"}}]),
                "2026-04-02T00:00:09Z",
            )
            .await
            .unwrap();
        store
            .append_agent_message_with_metadata(
                &c1,
                "user",
                &json!([{"type":"text","text":"Parent instruction"}]),
                Some(
                    &json!({"type":"agent_message","fromAgentId":"a1","fromAgentName":"Agent a1"}),
                ),
                "2026-04-02T00:00:10Z",
            )
            .await
            .unwrap();

        assert_eq!(store.ensure_agent_timeline_meta(&a1).await.unwrap(), 0);
        let metas = store
            .get_agent_timeline_meta_range(&a1, 0, 3)
            .await
            .unwrap();
        assert_eq!(metas.len(), 4);
        assert_eq!(
            metas[0].entry_kind,
            intent_core::condensed_timeline::TimelineEntryKind::Request
        );
        assert_eq!(
            metas[1].entry_kind,
            intent_core::condensed_timeline::TimelineEntryKind::AutoHook
        );
        assert!(metas[2].has_flag(intent_core::condensed_timeline::timeline_flags::IS_FAILURE_ECHO));
        assert_eq!(
            metas[3].entry_kind,
            intent_core::condensed_timeline::TimelineEntryKind::NoticeTurnFailure
        );

        let reqs = store
            .find_agent_timeline_request_seqs_before(&a1, 4, 10)
            .await
            .unwrap();
        assert_eq!(reqs, vec![0]);
        assert_eq!(
            store
                .find_agent_timeline_next_request_seq(&a1, 0)
                .await
                .unwrap(),
            Some(0)
        );
        assert_eq!(
            store
                .find_agent_timeline_next_request_seq(&a1, 1)
                .await
                .unwrap(),
            None
        );

        let c1_metas = store
            .get_agent_timeline_meta_range(&c1, 0, 0)
            .await
            .unwrap();
        assert_eq!(c1_metas.len(), 1);
        assert_eq!(
            c1_metas[0].entry_kind,
            intent_core::condensed_timeline::TimelineEntryKind::ParentRequest
        );
    }
);
