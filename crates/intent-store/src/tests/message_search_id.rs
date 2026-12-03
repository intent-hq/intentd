//! Message search is keyed on an explicit `search_id`, not on
//! `agent_message`'s implicit rowid (intent-hq/intent#10613 follow-up). A
//! dump/restore or a table-by-table copy renumbers implicit rowids; before
//! the explicit key, the next message collided with a stale
//! `agent_message_search_ctx` row and failed to save.
use super::*;
use crate::DiagnosticStore;
use serde_json::json;

const AGENT: &str = "agent-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";

/// Renumber `agent_message`'s implicit rowids densely from 1, the way
/// `.dump` + restore or an explicit-column copy does. The search tables are
/// left as they were.
async fn renumber_message_rowids(conn: &mut sqlx::SqliteConnection) {
    for sql in [
        "CREATE TEMP TABLE renumber AS \
         SELECT rowid AS old, row_number() OVER (ORDER BY rowid) AS new FROM agent_message",
        "UPDATE agent_message SET rowid = rowid + 1000000",
        "UPDATE agent_message SET rowid = \
         (SELECT new FROM renumber WHERE old = agent_message.rowid - 1000000)",
        "DROP TABLE temp.renumber",
    ] {
        sqlx::query(sql).execute(&mut *conn).await.unwrap();
    }
}

fn text(word: &str) -> serde_json::Value {
    json!([{ "type": "text", "text": word }])
}

/// Each word must match exactly one message, and that message must carry it.
async fn assert_each_word_finds_its_message(store: &Store, words: &[&str]) {
    for word in words {
        let hits = store
            .search_agent_messages_fts(word, None, None, None, None, None)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1, "{word}: {hits:?}");
        assert!(
            hits[0].content.to_string().contains(word),
            "{word} maps to its own message: {hits:?}"
        );
    }
}

async fn search_id(store: &Store, message_id: &str) -> Option<i64> {
    sqlx::query_scalar("SELECT search_id FROM agent_message_search_ctx WHERE message_id = ?")
        .bind(message_id)
        .fetch_optional(store.read_pool())
        .await
        .unwrap()
}

async fn exec(store: &Store, sql: &'static str, id: &str) {
    sqlx::query(sql)
        .bind(id)
        .execute(store.write_pool())
        .await
        .unwrap();
}

async fn hit_count(store: &Store, word: &str) -> usize {
    store
        .search_agent_messages_fts(word, None, None, None, None, None)
        .await
        .unwrap()
        .len()
}

#[tokio::test]
async fn renumbered_message_rowids_keep_saving_and_search_working() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.unwrap();
    let ws = WorkspaceId::from("search-id");
    store
        .insert_workspace(&sample_workspace(&ws, "Search id", false))
        .await
        .unwrap();
    let agent = AgentId::from(AGENT);
    store
        .insert_agent_session(&sample_agent_session(&agent, &ws))
        .await
        .unwrap();
    for word in ["zebrafinch", "zebrafinch"] {
        store
            .append_agent_message(&agent, "user", &text(word), "t")
            .await
            .unwrap();
    }
    for i in 0..6 {
        store
            .append_agent_message(&agent, "assistant", &text(&format!("kestrel{i}")), "t")
            .await
            .unwrap();
    }
    sqlx::query("DELETE FROM agent_message WHERE content LIKE '%zebrafinch%'")
        .execute(store.write_pool())
        .await
        .unwrap();
    renumber_message_rowids(&mut store.write_pool().acquire().await.unwrap()).await;

    store
        .append_agent_message(&agent, "user", &text("osprey"), "t")
        .await
        .expect("a new message saves after the rowids were renumbered");
    assert_each_word_finds_its_message(&store, &["kestrel0", "kestrel5", "osprey"]).await;
    assert_eq!(hit_count(&store, "zebrafinch").await, 0);

    store.close().await;
    let diagnostic = DiagnosticStore::open(&tmp.path).await.unwrap();
    let report = diagnostic.integrity_report().await.unwrap();
    diagnostic.close().await;
    assert!(report.is_ok(), "{report:?}");
}

/// The migration rebuilds the search tables from `agent_message`, so it
/// also heals a database whose rowids were renumbered before the upgrade:
/// old and new messages are found, and new messages save.
#[tokio::test]
async fn migration_rebuilds_search_from_messages_even_after_a_renumbering() {
    let tmp = TempDb::new();
    let pool = crate::connect_write(&tmp.path).await.unwrap();
    let prefix = sqlx::migrate::Migrator {
        migrations: std::borrow::Cow::Owned(
            crate::MIGRATOR
                .iter()
                .filter(|m| m.version <= 209)
                .cloned()
                .collect(),
        ),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    prefix.run(&pool).await.unwrap();
    sqlx::raw_sql(
        r#"
        INSERT INTO workspace(id,title,branch,created_at,updated_at)
          VALUES ('ws','W','main','c','u');
        INSERT INTO agent_session(id,workspace_id,name,status,created_at,updated_at,metadata)
          VALUES ('agent-a','ws','A','idle','c','u','{}');
        INSERT INTO agent_message(id,agent_id,seq,role,content,created_at) VALUES
          ('m1','agent-a',1,'user','[{"type":"text","text":"gone"}]','c'),
          ('m2','agent-a',2,'user','[{"type":"text","text":"heron"}]','c'),
          ('m3','agent-a',3,'tool','[{"type":"text","text":"toolword"}]','c'),
          ('m4','agent-a',4,'assistant','"plover"','c');
        DELETE FROM agent_message WHERE id = 'm1';
        "#,
    )
    .execute(&pool)
    .await
    .unwrap();
    renumber_message_rowids(&mut pool.acquire().await.unwrap()).await;
    pool.close().await;

    let store = Store::open(&tmp.path).await.unwrap();
    assert_each_word_finds_its_message(&store, &["heron", "plover"]).await;
    assert_eq!(hit_count(&store, "gone").await, 0);
    assert_eq!(hit_count(&store, "toolword").await, 0);
    store
        .append_agent_message(&AgentId::from("agent-a"), "user", &text("curlew"), "t")
        .await
        .expect("a new message saves after the upgrade");
    assert_each_word_finds_its_message(&store, &["heron", "plover", "curlew"]).await;
}

/// Content and role edits, deletes and a session delete keep the search
/// tables in step, and a content edit keeps the message's search id.
#[tokio::test]
async fn search_rows_follow_message_writes() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.unwrap();
    let ws = WorkspaceId::from("search-id");
    store
        .insert_workspace(&sample_workspace(&ws, "Search id", false))
        .await
        .unwrap();
    let agent = AgentId::from(AGENT);
    store
        .insert_agent_session(&sample_agent_session(&agent, &ws))
        .await
        .unwrap();
    let msg = store
        .append_agent_message(&agent, "user", &text("lapwing"), "t")
        .await
        .unwrap();
    let first = search_id(&store, &msg.id).await.expect("indexed on append");

    exec(
        &store,
        "UPDATE agent_message SET content = '\"dunlin\"' WHERE id = ?",
        &msg.id,
    )
    .await;
    assert_eq!(search_id(&store, &msg.id).await, Some(first));
    assert_eq!(hit_count(&store, "lapwing").await, 0);
    assert_each_word_finds_its_message(&store, &["dunlin"]).await;

    exec(
        &store,
        "UPDATE agent_message SET role = 'tool' WHERE id = ?",
        &msg.id,
    )
    .await;
    assert_eq!(search_id(&store, &msg.id).await, None);
    assert_eq!(hit_count(&store, "dunlin").await, 0);

    exec(
        &store,
        "UPDATE agent_message SET role = 'assistant' WHERE id = ?",
        &msg.id,
    )
    .await;
    assert_each_word_finds_its_message(&store, &["dunlin"]).await;

    exec(&store, "DELETE FROM agent_message WHERE id = ?", &msg.id).await;
    assert_eq!(hit_count(&store, "dunlin").await, 0);

    store
        .append_agent_message(&agent, "user", &text("sanderling"), "t")
        .await
        .unwrap();
    exec(&store, "DELETE FROM agent_session WHERE id = ?", AGENT).await;
    assert_eq!(hit_count(&store, "sanderling").await, 0);
    let (ctx, fts): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM agent_message_search_ctx), \
                (SELECT COUNT(*) FROM agent_message_fts)",
    )
    .fetch_one(store.read_pool())
    .await
    .unwrap();
    assert_eq!((ctx, fts), (0, 0));
}

/// Two workspaces with one agent each.
async fn two_workspaces(tmp: &TempDb) -> (Store, [(WorkspaceId, AgentId); 2]) {
    let store = Store::open(&tmp.path).await.unwrap();
    let pairs = [
        (WorkspaceId::from("ws-a"), AgentId::from(AGENT)),
        (
            WorkspaceId::from("ws-b"),
            AgentId::from("agent-ffffffff-bbbb-cccc-dddd-eeeeeeeeeeee"),
        ),
    ];
    for (ws, agent) in &pairs {
        store
            .insert_workspace(&sample_workspace(ws, ws.0.as_str(), false))
            .await
            .unwrap();
        store
            .insert_agent_session(&sample_agent_session(agent, ws))
            .await
            .unwrap();
    }
    (store, pairs)
}

async fn hits_in(store: &Store, word: &str, ws: &WorkspaceId) -> usize {
    store
        .search_agent_messages_fts(word, Some(ws), None, None, None, None)
        .await
        .unwrap()
        .len()
}

async fn ctx_rows(store: &Store) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM agent_message_search_ctx")
        .fetch_one(store.read_pool())
        .await
        .unwrap()
}

/// `INSERT OR REPLACE` deletes the old row without firing delete triggers;
/// the insert trigger must still leave exactly the new row's search rows.
#[tokio::test]
async fn insert_or_replace_leaves_only_the_new_rows() {
    let tmp = TempDb::new();
    let (store, [(ws_a, agent_a), (ws_b, agent_b)]) = two_workspaces(&tmp).await;
    let msg = store
        .append_agent_message(&agent_a, "user", &text("lapwing"), "t")
        .await
        .unwrap();
    let replace = |agent: &AgentId, role: &str, content: &str| {
        sqlx::query(
            "INSERT OR REPLACE INTO agent_message(id,agent_id,seq,role,content,created_at) \
             VALUES (?,?,999,?,?,'t')",
        )
        .bind(msg.id.clone())
        .bind(agent.0.clone())
        .bind(role.to_string())
        .bind(content.to_string())
    };
    replace(&agent_b, "assistant", "\"godwit\"")
        .execute(store.write_pool())
        .await
        .unwrap();
    assert_eq!(hit_count(&store, "lapwing").await, 0);
    assert_eq!(hits_in(&store, "godwit", &ws_b).await, 1);
    assert_eq!(hits_in(&store, "godwit", &ws_a).await, 0);
    assert_eq!(ctx_rows(&store).await, 1);

    replace(&agent_b, "tool", "\"knot\"")
        .execute(store.write_pool())
        .await
        .unwrap();
    assert_eq!(hit_count(&store, "godwit").await, 0);
    assert_eq!(hit_count(&store, "knot").await, 0);
    assert_eq!(ctx_rows(&store).await, 0);
}

/// Moving a message to another agent re-derives its workspace.
#[tokio::test]
async fn agent_change_moves_the_message_to_the_new_workspace() {
    let tmp = TempDb::new();
    let (store, [(ws_a, agent_a), (ws_b, agent_b)]) = two_workspaces(&tmp).await;
    let msg = store
        .append_agent_message(&agent_a, "user", &text("whimbrel"), "t")
        .await
        .unwrap();
    assert_eq!(hits_in(&store, "whimbrel", &ws_a).await, 1);
    sqlx::query("UPDATE agent_message SET agent_id = ? WHERE id = ?")
        .bind(&agent_b.0)
        .bind(&msg.id)
        .execute(store.write_pool())
        .await
        .unwrap();
    assert_eq!(hits_in(&store, "whimbrel", &ws_a).await, 0);
    assert_eq!(hits_in(&store, "whimbrel", &ws_b).await, 1);
}

/// The trigger text extraction in 0210 and the rebuild's
/// `MESSAGE_FTS_TEXT_SQL` must index every content shape the same way.
#[tokio::test]
async fn trigger_and_rebuild_index_every_content_shape_alike() {
    let tmp = TempDb::new();
    let (store, [(_, agent), _]) = two_workspaces(&tmp).await;
    for (seq, content) in [
        "plain rawword not json",
        "\"strword\"",
        r#"{"k":"objword"}"#,
        r#"[{"type":"text","text":"arrword one"},"barestring",{"type":"image"},{"text":5},{"type":"text","text":"arrtwo"}]"#,
        "[]",
        "42",
    ]
    .iter()
    .enumerate()
    {
        sqlx::query(
            "INSERT INTO agent_message(id,agent_id,seq,role,content,created_at) \
             VALUES (?,?,?,'user',?,'t')",
        )
        .bind(format!("shape-{seq}"))
        .bind(&agent.0)
        .bind(i64::try_from(seq).unwrap())
        .bind(*content)
        .execute(store.write_pool())
        .await
        .unwrap();
    }
    let words = [
        "rawword",
        "strword",
        "objword",
        "k",
        "arrword",
        "one",
        "arrtwo",
        "barestring",
        "image",
        "text",
        "42",
    ];
    let matches = || async {
        let mut all = Vec::new();
        for word in words {
            let ids: Vec<String> = sqlx::query_scalar(
                "SELECT c.message_id FROM agent_message_fts \
                 JOIN agent_message_search_ctx c ON c.search_id = agent_message_fts.rowid \
                 WHERE agent_message_fts MATCH ? ORDER BY c.message_id",
            )
            .bind(format!("\"{word}\""))
            .fetch_all(store.read_pool())
            .await
            .unwrap();
            all.push((word, ids));
        }
        all
    };
    let by_trigger = matches().await;
    assert!(
        by_trigger
            .iter()
            .any(|(w, ids)| *w == "arrtwo" && ids == &["shape-3"]),
        "{by_trigger:?}"
    );
    assert!(
        by_trigger
            .iter()
            .any(|(w, ids)| *w == "barestring" && ids.is_empty()),
        "{by_trigger:?}"
    );
    {
        let mut conn = store.write_pool().acquire().await.unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *conn)
            .await
            .unwrap();
        crate::agent_repo::rebuild_agent_message_search(&mut conn)
            .await
            .unwrap();
        sqlx::query("COMMIT").execute(&mut *conn).await.unwrap();
    }
    assert_eq!(matches().await, by_trigger);
}

/// Manual benchmark for the 0210 migration on a large store. Run with
/// `MESSAGES=1000000 cargo test -p intent-store --release
/// bench_search_id_migration -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "manual benchmark; run with --ignored --nocapture, --release"]
async fn bench_search_id_migration() {
    let messages: i64 = std::env::var("MESSAGES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(1_000_000);
    let tmp = TempDb::new();
    let pool = crate::connect_write(&tmp.path).await.unwrap();
    let prefix = sqlx::migrate::Migrator {
        migrations: std::borrow::Cow::Owned(
            crate::MIGRATOR
                .iter()
                .filter(|m| m.version <= 209)
                .cloned()
                .collect(),
        ),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    prefix.run(&pool).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO workspace(id,title,branch,created_at,updated_at) VALUES ('ws','W','main','c','u');
         INSERT INTO agent_session(id,workspace_id,name,status,created_at,updated_at,metadata)
           WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100)
           SELECT 'agent-' || i, 'ws', 'A', 'idle', 'c', 'u', '{}' FROM n;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let started = std::time::Instant::now();
    sqlx::query(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?)
         INSERT INTO agent_message(id,agent_id,seq,role,content,created_at)
         SELECT printf('%08d-0000-7000-8000-%012d', i, i), 'agent-' || (i % 100 + 1), i,
                CASE i % 3 WHEN 0 THEN 'tool' WHEN 1 THEN 'user' ELSE 'assistant' END,
                json_array(json_object('type', 'text', 'text',
                  'word' || i || ' ' || substr(hex(randomblob(330)), 1, 660) || ' deploy staging review')),
                'c'
         FROM n",
    )
    .bind(messages)
    .execute(&pool)
    .await
    .unwrap();
    let size: i64 = sqlx::query_scalar(
        "SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    println!(
        "seeded {messages} messages ({} MB) in {:?}",
        size / 1_000_000,
        started.elapsed()
    );
    pool.close().await;

    let started = std::time::Instant::now();
    let store = Store::open(&tmp.path).await.unwrap();
    println!(
        "Store::open with the 0210 migration: {:?}",
        started.elapsed()
    );
    let started = std::time::Instant::now();
    let hits = store
        .search_agent_messages_fts("deploy", None, None, None, None, Some(20))
        .await
        .unwrap();
    println!(
        "search after migration: {} hits in {:?}",
        hits.len(),
        started.elapsed()
    );
    store.close().await;
    let started = std::time::Instant::now();
    let store = Store::open(&tmp.path).await.unwrap();
    println!("Store::open after migration: {:?}", started.elapsed());
    store.close().await;
}
