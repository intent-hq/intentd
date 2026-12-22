//! Unit tests: open a temp `SQLite` DB, run migrations, and round-trip
//! workspaces and notes including the `include_archived` filter.

use std::collections::BTreeMap;
use std::path::PathBuf;

use intent_core::{
    events, now_iso, ActorType, AgentId, AgentSession, AgentStatus, AuthorType, ClientHostInfo,
    ClientId, Comment, CommentAnchor, CommentAnchorType, CommentStatus, CommentType, ContentType,
    Error, EventActor, Hook, HookId, HookListRow, HookState, Note, NoteId, NoteMetadata,
    NoteVersionAuthor, NoteVisibility, Principal, PrincipalId, PrincipalIdentity, TaskMetadata,
    TaskStatus, Workspace, WorkspaceAttention, WorkspaceId, WorkspaceInvite, WorkspaceRole,
    WorkspaceStatus,
};
use serde_json::json;
use sqlx::Row;

use crate::{AgentQueueRow, AutoVacuumActivation, EventQuery, NewEvent, Store, MAX_NOTE_VERSIONS};

mod host_membership;
mod human_attribution;
mod script_initialization;
mod script_monitors;
mod sharing;
mod workspace_auto_archive_disabled;
mod workspace_delete;
mod workspace_label;
mod workspace_plain_folder;
mod workspace_retired;

mod context_usage;
mod derived_index;
mod message_search_id;
mod metadata_key_json;
mod note_line_attribution;
mod note_paging_removal;
mod note_search;
mod note_write_lock;
mod pull_request_workspace;
mod redundant_indexes;
mod sandbox_removal;
mod session_prompt_table;
mod system_notice;
mod timeline_meta;
mod workspace_pr_settled;
mod write_acquire_retry;

#[tokio::test]
async fn workspace_content_clocks_project_only_requested_timestamps_in_batches() {
    let db = TempDb::new();
    let store = Store::open(&db.path).await.unwrap();
    assert!(store
        .workspace_content_clocks(&[])
        .await
        .unwrap()
        .is_empty());
    let included = WorkspaceId::from("included");
    let excluded = WorkspaceId::from("excluded");
    let mut ws = sample_workspace(&included, "included", false);
    ws.created_at = "2026-01-01T00:00:00Z".into();
    ws.last_content_activity = Some("2026-01-02T00:00:00Z".into());
    store.insert_workspace(&ws).await.unwrap();
    store
        .insert_workspace(&sample_workspace(&excluded, "excluded", false))
        .await
        .unwrap();
    // More than one SQL batch, including repeated IDs and missing rows.
    let mut ids: Vec<_> = (0..405)
        .map(|i| WorkspaceId::from(format!("missing-{i}")))
        .collect();
    ids.extend([included.clone(), included.clone()]);
    let clocks = store.workspace_content_clocks(&ids).await.unwrap();
    assert_eq!(clocks.len(), 1);
    assert_eq!(clocks[&included].created_at, ws.created_at);
    assert_eq!(
        clocks[&included].last_content_activity,
        ws.last_content_activity
    );
    assert!(!clocks.contains_key(&excluded));
}

/// A unique temp DB path inside an RAII temp dir: the dir (and with it the
/// `.db`/`-wal`/`-shm` files) is removed on drop, including on panic; set
/// `INTENTD_TEST_KEEP_TMP` (non-empty) to keep it around for debugging.
struct TempDb {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

impl TempDb {
    fn new() -> Self {
        let mut dir = tempfile::Builder::new()
            .prefix("intentd-test-")
            .tempdir()
            .expect("create test temp dir");
        if std::env::var_os("INTENTD_TEST_KEEP_TMP").is_some_and(|v| !v.is_empty()) {
            dir.disable_cleanup(true);
        }
        let path = dir.path().join("store.db");
        Self { _dir: dir, path }
    }
}

fn sample_workspace(id: &WorkspaceId, title: &str, archived: bool) -> Workspace {
    let ts = now_iso();
    Workspace {
        id: id.clone(),
        title: title.to_string(),
        branch: "feature/test".to_string(),
        base_ref: Some("main".to_string()),
        status: if archived {
            WorkspaceStatus::Archived
        } else {
            WorkspaceStatus::Active
        },
        status_message: Some("working".to_string()),
        attention: WorkspaceAttention::Unread,
        created_at: ts.clone(),
        updated_at: ts.clone(),
        last_activity: Some(ts),
        tags: vec!["alpha".to_string(), "beta".to_string()],
        path: Some("/tmp/ws-meta".to_string()),
        repository_path: Some("/tmp/repo".to_string()),
        repository_owner: Some("intent-hq".to_string()),
        repository_name: Some("intentd".to_string()),
        default_model: Some("opus".to_string()),
        pr_number: Some(42),
        archived,
        archived_at: if archived { Some(now_iso()) } else { None },
        ..Default::default()
    }
}

/// The expected list is derived structurally (contiguous from 1, one entry per
/// `migrations/*.sql` file) rather than spelled out literally, so adding a
/// migration never requires editing this test while gaps, duplicates, and files
/// the `sqlx::migrate!` macro silently skipped still fail.
#[tokio::test]
async fn migration_status_reports_current_after_open() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let status = store.migration_status().await.expect("migration status");
    assert!(status.is_current(), "fresh open must apply all migrations");
    let count = i64::try_from(status.expected.len()).expect("migration count fits in i64");
    let contiguous: Vec<i64> = (1..=count).collect();
    assert_eq!(
        status.expected, contiguous,
        "embedded migration versions must be contiguous from 1 (no gaps or duplicates)"
    );
    assert_eq!(
        status.applied, status.expected,
        "fresh open must apply exactly the embedded migrations"
    );
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let sql_files = std::fs::read_dir(&dir)
        .expect("read migrations dir")
        .filter(|entry| {
            entry
                .as_ref()
                .expect("dir entry")
                .file_name()
                .to_string_lossy()
                .ends_with(".sql")
        })
        .count();
    assert_eq!(
        status.expected.len(),
        sql_files,
        "every *.sql file in {dir:?} must be embedded by sqlx::migrate!"
    );
}

/// `Store::open` refuses to run against a database whose `_sqlx_migrations`
/// table records a version not embedded in this build (i.e. the DB was
/// created by a newer intentd): it must surface a clear "downgrades are
/// unsupported" error naming the offending version, not the raw sqlx
/// `VersionMissing` message or a generic migration failure.
#[tokio::test]
async fn open_rejects_database_from_newer_build() {
    let tmp = TempDb::new();
    {
        let store = Store::open(&tmp.path).await.expect("initial open");
        sqlx::query(
            "INSERT INTO _sqlx_migrations \
             (version, description, installed_on, success, checksum, execution_time) \
             VALUES (999999, 'from the future', CURRENT_TIMESTAMP, 1, x'00', 0)",
        )
        .execute(store.write_pool())
        .await
        .expect("seed future migration row");
    }

    let result = Store::open(&tmp.path).await;
    let Err(err) = result else {
        panic!("reopen must refuse a schema from a newer build")
    };
    let msg = err.to_string();
    assert!(msg.contains("downgrades are unsupported"), "got {msg:?}");
    assert!(msg.contains("999999"), "got {msg:?}");
    assert!(
        msg.contains("upgrade intentd to the version that created this database"),
        "got {msg:?}"
    );
}

/// The 0031 backfill derives `repository_name` from the `repository_path`
/// basename for rows missing a name, leaves explicit names untouched, and
/// skips rows without a path. Exercised by re-running the migration SQL
/// against rows shaped like the pre-0031 legacy state (the embedded migrator
/// has already run against an empty DB by the time we can insert rows).
#[tokio::test]
async fn backfill_repository_name_from_path_basename() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let legacy_id = WorkspaceId::new();
    let named_id = WorkspaceId::new();
    let pathless_id = WorkspaceId::new();
    let windows_id = WorkspaceId::new();
    let mut legacy = sample_workspace(&legacy_id, "legacy", false);
    legacy.repository_path = Some("/Users/me/src/describe-workspace".to_string());
    legacy.repository_name = None;
    let named = sample_workspace(&named_id, "named", false);
    let mut pathless = sample_workspace(&pathless_id, "pathless", false);
    pathless.repository_path = None;
    pathless.repository_name = None;
    let mut windows = sample_workspace(&windows_id, "windows", false);
    windows.repository_path = Some(r"C:\Users\me\src\describe-workspace".to_string());
    windows.repository_name = None;
    for ws in [&legacy, &named, &pathless, &windows] {
        store.insert_workspace(ws).await.expect("insert");
    }

    sqlx::raw_sql(include_str!(
        "../migrations/0031_workspace_repository_name_backfill.sql"
    ))
    .execute(store.write_pool())
    .await
    .expect("re-run backfill");

    let get_name = |id: WorkspaceId| {
        let store = store.clone();
        async move { store.get_workspace(&id).await.expect("get").repository_name }
    };
    assert_eq!(
        get_name(legacy_id).await.as_deref(),
        Some("describe-workspace"),
        "NULL name with a path backfills to the basename"
    );
    assert_eq!(
        get_name(named_id).await.as_deref(),
        Some("intentd"),
        "explicit name is never overwritten"
    );
    assert_eq!(
        get_name(pathless_id).await,
        None,
        "no repository_path stays NULL"
    );
    assert_eq!(
        get_name(windows_id).await.as_deref(),
        Some("describe-workspace"),
        "Windows-style `\\` separators backfill to the basename too"
    );
}

/// Migration 0034 heals legacy rows where `intent-services::create_workspace`
/// seeded `title = id` (slug-shaped placeholder from before the Untitled-parity
/// fix): it clears those to `""` so the FE renders "Untitled". User-typed
/// titles that differ from the id are preserved verbatim, and the
/// Chief-of-Staff row (`id = '__chief__'`) is exempted. The rare collision
/// case — a user title that happens to equal the workspace id — is
/// indistinguishable from a slug seed at rest and is also cleared; this is an
/// accepted trade-off documented on the collision row below.
#[tokio::test]
async fn heal_slug_seeded_titles_clears_only_matching_rows() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    // Legacy slug-seeded row: `title == id` — should be cleared.
    let slug_id = WorkspaceId::from("amber-fox");
    let mut slug = sample_workspace(&slug_id, "amber-fox", false);
    slug.repository_name = Some("intentd".to_string());
    // Row with a real user title — must be preserved verbatim.
    let user_id = WorkspaceId::new();
    let user = sample_workspace(&user_id, "Add dark mode support", false);
    // Row with a title that already equals `""` — must stay `""`.
    let empty_id = WorkspaceId::new();
    let empty = sample_workspace(&empty_id, "", false);
    // Coincidental collision: user-typed title happens to match the id shape.
    // The heal cannot distinguish this from a slug seed, and the task note is
    // explicit that clearing it is the accepted trade-off (slug-seeded rows
    // are the reference case). Documented here so the assertion is intentional.
    let collision_id = WorkspaceId::from("blue-heron");
    let collision = sample_workspace(&collision_id, "blue-heron", false);

    for ws in [&slug, &user, &empty, &collision] {
        store.insert_workspace(ws).await.expect("insert");
    }

    sqlx::raw_sql(include_str!(
        "../migrations/0034_workspace_title_untitled_heal.sql"
    ))
    .execute(store.write_pool())
    .await
    .expect("re-run heal");

    assert_eq!(
        store.get_workspace(&slug_id).await.unwrap().title,
        "",
        "slug-seeded title cleared"
    );
    assert_eq!(
        store.get_workspace(&user_id).await.unwrap().title,
        "Add dark mode support",
        "user-set title preserved"
    );
    assert_eq!(
        store.get_workspace(&empty_id).await.unwrap().title,
        "",
        "already-empty title stays empty"
    );
    assert_eq!(
        store.get_workspace(&collision_id).await.unwrap().title,
        "",
        "collision case documented: title=id rows are cleared"
    );

    // Chief-of-Staff (seeded by migration 0033) keeps its canonical title,
    // guaranteed by the `id != '__chief__'` clause in the heal SQL.
    let chief = store
        .get_workspace(&WorkspaceId::from("__chief__"))
        .await
        .expect("chief row present");
    assert_eq!(chief.title, "Chief of Staff");
}

#[tokio::test]
async fn workspace_round_trip_and_archive_filter() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let active_id = WorkspaceId::new();
    let archived_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&active_id, "Active WS", false))
        .await
        .expect("insert active");
    store
        .insert_workspace(&sample_workspace(&archived_id, "Archived WS", true))
        .await
        .expect("insert archived");

    let all = store
        .list_workspaces(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
        .await
        .expect("list all");
    assert_eq!(all.len(), 2);

    let visible = store
        .list_workspaces(intent_core::WorkspaceListFilter::ACTIVE)
        .await
        .expect("list visible");
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].id, active_id);

    let got = &visible[0];
    assert_eq!(got.title, "Active WS");
    assert_eq!(got.branch, "feature/test");
    assert_eq!(got.tags, vec!["alpha".to_string(), "beta".to_string()]);
    assert_eq!(got.status, WorkspaceStatus::Active);
    assert_eq!(got.attention, WorkspaceAttention::Unread);
    assert_eq!(got.pr_number, Some(42));
    assert_eq!(got.repository_name, Some("intentd".to_string()));
    // `path` and `repository_path` survive insert → list (§9.1 TS parity).
    assert_eq!(got.path, Some("/tmp/ws-meta".to_string()));
    assert_eq!(got.repository_path, Some("/tmp/repo".to_string()));
    assert!(!got.archived);
}

/// `unarchive_workspace_if_archived` is a single atomic flip: the archived
/// row flips exactly once (`true`), a repeat call — or one against an
/// already-Active row — declines (`false`, row untouched), and a missing
/// workspace reports `NotFound`.
#[tokio::test]
async fn workspace_conditional_unarchive_flips_exactly_once() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&id, "Archived WS", true))
        .await
        .expect("insert archived");

    let ts = now_iso();
    let flipped = store
        .unarchive_workspace_if_archived(&id, &ts)
        .await
        .expect("first flip");
    assert!(flipped, "the archived row flips");
    let row = store.get_workspace(&id).await.expect("row after flip");
    assert!(!row.archived);
    assert_eq!(row.status, WorkspaceStatus::Active);
    assert_eq!(row.archived_at, None);
    assert_eq!(row.updated_at, ts);

    // The losing racer: the row is Active now, so the guard declines and
    // nothing (including `updated_at`) is rewritten.
    let again = store
        .unarchive_workspace_if_archived(&id, &now_iso())
        .await
        .expect("second call");
    assert!(!again, "an Active row declines the flip");
    let row = store.get_workspace(&id).await.expect("row after decline");
    assert_eq!(row.updated_at, ts, "a declined flip touches nothing");

    let missing = store
        .unarchive_workspace_if_archived(&WorkspaceId::new(), &now_iso())
        .await;
    assert!(
        matches!(missing, Err(Error::NotFound(_))),
        "missing workspace reports NotFound, got {missing:?}"
    );
}

/// `bump_workspace_last_activity` (monorepo#1580) is scoped and monotonic:
/// it writes only `last_activity` (never `updated_at` or any other column),
/// declines a stale or equal timestamp, fills a NULL column, overwrites a
/// malformed stored value, tolerates differing fractional-second precision,
/// and reports `NotFound` for a missing workspace.
#[tokio::test]
async fn workspace_last_activity_bump_is_scoped_and_monotonic() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let id = WorkspaceId::new();
    let mut seed = sample_workspace(&id, "Bump WS", false);
    seed.last_activity = None;
    seed.updated_at = "2020-01-01T00:00:00Z".to_string();
    store.insert_workspace(&seed).await.expect("insert");

    // NULL column: first bump writes.
    assert!(store
        .bump_workspace_last_activity(&id, "2026-01-01T00:00:00Z")
        .await
        .expect("bump from null"));
    let got = store.get_workspace(&id).await.expect("get");
    assert_eq!(got.last_activity.as_deref(), Some("2026-01-01T00:00:00Z"));
    // Scoped: no other column moved.
    assert_eq!(got.updated_at, "2020-01-01T00:00:00Z");
    assert_eq!(got.title, "Bump WS");

    // Newer wins even with coarser fractional-second precision on the stored
    // side (julianday comparison, not lexicographic).
    assert!(store
        .bump_workspace_last_activity(&id, "2026-01-01T00:00:00.500Z")
        .await
        .expect("bump newer"));
    assert_eq!(
        store
            .get_workspace(&id)
            .await
            .expect("get")
            .last_activity
            .as_deref(),
        Some("2026-01-01T00:00:00.500Z")
    );

    // Older declines, leaving the stored value intact.
    assert!(!store
        .bump_workspace_last_activity(&id, "2025-06-01T00:00:00Z")
        .await
        .expect("bump older"));
    // Equal declines too.
    assert!(!store
        .bump_workspace_last_activity(&id, "2026-01-01T00:00:00.500Z")
        .await
        .expect("bump equal"));
    // Malformed input never writes.
    assert!(!store
        .bump_workspace_last_activity(&id, "not-a-timestamp")
        .await
        .expect("bump malformed"));
    assert_eq!(
        store
            .get_workspace(&id)
            .await
            .expect("get")
            .last_activity
            .as_deref(),
        Some("2026-01-01T00:00:00.500Z")
    );
    assert_eq!(
        store.get_workspace(&id).await.expect("get").updated_at,
        "2020-01-01T00:00:00Z"
    );

    // A malformed STORED value parses to NULL and is treated as older, so the
    // bump repairs a corrupted column.
    let corrupt_id = WorkspaceId::new();
    let mut corrupt = sample_workspace(&corrupt_id, "Corrupt WS", false);
    corrupt.last_activity = Some("not-a-timestamp".to_string());
    store.insert_workspace(&corrupt).await.expect("insert");
    assert!(store
        .bump_workspace_last_activity(&corrupt_id, "2026-01-01T00:00:00Z")
        .await
        .expect("bump over malformed stored value"));
    assert_eq!(
        store
            .get_workspace(&corrupt_id)
            .await
            .expect("get")
            .last_activity
            .as_deref(),
        Some("2026-01-01T00:00:00Z")
    );

    // Missing workspace → NotFound.
    assert!(matches!(
        store
            .bump_workspace_last_activity(&WorkspaceId::from("nope"), "2026-01-01T00:00:00Z")
            .await,
        Err(intent_core::Error::NotFound(_))
    ));
}

/// Regression (monorepo#1585): `update_workspace` — the full-row replace —
/// routes `last_activity` through the same monotonic guard as
/// `bump_workspace_last_activity`, so a get → mutate → write flow whose read
/// predated a concurrent bump can no longer silently revert (or clear) the
/// column. A newer candidate still advances it through the same write.
#[tokio::test]
async fn workspace_full_row_update_cannot_regress_last_activity() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let id = WorkspaceId::new();
    let mut seed = sample_workspace(&id, "Clobber WS", false);
    seed.last_activity = None;
    store.insert_workspace(&seed).await.expect("insert");

    // Stale snapshot read BEFORE a concurrent bump lands (the monorepo#1585
    // interleaving: debounce bump vs. get → mutate → update_workspace).
    let stale = store.get_workspace(&id).await.expect("stale read");
    assert!(store
        .bump_workspace_last_activity(&id, "2026-01-01T00:00:00Z")
        .await
        .expect("bump"));

    // Full-row write off the stale snapshot (`last_activity: None`): every
    // other column replaces, the bumped column holds.
    let mut renamed = stale.clone();
    renamed.title = "Renamed".to_string();
    store
        .update_workspace(&renamed)
        .await
        .expect("update stale");
    let got = store.get_workspace(&id).await.expect("get");
    assert_eq!(got.title, "Renamed", "other columns still full-row replace");
    assert_eq!(
        got.last_activity.as_deref(),
        Some("2026-01-01T00:00:00Z"),
        "a None candidate must not clear the bumped column"
    );

    // An older candidate is declined, leaving the stored value intact.
    let mut older = got.clone();
    older.last_activity = Some("2020-01-01T00:00:00Z".to_string());
    store.update_workspace(&older).await.expect("update older");
    assert_eq!(
        store
            .get_workspace(&id)
            .await
            .expect("get")
            .last_activity
            .as_deref(),
        Some("2026-01-01T00:00:00Z"),
        "a stale candidate must not walk last_activity backwards"
    );

    // A malformed candidate never writes.
    let mut malformed = got.clone();
    malformed.last_activity = Some("not-a-timestamp".to_string());
    store
        .update_workspace(&malformed)
        .await
        .expect("update malformed");
    assert_eq!(
        store
            .get_workspace(&id)
            .await
            .expect("get")
            .last_activity
            .as_deref(),
        Some("2026-01-01T00:00:00Z")
    );

    // A newer candidate advances the column through the same write.
    let mut newer = got.clone();
    newer.last_activity = Some("2027-01-01T00:00:00Z".to_string());
    store.update_workspace(&newer).await.expect("update newer");
    assert_eq!(
        store
            .get_workspace(&id)
            .await
            .expect("get")
            .last_activity
            .as_deref(),
        Some("2027-01-01T00:00:00Z")
    );
}

#[tokio::test]
async fn workspace_get_update_delete() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&id, "Original", false))
        .await
        .expect("insert");

    // get
    let got = store.get_workspace(&id).await.expect("get");
    assert_eq!(got.title, "Original");

    // missing get → NotFound
    let missing = store.get_workspace(&WorkspaceId::from("nope")).await;
    assert!(matches!(missing, Err(intent_core::Error::NotFound(_))));

    // `path`/`repository_path` round-trip through insert → get.
    assert_eq!(got.path, Some("/tmp/ws-meta".to_string()));
    assert_eq!(got.repository_path, Some("/tmp/repo".to_string()));

    // update (full row replace)
    let mut updated = got.clone();
    updated.title = "Renamed".to_string();
    updated.attention = WorkspaceAttention::None;
    updated.tags = vec!["x".to_string()];
    updated.path = Some("/tmp/ws-meta2".to_string());
    updated.repository_path = Some("/tmp/repo2".to_string());
    store.update_workspace(&updated).await.expect("update");
    let reread = store.get_workspace(&id).await.expect("reget");
    assert_eq!(reread.title, "Renamed");
    assert_eq!(reread.attention, WorkspaceAttention::None);
    assert_eq!(reread.tags, vec!["x".to_string()]);
    assert_eq!(reread.path, Some("/tmp/ws-meta2".to_string()));
    assert_eq!(reread.repository_path, Some("/tmp/repo2".to_string()));

    // update missing → NotFound
    let mut ghost = updated.clone();
    ghost.id = WorkspaceId::from("nope");
    assert!(matches!(
        store.update_workspace(&ghost).await,
        Err(intent_core::Error::NotFound(_))
    ));

    // delete
    store.delete_workspace(&id).await.expect("delete");
    assert!(matches!(
        store.get_workspace(&id).await,
        Err(intent_core::Error::NotFound(_))
    ));
    // delete missing → NotFound
    assert!(matches!(
        store.delete_workspace(&id).await,
        Err(intent_core::Error::NotFound(_))
    ));
}

/// `pull_requests` (the persisted `Vec<PullRequestInfo>` alongside the
/// `active_pull_request` scalar) round-trips through insert → get → update →
/// get, including a clear back to `None` (§7.6). Migration 0035 adds the
/// column; the store maps it as a JSON TEXT payload.
#[tokio::test]
async fn workspace_pull_requests_round_trip_and_clear() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let id = WorkspaceId::new();
    let mut ws = sample_workspace(&id, "PR list", false);
    let pr = intent_core::PullRequestInfo {
        id: "pr-1".to_string(),
        number: 7,
        url: "https://example.com/pr/7".to_string(),
        title: "Add feature".to_string(),
        status: intent_core::PullRequestStatus::Open,
        created_at: now_iso(),
        updated_at: now_iso(),
        base_ref: Some("main".to_string()),
        head_ref: Some("feature/foo".to_string()),
        head_sha: None,
        author: None,
        mergeable: None,
        mergeable_state: None,
        is_draft: None,
        is_in_merge_queue: None,
    };
    ws.pull_requests = Some(vec![pr.clone()]);
    store.insert_workspace(&ws).await.expect("insert");

    let got = store.get_workspace(&id).await.expect("get");
    assert_eq!(got.pull_requests.as_deref(), Some(&[pr][..]));

    // Clear via update: `pull_requests = None` drops the column.
    let mut cleared = got.clone();
    cleared.pull_requests = None;
    store.update_workspace(&cleared).await.expect("update");
    let reread = store.get_workspace(&id).await.expect("re-get");
    assert!(reread.pull_requests.is_none());
}

/// `context_links` round-trips through insert → get and clears via a full-row
/// update (`None` drops the JSON column, so the wire shape omits it again).
#[tokio::test]
async fn workspace_context_links_round_trip_and_clear() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let id = WorkspaceId::new();
    let mut ws = sample_workspace(&id, "Context links", false);
    let links = vec![
        intent_core::ContextLink {
            kind: intent_core::ContextLinkKind::Issue,
            url: "https://github.com/intent-hq/intent/issues/42".to_string(),
            owner: "intent-hq".to_string(),
            repo: "intent".to_string(),
            number: 42,
        },
        intent_core::ContextLink {
            kind: intent_core::ContextLinkKind::Pr,
            url: "https://github.com/intent-hq/intentd/pull/7".to_string(),
            owner: "intent-hq".to_string(),
            repo: "intentd".to_string(),
            number: 7,
        },
    ];
    ws.context_links = Some(links.clone());
    store.insert_workspace(&ws).await.expect("insert");

    let got = store.get_workspace(&id).await.expect("get");
    assert_eq!(got.context_links.as_deref(), Some(&links[..]));

    // Clear via update: `context_links = None` drops the column.
    let mut cleared = got.clone();
    cleared.context_links = None;
    store.update_workspace(&cleared).await.expect("update");
    let reread = store.get_workspace(&id).await.expect("re-get");
    assert!(reread.context_links.is_none());
}

/// The generic full-row `update_workspace` never writes the archive
/// lifecycle (PR #2066 review, round 3): a snapshot read BEFORE a concurrent
/// archive, written back AFTER it, keeps its card edit but cannot flip
/// `archived` / `archived_at` / `status` back — those columns move only
/// through the scoped, fenced flips. Symmetric for a snapshot that predates
/// an unarchive, and a snapshot that asks for `Archived` on its own cannot
/// archive a live row either.
#[tokio::test]
async fn workspace_update_never_writes_archive_lifecycle() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&id, "Before", false))
        .await
        .expect("insert");
    let mut stale = store.get_workspace(&id).await.expect("snapshot");
    let archived_at = now_iso();
    store
        .archive_workspace_detaching_guests(&id, &archived_at)
        .await
        .expect("concurrent archive");

    stale.title = "Renamed from a stale snapshot".to_string();
    stale.updated_at = now_iso();
    store
        .update_workspace(&stale)
        .await
        .expect("stale full-row write");
    let after = store.get_workspace(&id).await.expect("re-get");
    assert_eq!(after.title, "Renamed from a stale snapshot");
    assert!(after.archived, "stale snapshot must not resurrect archived");
    assert_eq!(after.archived_at.as_deref(), Some(archived_at.as_str()));
    assert_eq!(after.status, WorkspaceStatus::Archived);

    // Even an explicit request to unarchive through the generic write holds.
    let mut explicit = after.clone();
    explicit.archived = false;
    explicit.archived_at = None;
    explicit.status = WorkspaceStatus::Active;
    store.update_workspace(&explicit).await.expect("write");
    let held = store.get_workspace(&id).await.expect("re-get");
    assert!(held.archived);
    assert_eq!(held.status, WorkspaceStatus::Archived);

    // Snapshot read while archived, written after the scoped unarchive.
    let mut stale_archived = store.get_workspace(&id).await.expect("snapshot");
    assert!(store
        .unarchive_workspace_if_archived(&id, &now_iso())
        .await
        .expect("unarchive"));
    stale_archived.title = "Renamed again".to_string();
    store
        .update_workspace(&stale_archived)
        .await
        .expect("stale write");
    let live = store.get_workspace(&id).await.expect("re-get");
    assert_eq!(live.title, "Renamed again");
    assert!(!live.archived, "stale snapshot must not re-archive");
    assert!(live.archived_at.is_none());
    assert_eq!(live.status, WorkspaceStatus::Active);

    // `status: Archived` alone cannot archive a live row; other statuses
    // still write through the generic path.
    let mut wants_archived = live.clone();
    wants_archived.status = WorkspaceStatus::Archived;
    store
        .update_workspace(&wants_archived)
        .await
        .expect("write");
    assert_eq!(
        store.get_workspace(&id).await.expect("re-get").status,
        WorkspaceStatus::Active
    );
    let mut inactive = live.clone();
    inactive.status = WorkspaceStatus::Inactive;
    store.update_workspace(&inactive).await.expect("write");
    assert_eq!(
        store.get_workspace(&id).await.expect("re-get").status,
        WorkspaceStatus::Inactive
    );
}

/// `update_workspace_pr_linkage` writes ONLY the PR columns + `updated_at`:
/// a stale snapshot carrying old values for other columns (title, archived)
/// must never clobber a concurrent mutation of those columns.
#[tokio::test]
async fn workspace_pr_linkage_update_is_scoped() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&id, "Before", false))
        .await
        .expect("insert");
    // Stale snapshot taken before a concurrent full-row mutation.
    let mut stale = store.get_workspace(&id).await.expect("snapshot");

    let mut concurrent = store.get_workspace(&id).await.expect("get");
    concurrent.title = "Renamed meanwhile".to_string();
    store
        .update_workspace(&concurrent)
        .await
        .expect("concurrent mutation");
    store
        .archive_workspace_detaching_guests(&id, &now_iso())
        .await
        .expect("concurrent archive");

    stale.pr_number = Some(99);
    stale.pr_url = Some("https://example.com/pr/99".to_string());
    stale.pr_status = Some(intent_core::PullRequestStatus::Merged);
    stale.updated_at = now_iso();
    store
        .update_workspace_pr_linkage(&stale)
        .await
        .expect("scoped pr write");

    let after = store.get_workspace(&id).await.expect("re-get");
    assert_eq!(after.pr_number, Some(99), "pr columns written");
    assert_eq!(
        after.pr_status,
        Some(intent_core::PullRequestStatus::Merged)
    );
    assert_eq!(
        after.title, "Renamed meanwhile",
        "stale snapshot must not clobber a concurrent title edit"
    );
    assert!(after.archived, "stale snapshot must not resurrect archived");

    let missing = store
        .update_workspace_pr_linkage(&sample_workspace(&WorkspaceId::new(), "?", false))
        .await;
    assert!(matches!(missing, Err(crate::Error::NotFound(_))));
}

/// `delete_workspace` records a tombstone so `workspace_id_ever_used` keeps
/// reporting the id as used after the row is gone — `workspace.create` relies
/// on this to never recycle a deleted workspace id.
#[tokio::test]
async fn delete_workspace_tombstones_id() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let id = WorkspaceId::from("auth-fix");
    assert!(
        !store.workspace_id_ever_used(&id).await.expect("unused"),
        "never-created id reports unused"
    );

    store
        .insert_workspace(&sample_workspace(&id, "WS", false))
        .await
        .expect("insert");
    assert!(
        store.workspace_id_ever_used(&id).await.expect("live"),
        "live row reports used"
    );

    store.delete_workspace(&id).await.expect("delete");
    assert!(matches!(
        store.get_workspace(&id).await,
        Err(intent_core::Error::NotFound(_))
    ));
    assert!(
        store.workspace_id_ever_used(&id).await.expect("tombstone"),
        "deleted id stays used via the tombstone"
    );

    // A NotFound delete records no tombstone for a never-created id.
    let ghost = WorkspaceId::from("ghost-id");
    assert!(matches!(
        store.delete_workspace(&ghost).await,
        Err(intent_core::Error::NotFound(_))
    ));
    assert!(
        !store.workspace_id_ever_used(&ghost).await.expect("ghost"),
        "failed delete of an unknown id leaves it unused"
    );
}

#[tokio::test]
async fn note_round_trip() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");

    let ts = now_iso();
    let note = Note {
        id: NoteId::new(),
        workspace_id: ws_id.clone(),
        title: "Spec".to_string(),
        content: "# Hello".to_string(),
        content_type: ContentType::Markdown,
        tags: vec!["spec".to_string()],
        is_pinned: true,
        is_archived: false,
        is_default: true,
        parent_id: None,
        visibility: NoteVisibility::Workspace,
        metadata: NoteMetadata {
            task: Some(TaskMetadata {
                status: TaskStatus::InProgress,
                ..Default::default()
            }),
        },
        created_at: ts.clone(),
        rev: 0,
        updated_at: ts,
    };
    store.insert_note(&note).await.expect("insert note");

    let notes = store.list_notes(&ws_id).await.expect("list notes");
    assert_eq!(notes.len(), 1);
    let got = &notes[0];
    assert_eq!(got.id, note.id);
    assert_eq!(got.title, "Spec");
    assert_eq!(got.content, "# Hello");
    assert_eq!(got.content_type, ContentType::Markdown);
    assert_eq!(got.tags, vec!["spec".to_string()]);
    assert!(got.is_pinned);
    assert!(got.is_default);
    assert_eq!(
        got.metadata.task.as_ref().map(|t| t.status),
        Some(TaskStatus::InProgress)
    );

    let fetched = store.get_note(&ws_id, &note.id).await.expect("get note");
    assert_eq!(fetched.id, note.id);
}

/// `count_tasks_by_status`: one GROUP BY aggregate over
/// `json_extract(task_json, '$.status')` keyed by the wire status string —
/// every task note in the workspace regardless of parent/archive state
/// except the spec itself (`task.list` population parity), non-task notes
/// ignored, absent statuses absent, an unknown stored status folded into
/// `not_started`, and scoped per workspace.
#[tokio::test]
async fn count_tasks_by_status_groups_by_wire_status() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");

    let ts = now_iso();
    let mk_note = |id: &str, status: Option<TaskStatus>, archived: bool| Note {
        id: NoteId::from(id),
        workspace_id: ws_id.clone(),
        title: id.to_string(),
        content: "body".to_string(),
        content_type: ContentType::Markdown,
        tags: vec![],
        is_pinned: false,
        is_archived: archived,
        is_default: false,
        parent_id: None,
        visibility: NoteVisibility::Workspace,
        metadata: NoteMetadata {
            task: status.map(|status| TaskMetadata {
                status,
                ..Default::default()
            }),
        },
        created_at: ts.clone(),
        rev: 0,
        updated_at: ts.clone(),
    };
    for (id, status, archived) in [
        ("t-review", Some(TaskStatus::ReviewRequired), false),
        ("t-prog-1", Some(TaskStatus::InProgress), false),
        ("t-prog-2", Some(TaskStatus::InProgress), true),
        ("t-done", Some(TaskStatus::Complete), false),
        ("t-cancel", Some(TaskStatus::Cancelled), false),
        ("n-plain", None, false),
        // A spec carrying task metadata is excluded, like `task.list`.
        ("spec", Some(TaskStatus::Blocked), false),
    ] {
        store
            .insert_note(&mk_note(id, status, archived))
            .await
            .expect("insert");
    }
    // An unrecognised stored status folds into `not_started`.
    sqlx::query("UPDATE note SET task_json = '{\"status\":\"bogus\"}' WHERE id = 't-done'")
        .execute(store.write_pool())
        .await
        .expect("corrupt status");

    let counts = store.count_tasks_by_status(&ws_id).await.expect("counts");
    let expected: BTreeMap<String, u64> = [
        ("cancelled".to_string(), 1),
        ("in_progress".to_string(), 2),
        ("not_started".to_string(), 1),
        ("review_required".to_string(), 1),
    ]
    .into_iter()
    .collect();
    assert_eq!(counts, expected);
    assert!(
        !counts.contains_key("blocked"),
        "spec row with task metadata must not be counted: {counts:?}"
    );

    // Scoped per workspace: another workspace reads empty.
    let other = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&other, "Other", false))
        .await
        .expect("insert other ws");
    assert!(store
        .count_tasks_by_status(&other)
        .await
        .expect("other counts")
        .is_empty());
}

#[tokio::test]
async fn note_exists_is_workspace_scoped() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_a = WorkspaceId::new();
    let ws_b = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_a, "A", false))
        .await
        .expect("insert A");
    store
        .insert_workspace(&sample_workspace(&ws_b, "B", false))
        .await
        .expect("insert B");

    let mut note = stray_note(&ws_a, "spec", "Spec");
    note.content = "large body".repeat(10_000);
    store.insert_note(&note).await.expect("insert note");

    assert!(store
        .note_exists(&ws_a, &NoteId::from("spec"))
        .await
        .expect("existing note"));
    assert!(!store
        .note_exists(&ws_a, &NoteId::from("missing"))
        .await
        .expect("missing note"));
    assert!(!store
        .note_exists(&ws_b, &NoteId::from("spec"))
        .await
        .expect("same id in other workspace"));
}

/// `max_note_updated_at` (monorepo#3058): the newest note `updated_at` per
/// workspace as a single aggregate — `None` for a workspace with no notes,
/// the max across notes otherwise, matching what folding hydrated
/// `list_notes` rows would produce. Backs the `lastActivity` derivation on
/// the hot list/get emit paths without note-body hydration.
#[tokio::test]
async fn max_note_updated_at_matches_list_notes_fold() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");

    // No notes: the aggregate reads None (SQL MAX over zero rows is NULL).
    assert_eq!(
        store.max_note_updated_at(&ws_id).await.expect("empty max"),
        None
    );

    let mk_note = |id: &str, updated_at: &str| Note {
        id: NoteId::from(id),
        workspace_id: ws_id.clone(),
        title: id.to_string(),
        content: "body".to_string(),
        content_type: ContentType::Markdown,
        tags: vec![],
        is_pinned: false,
        is_archived: false,
        is_default: false,
        parent_id: None,
        visibility: NoteVisibility::Workspace,
        metadata: NoteMetadata::default(),
        created_at: updated_at.to_string(),
        rev: 0,
        updated_at: updated_at.to_string(),
    };
    for (id, ts) in [
        ("n-old", "2026-01-01T00:00:00Z"),
        ("n-new", "2026-03-01T00:00:00Z"),
        ("n-mid", "2026-02-01T00:00:00Z"),
    ] {
        store.insert_note(&mk_note(id, ts)).await.expect("insert");
    }

    let max = store.max_note_updated_at(&ws_id).await.expect("max");
    assert_eq!(max.as_deref(), Some("2026-03-01T00:00:00Z"));

    // Parity with the old fold over hydrated rows.
    let notes = store.list_notes(&ws_id).await.expect("list");
    let folded = notes.iter().map(|n| n.updated_at.as_str()).max();
    assert_eq!(max.as_deref(), folded);

    // Scoped per workspace: another workspace's notes never leak in.
    let other = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&other, "Other", false))
        .await
        .expect("insert other ws");
    assert_eq!(
        store.max_note_updated_at(&other).await.expect("other max"),
        None
    );

    // The aggregate must be answered from the covering
    // idx_note_workspace_updated_at index — never by visiting note rows
    // (whose bodies can be large), or the O(notes) read this replaces
    // silently returns (monorepo#3058).
    let details: Vec<String> =
        sqlx::query("EXPLAIN QUERY PLAN SELECT MAX(updated_at) FROM note WHERE workspace_id = ?")
            .bind(&ws_id.0)
            .fetch_all(store.read_pool())
            .await
            .expect("explain query plan")
            .iter()
            .map(|row| row.get::<String, _>("detail"))
            .collect();
    assert!(
        details
            .iter()
            .any(|d| d.contains("COVERING INDEX idx_note_workspace_updated_at")),
        "aggregate must use the covering index, plan: {details:?}"
    );
}

#[tokio::test]
async fn note_version_append_list_get_and_prune() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");

    let ts = now_iso();
    let mut note = Note {
        id: NoteId::new(),
        workspace_id: ws_id.clone(),
        title: "Versioned".to_string(),
        content: String::new(),
        content_type: ContentType::Markdown,
        tags: vec![],
        is_pinned: false,
        is_archived: false,
        is_default: false,
        parent_id: None,
        visibility: NoteVisibility::Workspace,
        metadata: NoteMetadata::default(),
        created_at: ts.clone(),
        rev: 0,
        updated_at: ts.clone(),
    };
    store.insert_note(&note).await.expect("insert note");

    let author = NoteVersionAuthor {
        id: "system".to_string(),
        name: "intentd".to_string(),
        author_type: "system".to_string(),
    };
    // Append MAX + 5 versions; only the newest MAX survive the prune.
    let total = MAX_NOTE_VERSIONS + 5;
    for i in 1..=total {
        note.content = format!("content v{i}");
        let v = store
            .append_note_version(&note, &author, &ts, note.rev)
            .await
            .expect("append version");
        assert_eq!(v, i, "version numbers are strictly increasing");
    }

    let versions = store
        .list_note_versions(&ws_id, &note.id)
        .await
        .expect("list versions");
    assert_eq!(
        versions.len(),
        usize::try_from(MAX_NOTE_VERSIONS).expect("value fits in usize")
    );
    assert_eq!(versions.first().map(|e| e.v), Some(6), "oldest 5 pruned");
    assert_eq!(versions.last().map(|e| e.v), Some(total));
    assert!(versions.iter().all(|e| e.entry_type == "snapshot"));
    assert_eq!(
        versions.last().map(|e| e.content_length),
        Some(i64::try_from(note.content.len()).expect("value fits in i64"))
    );

    let got = store
        .get_note_version(&ws_id, &note.id, 6)
        .await
        .expect("get version 6");
    assert_eq!(got.content, "content v6");
    assert_eq!(got.author.author_type, "system");
    // Pruned and never-existing versions are NotFound.
    assert!(store.get_note_version(&ws_id, &note.id, 5).await.is_err());
    assert!(store
        .get_note_version(&ws_id, &note.id, total + 1)
        .await
        .is_err());

    // Deleting the note cascades to its versions.
    store
        .delete_note(&ws_id, &note.id)
        .await
        .expect("delete note");
    let after = store
        .list_note_versions(&ws_id, &note.id)
        .await
        .expect("list after delete");
    assert!(after.is_empty(), "note delete cascades to note_version");
}

/// Every content write records the note's post-write `rev` on its
/// `note_version` row: `update_note` / `update_note_versioned` return the
/// bumped `rev` (`RETURNING rev`), `append_note_version` stores it, and
/// `get_note_version_content_by_rev` recovers the content as of that rev —
/// the exact snapshot for a content rev, the preceding content snapshot for a
/// metadata-only rev bump, `None` for a rev older than the oldest retained
/// snapshot (pruned or predating the note); pre-migration `NULL` rows never
/// match.
#[tokio::test]
async fn note_version_records_rev_and_looks_up_base_by_rev() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");

    let ts = now_iso();
    let mut note = Note {
        id: NoteId::new(),
        workspace_id: ws_id.clone(),
        title: "Rev".to_string(),
        content: "base".to_string(),
        content_type: ContentType::Markdown,
        tags: vec![],
        is_pinned: false,
        is_archived: false,
        is_default: false,
        parent_id: None,
        visibility: NoteVisibility::Workspace,
        metadata: NoteMetadata::default(),
        created_at: ts.clone(),
        rev: 0,
        updated_at: ts.clone(),
    };
    store.insert_note(&note).await.expect("insert note");
    let author = NoteVersionAuthor {
        id: "user".to_string(),
        name: "User".to_string(),
        author_type: "user".to_string(),
    };
    // Snapshot right after insert carries the insert rev (0).
    store
        .append_note_version(&note, &author, &ts, note.rev)
        .await
        .expect("append v1");

    // Versioned write: the returned rev is the post-write rev (0 → 1) and
    // matches what the row now carries.
    note.content = "one".to_string();
    let rev1 = store
        .update_note_versioned(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
            Some(0),
        )
        .await
        .expect("versioned update");
    assert_eq!(rev1, 1);
    assert_eq!(
        store.get_note(&ws_id, &note.id).await.expect("get").rev,
        rev1
    );
    store
        .append_note_version(&note, &author, &ts, rev1)
        .await
        .expect("append v2");

    // Unconditional write: same contract (1 → 2).
    note.content = "two".to_string();
    let rev2 = store
        .update_note(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
        )
        .await
        .expect("update");
    assert_eq!(rev2, 2);
    store
        .append_note_version(&note, &author, &ts, rev2)
        .await
        .expect("append v3");

    // Base lookup by (workspace, note, rev): a content rev is an exact hit.
    let by_rev = |rev: i64| store.get_note_version_content_by_rev(&ws_id, &note.id, rev);
    assert_eq!(by_rev(0).await.expect("rev 0"), Some("base".to_string()));
    assert_eq!(by_rev(1).await.expect("rev 1"), Some("one".to_string()));
    assert_eq!(by_rev(2).await.expect("rev 2"), Some("two".to_string()));
    // A rev older than the oldest snapshot has no base.
    assert_eq!(by_rev(-1).await.expect("rev -1"), None);
    // Scoped by workspace: another workspace id never matches.
    assert_eq!(
        store
            .get_note_version_content_by_rev(&WorkspaceId::new(), &note.id, 1)
            .await
            .expect("other ws"),
        None
    );

    // A metadata-only write bumps rev without a snapshot (2 → 3): the
    // content as of rev 3 is the last content-write snapshot at or below it.
    note.is_pinned = true;
    let rev3 = store
        .update_note(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
        )
        .await
        .expect("metadata update");
    assert_eq!(rev3, 3);
    assert_eq!(
        by_rev(3).await.expect("metadata-only rev 3"),
        Some("two".to_string())
    );

    // A pre-migration row (`rev IS NULL`) never matches a base lookup even
    // when `v` lines up with a rev a writer might send: with rev 1's snapshot
    // NULLed out, the lookup falls back to the newest non-NULL rev below it.
    sqlx::query("UPDATE note_version SET rev = NULL WHERE note_id = ? AND v = 2")
        .bind(&note.id.0)
        .execute(store.write_pool())
        .await
        .expect("null out rev");
    assert_eq!(
        by_rev(1).await.expect("rev 1 after NULL"),
        Some("base".to_string())
    );

    // Once the rev's snapshot is pruned past MAX_NOTE_VERSIONS the base is
    // gone: `None`, not an error.
    for _ in 0..MAX_NOTE_VERSIONS {
        note.content = "churn".to_string();
        let rev = store
            .update_note(
                &store.lock_note_content(&note.workspace_id, &note.id).await,
                &note,
            )
            .await
            .expect("churn update");
        store
            .append_note_version(&note, &author, &ts, rev)
            .await
            .expect("churn append");
    }
    assert_eq!(by_rev(0).await.expect("pruned rev 0"), None);
    assert_eq!(by_rev(2).await.expect("pruned rev 2"), None);
    assert_eq!(by_rev(3).await.expect("pruned rev 3"), None);
    let latest = store.get_note(&ws_id, &note.id).await.expect("get").rev;
    assert_eq!(
        by_rev(latest).await.expect("latest rev"),
        Some("churn".to_string())
    );
}

/// A failed statement inside `append_note_version`'s transaction rolls the
/// whole write back and leaves the pooled write connection usable: appending
/// for an absent note trips the composite `(note_id, workspace_id)` FK at
/// INSERT time (`foreign_keys = ON`), nothing persists, and a subsequent
/// append for a real note succeeds.
#[tokio::test]
async fn append_note_version_rolls_back_on_body_error() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");
    let note = task_note(&ws_id, "Note", None);
    store.insert_note(&note).await.expect("insert note");
    let author = NoteVersionAuthor {
        id: "system".to_string(),
        name: "intentd".to_string(),
        author_type: "system".to_string(),
    };
    let ts = now_iso();

    // Ghost note row → the version INSERT violates the FK immediately.
    let mut ghost = note.clone();
    ghost.id = NoteId::new();
    assert!(store
        .append_note_version(&ghost, &author, &ts, ghost.rev)
        .await
        .is_err());
    assert!(store
        .list_note_versions(&ws_id, &ghost.id)
        .await
        .expect("list ghost versions")
        .is_empty());

    // The write connection is clean: a normal append still works.
    let v = store
        .append_note_version(&note, &author, &ts, note.rev)
        .await
        .expect("append after body error");
    assert_eq!(v, 1);
}

/// Regression for monorepo#657: a failed COMMIT in `append_note_version`
/// must roll the transaction back so the sole write-pool connection
/// (`max_connections=1`) is not returned to the pool still holding an open
/// transaction + write lock. `defer_foreign_keys = ON` postpones a
/// ghost-note FK violation to COMMIT time, forcing the COMMIT itself to
/// fail; pre-fix code propagated the error without ROLLBACK, poisoning the
/// connection so every later `BEGIN IMMEDIATE` failed.
#[tokio::test]
async fn append_note_version_rolls_back_on_failed_commit() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");
    let note = task_note(&ws_id, "Note", None);
    store.insert_note(&note).await.expect("insert note");
    let author = NoteVersionAuthor {
        id: "system".to_string(),
        name: "intentd".to_string(),
        author_type: "system".to_string(),
    };
    let ts = now_iso();

    // Arm the deferred-FK trap on the single write-pool connection; the
    // pragma stays in effect until the next transaction concludes, so the
    // append below passes its INSERT and fails at COMMIT instead.
    {
        let mut conn = store
            .write_pool()
            .acquire()
            .await
            .expect("acquire write conn");
        sqlx::query("PRAGMA defer_foreign_keys = ON")
            .execute(&mut *conn)
            .await
            .expect("defer FKs");
    }
    let mut ghost = note.clone();
    ghost.id = NoteId::new();
    let err = store
        .append_note_version(&ghost, &author, &ts, ghost.rev)
        .await
        .expect_err("COMMIT must fail on the deferred FK violation");
    assert!(
        err.to_string().contains("commit"),
        "unexpected error: {err}"
    );

    // Nothing persisted for the ghost note...
    assert!(store
        .list_note_versions(&ws_id, &ghost.id)
        .await
        .expect("list ghost versions")
        .is_empty());
    // ...and the failed COMMIT was rolled back, not left open: the next
    // append reuses the same pooled connection and commits normally.
    let v = store
        .append_note_version(&note, &author, &ts, note.rev)
        .await
        .expect("append after failed COMMIT");
    assert_eq!(v, 1);
}

/// Regression for monorepo#680: when the explicit ROLLBACK after a body
/// error also fails, `append_note_version` must detach+close the connection
/// instead of returning the potentially poisoned handle to the sole-
/// connection write pool. A `RAISE(ROLLBACK)` trigger fails the version
/// INSERT *and* auto-rolls the transaction back, so the explicit ROLLBACK
/// that follows fails ("cannot rollback - no transaction is active");
/// pre-fix that failure was ignored and the connection went back to the
/// pool (write pool size stayed 1 instead of dropping to 0).
#[tokio::test]
async fn append_note_version_detaches_conn_on_failed_body_error_rollback() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");
    let note = task_note(&ws_id, "Note", None);
    store.insert_note(&note).await.expect("insert note");
    let author = NoteVersionAuthor {
        id: "system".to_string(),
        name: "intentd".to_string(),
        author_type: "system".to_string(),
    };
    let ts = now_iso();

    // Arm the trap: the version INSERT fails its own statement and rolls
    // the whole transaction back, so the explicit ROLLBACK finds none open.
    sqlx::query(
        "CREATE TRIGGER rollback_trap AFTER INSERT ON note_version BEGIN
             SELECT RAISE(ROLLBACK, 'rollback trap');
         END",
    )
    .execute(store.write_pool())
    .await
    .expect("create trap trigger");

    let err = store
        .append_note_version(&note, &author, &ts, note.rev)
        .await
        .expect_err("INSERT must fail on the rollback trigger");
    assert!(
        err.to_string().contains("insert note_version failed"),
        "unexpected error: {err}"
    );

    // The failed ROLLBACK detached+closed the connection rather than
    // returning it to the pool.
    assert_eq!(store.write_pool().size(), 0);

    // Nothing persisted from the trapped append...
    assert!(store
        .list_note_versions(&ws_id, &note.id)
        .await
        .expect("list versions")
        .is_empty());
    // ...and the pool opens a fresh replacement on demand: with the trap
    // disarmed, the next append succeeds.
    sqlx::query("DROP TRIGGER rollback_trap")
        .execute(store.write_pool())
        .await
        .expect("drop trap trigger");
    let v = store
        .append_note_version(&note, &author, &ts, note.rev)
        .await
        .expect("append after detach");
    assert_eq!(v, 1);
}

/// Captures WARN-level tracing events as flat `field=value` strings so tests
/// can assert on the poisoned-connection event (monorepo#711) without a
/// `tracing-subscriber` dev-dependency.
struct WarnCapture {
    events: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    next_span_id: std::sync::atomic::AtomicU64,
}

impl tracing::Subscriber for WarnCapture {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        let id = self
            .next_span_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::span::Id::from_u64(id)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Visitor<'a>(&'a mut String);
        impl tracing::field::Visit for Visitor<'_> {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write;
                let _ = write!(self.0, "{}={:?} ", field.name(), value);
            }
        }
        let mut line = String::new();
        event.record(&mut Visitor(&mut line));
        self.events.lock().unwrap().push(line);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// Regression for monorepo#711: when the detach+close path of
/// `rollback_or_poison` fires (failed ROLLBACK after a failed body, per the
/// #680 repro above), it must emit a WARN-level tracing event carrying the
/// ROLLBACK error instead of dropping it silently.
#[tokio::test]
async fn rollback_or_poison_emits_warn_on_detach() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");
    let note = task_note(&ws_id, "Note", None);
    store.insert_note(&note).await.expect("insert note");
    let author = NoteVersionAuthor {
        id: "system".to_string(),
        name: "intentd".to_string(),
        author_type: "system".to_string(),
    };
    let ts = now_iso();

    // Arm the trap: the version INSERT fails its own statement and rolls
    // the whole transaction back, so the explicit ROLLBACK finds none open.
    sqlx::query(
        "CREATE TRIGGER rollback_trap AFTER INSERT ON note_version BEGIN
             SELECT RAISE(ROLLBACK, 'rollback trap');
         END",
    )
    .execute(store.write_pool())
    .await
    .expect("create trap trigger");

    let captured = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let guard = tracing::subscriber::set_default(WarnCapture {
        events: captured.clone(),
        next_span_id: std::sync::atomic::AtomicU64::new(1),
    });
    store
        .append_note_version(&note, &author, &ts, note.rev)
        .await
        .expect_err("INSERT must fail on the rollback trigger");
    drop(guard);

    // The detach path fired (pool size dropped to 0) and emitted a WARN
    // event carrying the ROLLBACK error.
    assert_eq!(store.write_pool().size(), 0);
    let events = captured.lock().unwrap();
    let warn = events
        .iter()
        .find(|e| e.contains("rollback_error="))
        .unwrap_or_else(|| panic!("no poisoned-connection WARN captured; got: {events:?}"));
    let rollback_error = warn
        .split("rollback_error=")
        .nth(1)
        .map(str::trim)
        .unwrap_or_default();
    assert!(
        !rollback_error.is_empty() && rollback_error != "\"\"",
        "WARN must carry a non-empty rollback_error, got: {warn}"
    );
    assert!(
        warn.contains("ROLLBACK failed"),
        "WARN must describe the detach+close path, got: {warn}"
    );
}

#[tokio::test]
async fn note_rev_increments_on_update() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");

    let ts = now_iso();
    let mut note = Note {
        id: NoteId::new(),
        workspace_id: ws_id.clone(),
        title: "Spec".to_string(),
        content: "# Hello".to_string(),
        content_type: ContentType::Markdown,
        tags: vec![],
        is_pinned: false,
        is_archived: false,
        is_default: false,
        parent_id: None,
        visibility: NoteVisibility::Workspace,
        metadata: NoteMetadata::default(),
        created_at: ts.clone(),
        rev: 0,
        updated_at: ts,
    };
    store.insert_note(&note).await.expect("insert note");

    // Fresh insert starts at rev 0.
    let after_insert = store.get_note(&ws_id, &note.id).await.expect("get note");
    assert_eq!(after_insert.rev, 0);

    // First update bumps rev → 1 (the bump is store-owned, ignoring the stale
    // in-memory `rev` carried by the passed-in note).
    note.content = "# Hello v2".to_string();
    store
        .update_note(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
        )
        .await
        .expect("update note");
    let after_first = store.get_note(&ws_id, &note.id).await.expect("get note");
    assert_eq!(after_first.rev, 1);
    assert_eq!(after_first.content, "# Hello v2");

    // A second update bumps again → 2 (monotonic).
    note.content = "# Hello v3".to_string();
    store
        .update_note(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
        )
        .await
        .expect("update note");
    let after_second = store.get_note(&ws_id, &note.id).await.expect("get note");
    assert_eq!(after_second.rev, 2);
}

#[tokio::test]
async fn update_note_versioned_hit_miss_and_absent() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");

    let ts = now_iso();
    let mut note = Note {
        id: NoteId::new(),
        workspace_id: ws_id.clone(),
        title: "Spec".to_string(),
        content: "v0".to_string(),
        content_type: ContentType::Markdown,
        tags: vec![],
        is_pinned: false,
        is_archived: false,
        is_default: false,
        parent_id: None,
        visibility: NoteVisibility::Workspace,
        metadata: NoteMetadata::default(),
        created_at: ts.clone(),
        rev: 0,
        updated_at: ts,
    };
    store.insert_note(&note).await.expect("insert note");

    // HIT: expected_version matches the stored rev (0) → write + bump to 1.
    note.content = "v1".to_string();
    store
        .update_note_versioned(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
            Some(0),
        )
        .await
        .expect("versioned hit");
    let after_hit = store.get_note(&ws_id, &note.id).await.expect("get note");
    assert_eq!(after_hit.rev, 1);
    assert_eq!(after_hit.content, "v1");

    // MISS: stale expected_version (0, but stored rev is now 1) → Conflict
    // carrying the current entity under `current` (rev 1, unchanged content).
    note.content = "v2-should-not-persist".to_string();
    let conflict = store
        .update_note_versioned(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
            Some(0),
        )
        .await;
    match conflict {
        Err(intent_core::Error::Conflict { current }) => {
            assert_eq!(current["rev"], 1);
            assert_eq!(current["content"], "v1");
            assert_eq!(current["id"], note.id.0);
        }
        other => panic!("expected Conflict, got {other:?}"),
    }
    // The failed conditional write must not have persisted or bumped.
    let after_miss = store.get_note(&ws_id, &note.id).await.expect("get note");
    assert_eq!(after_miss.rev, 1);
    assert_eq!(after_miss.content, "v1");

    // ABSENT: no expected_version → last-writer-wins (unconditional bump → 2).
    note.content = "v2".to_string();
    store
        .update_note_versioned(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
            None,
        )
        .await
        .expect("absent degrades to last-writer-wins");
    let after_absent = store.get_note(&ws_id, &note.id).await.expect("get note");
    assert_eq!(after_absent.rev, 2);
    assert_eq!(after_absent.content, "v2");

    // A versioned write against a missing row is NotFound (not Conflict).
    let mut ghost = note.clone();
    ghost.id = NoteId::new();
    match store
        .update_note_versioned(
            &store
                .lock_note_content(&ghost.workspace_id, &ghost.id)
                .await,
            &ghost,
            Some(5),
        )
        .await
    {
        Err(intent_core::Error::NotFound(_)) => {}
        other => panic!("expected NotFound for absent row, got {other:?}"),
    }
}

#[tokio::test]
async fn delete_note_versioned_hit_miss_and_absent() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");

    let ts = now_iso();
    let note = Note {
        id: NoteId::new(),
        workspace_id: ws_id.clone(),
        title: "Spec".to_string(),
        content: "v0".to_string(),
        content_type: ContentType::Markdown,
        tags: vec![],
        is_pinned: false,
        is_archived: false,
        is_default: false,
        parent_id: None,
        visibility: NoteVisibility::Workspace,
        metadata: NoteMetadata::default(),
        created_at: ts.clone(),
        rev: 0,
        updated_at: ts,
    };
    store.insert_note(&note).await.expect("insert note");

    // MISS: stale expected_version (5, but stored rev is 0) → Conflict carrying
    // the current entity snapshot prior to deletion; the row survives.
    let conflict = store.delete_note_versioned(&ws_id, &note.id, Some(5)).await;
    match conflict {
        Err(intent_core::Error::Conflict { current }) => {
            assert_eq!(current["rev"], 0);
            assert_eq!(current["id"], note.id.0);
        }
        other => panic!("expected Conflict, got {other:?}"),
    }
    assert!(store.get_note(&ws_id, &note.id).await.is_ok());

    // HIT: expected_version matches the stored rev (0) → row deleted.
    store
        .delete_note_versioned(&ws_id, &note.id, Some(0))
        .await
        .expect("versioned delete hit");
    match store.get_note(&ws_id, &note.id).await {
        Err(intent_core::Error::NotFound(_)) => {}
        other => panic!("expected NotFound after delete, got {other:?}"),
    }

    // A versioned delete against a missing row is NotFound (not Conflict).
    match store.delete_note_versioned(&ws_id, &note.id, Some(0)).await {
        Err(intent_core::Error::NotFound(_)) => {}
        other => panic!("expected NotFound for absent row, got {other:?}"),
    }

    // ABSENT: a fresh row with no expected_version → unconditional delete.
    let ts2 = now_iso();
    let other = Note {
        id: NoteId::new(),
        created_at: ts2.clone(),
        updated_at: ts2,
        ..note.clone()
    };
    store.insert_note(&other).await.expect("insert note 2");
    store
        .delete_note_versioned(&ws_id, &other.id, None)
        .await
        .expect("unconditional delete");
    match store.get_note(&ws_id, &other.id).await {
        Err(intent_core::Error::NotFound(_)) => {}
        other => panic!("expected NotFound after unconditional delete, got {other:?}"),
    }
}

/// A top-level, non-task, non-archived note in the pre-#110 stray-spec shape
/// (adoption candidate when titled "Spec").
fn stray_note(ws_id: &WorkspaceId, id: &str, title: &str) -> Note {
    let ts = now_iso();
    Note {
        id: NoteId::from(id),
        workspace_id: ws_id.clone(),
        title: title.to_string(),
        content: "# stray".to_string(),
        content_type: ContentType::Markdown,
        tags: vec![],
        is_pinned: false,
        is_archived: false,
        is_default: false,
        parent_id: None,
        visibility: NoteVisibility::Workspace,
        metadata: NoteMetadata::default(),
        created_at: ts.clone(),
        rev: 0,
        updated_at: ts,
    }
}

/// Prove no transaction was left open on the sole write-pool connection: with
/// `max_connections=1` this acquires the SAME connection the previous call
/// used, and a leaked open transaction would make `BEGIN IMMEDIATE` fail with
/// "cannot start a transaction within a transaction".
async fn assert_no_open_write_transaction(store: &Store, context: &str) {
    let mut conn = store.write_pool().acquire().await.expect("acquire probe");
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .unwrap_or_else(|e| panic!("transaction leaked after {context}: {e}"));
    sqlx::query("COMMIT")
        .execute(&mut *conn)
        .await
        .expect("commit probe txn");
}

/// Post-conversion to raw `BEGIN IMMEDIATE` (monorepo#796, mirroring the #783
/// shape): the spec-already-exists early return writes nothing AND leaves no
/// transaction open on the write-pool connection. (The third early-return
/// path — `rows_affected != 1` on the id rewrite — is unreachable without an
/// injection seam: the candidate SELECT and the UPDATE run inside one
/// IMMEDIATE transaction, so no other writer can remove the row in between;
/// the same guard-COMMIT covers it.)
#[tokio::test]
async fn adopt_stray_spec_when_spec_exists_leaves_no_open_transaction() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");
    store
        .insert_note(&stray_note(&ws_id, "spec", "Spec"))
        .await
        .expect("insert real spec");
    store
        .insert_note(&stray_note(&ws_id, "stray-1", "Spec"))
        .await
        .expect("insert stray");

    let adopted = store.adopt_stray_spec_note(&ws_id).await.expect("adopt");
    assert!(adopted.is_none(), "must bail when spec already exists");

    assert_no_open_write_transaction(&store, "spec-exists early return").await;

    // The stray is untouched — no partial write escaped the transaction.
    let stray = store
        .get_note(&ws_id, &NoteId::from("stray-1"))
        .await
        .expect("stray still present");
    assert!(!stray.is_pinned);
    assert!(!stray.is_default);
}

/// The candidate-count early return (zero candidates, then ≥2 candidates)
/// leaves no open transaction and no partial write (monorepo#796).
#[tokio::test]
async fn adopt_stray_spec_without_single_candidate_leaves_no_open_transaction() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");

    // Zero candidates.
    let adopted = store.adopt_stray_spec_note(&ws_id).await.expect("adopt");
    assert!(adopted.is_none(), "no candidate must adopt nothing");
    assert_no_open_write_transaction(&store, "zero-candidate early return").await;

    // ≥2 candidates (trim + case-insensitive title match).
    store
        .insert_note(&stray_note(&ws_id, "stray-1", "Spec"))
        .await
        .expect("insert stray 1");
    store
        .insert_note(&stray_note(&ws_id, "stray-2", "  spec  "))
        .await
        .expect("insert stray 2");
    let adopted = store.adopt_stray_spec_note(&ws_id).await.expect("adopt");
    assert!(adopted.is_none(), "ambiguous candidates must adopt nothing");
    assert_no_open_write_transaction(&store, "ambiguous-candidate early return").await;

    // Both strays untouched under their original ids.
    for id in ["stray-1", "stray-2"] {
        let n = store
            .get_note(&ws_id, &NoteId::from(id))
            .await
            .expect("stray still present");
        assert!(!n.is_pinned);
        assert!(!n.is_default);
    }
}

/// FK deferral under raw `BEGIN IMMEDIATE` (monorepo#796): an adoption whose
/// stray carries dependents keyed by the composite `(note_id, workspace_id)`
/// FKs — a child note, a version, line attribution, a comment — commits
/// cleanly (the deferred check passes once the referenced key and its
/// dependents are rewritten together) and leaves no open transaction.
#[tokio::test]
async fn adopt_stray_spec_with_dependents_commits_cleanly() {
    use std::collections::BTreeMap;

    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");

    let stray = stray_note(&ws_id, "stray-1", "Spec");
    store.insert_note(&stray).await.expect("insert stray");
    let mut child = stray_note(&ws_id, "child-1", "Child");
    child.parent_id = Some(stray.id.clone());
    store.insert_note(&child).await.expect("insert child");

    let author = NoteVersionAuthor {
        id: "user".to_string(),
        name: "User".to_string(),
        author_type: "user".to_string(),
    };
    store
        .append_note_version(&stray, &author, &stray.created_at, stray.rev)
        .await
        .expect("append version");

    let mut attributions = BTreeMap::new();
    attributions.insert(
        "1".to_string(),
        intent_core::LineAttributionInfo {
            timestamp: 0,
            author: None,
        },
    );
    store
        .upsert_note_line_attribution(&intent_core::LineAttributionData {
            note_id: stray.id.clone(),
            workspace_id: ws_id.clone(),
            computed_at: stray.created_at.clone(),
            attributions,
        })
        .await
        .expect("upsert attribution");

    let comment = Comment {
        id: "c1".to_string(),
        thread_id: "t1".to_string(),
        note_id: Some(stray.id.clone()),
        kind: CommentType::Comment,
        content: "hi".to_string(),
        author: "user".to_string(),
        author_type: AuthorType::User,
        author_principal_id: None,
        author_identity: None,
        status: CommentStatus::Open,
        parent_id: None,
        anchor: Some(CommentAnchor {
            kind: CommentAnchorType::Range,
            ..Default::default()
        }),
        anchor_text: None,
        anchor_before: None,
        anchor_after: None,
        suggestion_original: None,
        suggestion_proposed: None,
        agent_id: None,
        is_orphaned: None,
        created_at: stray.created_at.clone(),
        updated_at: stray.created_at.clone(),
    };
    store
        .insert_comment(&ws_id, &comment)
        .await
        .expect("insert comment");

    let adopted = store.adopt_stray_spec_note(&ws_id).await.expect("adopt");
    assert_eq!(adopted, Some((stray.id.clone(), "Spec".to_string())));

    assert_no_open_write_transaction(&store, "successful adoption").await;

    let spec_id = NoteId::from("spec");
    let spec = store.get_note(&ws_id, &spec_id).await.expect("spec");
    assert!(spec.is_pinned);
    assert!(spec.is_default);
    assert!(spec.tags.iter().any(|t| t == "spec"));
    let child_now = store
        .get_note(&ws_id, &NoteId::from("child-1"))
        .await
        .expect("child");
    assert_eq!(child_now.parent_id, Some(spec_id.clone()));
    // The reparent bumps the child's rev, so a versioned writer holding the
    // child as read before the adoption fails its compare instead of
    // writing the stray parent back (an unversioned SQLite write has no rev
    // gate).
    assert_eq!(child_now.rev, child.rev + 1);
    let versions = store
        .list_note_versions(&ws_id, &spec_id)
        .await
        .expect("versions");
    assert_eq!(versions.len(), 1);
    let attr = store
        .get_note_line_attribution(&ws_id, &spec_id)
        .await
        .expect("attribution");
    assert!(attr.is_some());
    let comments = store
        .list_comments_in_workspace(&ws_id, &spec_id)
        .await
        .expect("comments");
    assert_eq!(comments.len(), 1);
}

/// `PRAGMA defer_foreign_keys = ON` under raw `BEGIN IMMEDIATE` defers — but
/// does not disable — FK enforcement: a genuinely broken composite FK passes
/// at statement time and fails the COMMIT (monorepo#796).
#[tokio::test]
async fn deferred_fk_enforcement_still_fires_at_commit() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");

    let mut conn = store.write_pool().acquire().await.expect("acquire");
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .expect("begin");
    sqlx::query("PRAGMA defer_foreign_keys = ON")
        .execute(&mut *conn)
        .await
        .expect("defer FKs");
    // Violates the composite FK on note_version — deferred, so the statement
    // itself succeeds.
    sqlx::query(
        "INSERT INTO note_version (note_id, workspace_id, v, date, author_id, \
         author_name, author_type, title, content) \
         VALUES ('no-such-note', ?, 1, '2026-01-01', 'u', 'U', 'user', 't', 'c')",
    )
    .bind(&ws_id.0)
    .execute(&mut *conn)
    .await
    .expect("deferred FK violation must not fail at statement time");
    let commit = sqlx::query("COMMIT").execute(&mut *conn).await;
    assert!(
        commit.is_err(),
        "deferred FK violation must fail the COMMIT"
    );
    // A failed deferred-FK COMMIT leaves the transaction active; close it.
    sqlx::query("ROLLBACK")
        .execute(&mut *conn)
        .await
        .expect("rollback after failed commit");
    drop(conn);

    assert_no_open_write_transaction(&store, "failed deferred-FK commit").await;
    let versions = store
        .list_note_versions(&ws_id, &NoteId::from("no-such-note"))
        .await
        .expect("list versions");
    assert!(versions.is_empty(), "violating row must not persist");
}

fn task_note(ws_id: &WorkspaceId, title: &str, task: Option<TaskMetadata>) -> Note {
    let ts = now_iso();
    Note {
        id: NoteId::new(),
        workspace_id: ws_id.clone(),
        title: title.to_string(),
        content: String::new(),
        content_type: ContentType::Markdown,
        tags: vec![],
        is_pinned: false,
        is_archived: false,
        is_default: false,
        parent_id: None,
        visibility: NoteVisibility::Workspace,
        metadata: NoteMetadata { task },
        created_at: ts.clone(),
        rev: 0,
        updated_at: ts,
    }
}

#[tokio::test]
async fn task_metadata_round_trip_and_list_tasks() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");

    let meta = TaskMetadata {
        status: TaskStatus::ReviewRequired,
        assigned_agent_ids: vec![AgentId::from("agent-1"), AgentId::from("agent-2")],
        acceptance_criteria: vec!["builds".to_string(), "tests pass".to_string()],
        estimated_effort: Some("M".to_string()),
        actual_effort: None,
        blocked_reason: None,
        started_at: Some(now_iso()),
        completed_at: None,
        peer_order: Some(100),
        depends_on: vec![NoteId::from("dep-1")],
        conflicts_with: vec![NoteId::from("conflict-1")],
        unmet_depends_on: Vec::new(),
    };
    store
        .insert_note(&task_note(&ws_id, "Task A", Some(meta.clone())))
        .await
        .expect("insert task note");
    store
        .insert_note(&task_note(&ws_id, "Plain note", None))
        .await
        .expect("insert plain note");

    let tasks = store.list_tasks(&ws_id).await.expect("list tasks");
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].metadata.task, Some(meta.clone()));

    // The computed `unmet_depends_on` projection is stripped at encode time
    // (monorepo#1979): a note written with it populated reads back clean.
    let mut projected = task_note(
        &ws_id,
        "Task B",
        Some(TaskMetadata {
            unmet_depends_on: vec![NoteId::from("dep-1")],
            ..meta
        }),
    );
    store.insert_note(&projected).await.expect("insert B");
    let read = store.get_note(&ws_id, &projected.id).await.expect("get B");
    assert!(read.metadata.task.unwrap().unmet_depends_on.is_empty());
    projected.metadata.task.as_mut().unwrap().unmet_depends_on = vec![NoteId::from("dep-2")];
    store
        .update_note(
            &store
                .lock_note_content(&projected.workspace_id, &projected.id)
                .await,
            &projected,
        )
        .await
        .expect("update B");
    let read = store
        .get_note(&ws_id, &projected.id)
        .await
        .expect("get B after update");
    assert!(read.metadata.task.unwrap().unmet_depends_on.is_empty());
}

fn sample_comment(note_id: &NoteId, thread_id: &str, id: &str) -> Comment {
    let ts = now_iso();
    Comment {
        id: id.to_string(),
        thread_id: thread_id.to_string(),
        note_id: Some(note_id.clone()),
        kind: CommentType::Suggestion,
        content: "please rename".to_string(),
        author: "alice".to_string(),
        author_type: AuthorType::User,
        author_principal_id: None,
        author_identity: None,
        status: CommentStatus::Open,
        parent_id: None,
        anchor: Some(CommentAnchor {
            kind: CommentAnchorType::Range,
            start_id: Some("a1".to_string()),
            end_id: Some("a2".to_string()),
            point_id: None,
        }),
        anchor_text: Some("foo".to_string()),
        anchor_before: Some("the ".to_string()),
        anchor_after: Some(" bar".to_string()),
        suggestion_original: Some("foo".to_string()),
        suggestion_proposed: Some("baz".to_string()),
        agent_id: Some(AgentId::from("agent-9")),
        is_orphaned: None,
        created_at: ts.clone(),
        updated_at: ts,
    }
}

#[tokio::test]
async fn comment_round_trip_update_delete_and_thread() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");
    let note = task_note(&ws_id, "Note", None);
    store.insert_note(&note).await.expect("insert note");

    let c1 = sample_comment(&note.id, "thread-1", "c1");
    // c2 is a legacy-row scenario: a reply persisted before monorepo#729 that
    // still carries a cloned anchor — it must round-trip unchanged.
    let mut c2 = sample_comment(&note.id, "thread-1", "c2");
    c2.parent_id = Some("c1".to_string());
    c2.kind = CommentType::Comment;
    c2.anchor = Some(CommentAnchor {
        kind: CommentAnchorType::Point,
        point_id: Some("p1".to_string()),
        ..Default::default()
    });
    c2.anchor_before = None;
    c2.anchor_after = None;
    c2.suggestion_original = None;
    c2.suggestion_proposed = None;
    c2.agent_id = None;
    // c3 is a contract-shaped reply: no anchor at all — the store must
    // persist `null` and decode it back as `None` (monorepo#729).
    let mut c3 = sample_comment(&note.id, "thread-1", "c3");
    c3.parent_id = Some("c1".to_string());
    c3.kind = CommentType::Comment;
    c3.anchor = None;
    c3.anchor_text = None;
    c3.anchor_before = None;
    c3.anchor_after = None;
    c3.suggestion_original = None;
    c3.suggestion_proposed = None;
    c3.agent_id = None;
    store.insert_comment(&ws_id, &c1).await.expect("insert c1");
    store.insert_comment(&ws_id, &c2).await.expect("insert c2");
    store.insert_comment(&ws_id, &c3).await.expect("insert c3");

    let got = store.get_comment("c1").await.expect("get c1");
    assert_eq!(got, c1);
    let got = store.get_comment("c2").await.expect("get c2");
    assert_eq!(got, c2);
    let got = store.get_comment("c3").await.expect("get c3");
    assert_eq!(got, c3);
    assert!(got.anchor.is_none());

    let by_note = store.list_comments(&note.id).await.expect("list comments");
    assert_eq!(by_note.len(), 3);

    let thread = store.get_thread("thread-1").await.expect("get thread");
    assert_eq!(thread.thread_id, "thread-1");
    assert_eq!(thread.comments.len(), 3);

    let mut updated = c1.clone();
    updated.status = CommentStatus::Resolved;
    updated.content = "resolved now".to_string();
    store
        .update_comment(&ws_id, &updated)
        .await
        .expect("update c1");
    let reread = store.get_comment("c1").await.expect("reget c1");
    assert_eq!(reread.status, CommentStatus::Resolved);
    assert_eq!(reread.content, "resolved now");

    store.delete_comment(&ws_id, "c1").await.expect("delete c1");
    assert!(store.get_comment("c1").await.is_err());
    assert_eq!(
        store
            .list_comments(&note.id)
            .await
            .expect("list after del")
            .len(),
        2
    );
}

fn version_author() -> NoteVersionAuthor {
    NoteVersionAuthor {
        id: "user".to_string(),
        name: "User".to_string(),
        author_type: "user".to_string(),
    }
}

/// Newest `note_version` row's `(rev, content)` for a note, or `None`.
async fn newest_version(store: &Store, ws: &WorkspaceId, id: &NoteId) -> Option<(i64, String)> {
    sqlx::query_as::<_, (i64, String)>(
        "SELECT rev, content FROM note_version WHERE workspace_id = ? AND note_id = ? \
         ORDER BY v DESC LIMIT 1",
    )
    .bind(&ws.0)
    .bind(&id.0)
    .fetch_optional(store.read_pool())
    .await
    .expect("newest version row")
}

/// `update_note_with_comment` commits the note rewrite + its version
/// snapshot + comment INSERT in one transaction (monorepo#638): success
/// returns the post-rewrite `rev` and persists all three; a failed INSERT
/// rolls the note rewrite and snapshot back (no anchor markers without a
/// comment row, no snapshot for a rev that never landed); an absent note is
/// `NotFound`.
#[tokio::test]
async fn update_note_with_comment_is_atomic_and_returns_rev() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");
    let mut note = task_note(&ws_id, "Note", None);
    store.insert_note(&note).await.expect("insert note");
    let author = version_author();

    // Success: all persist, returned rev is the post-rewrite value (0 → 1)
    // and the snapshot carries it.
    note.content = "with <!--anchor:c1:start-->markers<!--anchor:c1:end-->".to_string();
    let c1 = sample_comment(&note.id, "c1", "c1");
    let rev = store
        .update_note_with_comment(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
            Some(0),
            &c1,
            &author,
        )
        .await
        .expect("atomic update+insert");
    assert_eq!(rev, 1);
    let stored = store.get_note(&ws_id, &note.id).await.expect("get note");
    assert_eq!(stored.rev, 1);
    assert_eq!(stored.content, note.content);
    assert_eq!(store.get_comment("c1").await.expect("get c1"), c1);
    assert_eq!(
        newest_version(&store, &ws_id, &note.id).await,
        Some((1, note.content.clone()))
    );

    // Failure (duplicate comment id → INSERT fails): the note rewrite and
    // its snapshot must roll back — content, rev and history stay at the
    // committed state above.
    note.content = "rewrite-that-must-roll-back".to_string();
    let dup = sample_comment(&note.id, "c1", "c1");
    assert!(store
        .update_note_with_comment(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
            None,
            &dup,
            &author
        )
        .await
        .is_err());
    let after_fail = store.get_note(&ws_id, &note.id).await.expect("get note");
    assert_eq!(after_fail.rev, 1);
    assert_eq!(after_fail.content, stored.content);
    assert_eq!(
        newest_version(&store, &ws_id, &note.id).await,
        Some((1, stored.content.clone()))
    );

    // Stale `expected_version` (row is at rev 1) → Conflict carrying the
    // current entity; neither the rewrite nor the comment persists.
    let c3 = sample_comment(&note.id, "c3", "c3");
    match store
        .update_note_with_comment(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
            Some(0),
            &c3,
            &author,
        )
        .await
    {
        Err(intent_core::Error::Conflict { current }) => {
            assert_eq!(current["rev"], 1);
            assert_eq!(current["content"], stored.content);
        }
        other => panic!("expected Conflict for stale expected_version, got {other:?}"),
    }
    assert!(store.get_comment("c3").await.is_err());
    assert_eq!(
        newest_version(&store, &ws_id, &note.id).await,
        Some((1, stored.content.clone()))
    );

    // Absent note row → NotFound, and the comment must not persist.
    let mut ghost = note.clone();
    ghost.id = NoteId::new();
    let c2 = sample_comment(&ghost.id, "c2", "c2");
    match store
        .update_note_with_comment(
            &store
                .lock_note_content(&ghost.workspace_id, &ghost.id)
                .await,
            &ghost,
            None,
            &c2,
            &author,
        )
        .await
    {
        Err(intent_core::Error::NotFound(_)) => {}
        other => panic!("expected NotFound for absent note, got {other:?}"),
    }
    assert!(store.get_comment("c2").await.is_err());
}

/// `update_note_with_version` commits the content write and its snapshot
/// atomically: the returned `(rev, v)` matches the row and the newest
/// `note_version` row, the base lookup by the new rev yields the new content
/// the moment the rev is visible, a stale `expected_version` is a `Conflict`
/// that persists nothing (no row bump, no snapshot), and an absent note is
/// `NotFound`.
#[tokio::test]
async fn update_note_with_version_is_atomic_and_gates_on_expected_version() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");
    let mut note = task_note(&ws_id, "Note", None);
    note.content = "base".to_string();
    store.insert_note(&note).await.expect("insert note");
    let author = version_author();
    let ts = now_iso();

    note.content = "one".to_string();
    let (rev, v) = store
        .update_note_with_version(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
            Some(0),
            &author,
            &ts,
        )
        .await
        .expect("gated write");
    assert_eq!((rev, v), (1, 1));
    let stored = store.get_note(&ws_id, &note.id).await.expect("get note");
    assert_eq!((stored.rev, stored.content.as_str()), (1, "one"));
    assert_eq!(
        newest_version(&store, &ws_id, &note.id).await,
        Some((1, "one".to_string()))
    );
    assert_eq!(
        store
            .get_note_version_content_by_rev(&ws_id, &note.id, 1)
            .await
            .expect("lookup"),
        Some("one".to_string())
    );

    // Unconditional write: rev and v both advance.
    note.content = "two".to_string();
    let (rev, v) = store
        .update_note_with_version(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
            None,
            &author,
            &ts,
        )
        .await
        .expect("unconditional write");
    assert_eq!((rev, v), (2, 2));

    // Stale gate: Conflict carrying the current row; nothing persisted.
    note.content = "stale".to_string();
    match store
        .update_note_with_version(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
            Some(1),
            &author,
            &ts,
        )
        .await
    {
        Err(intent_core::Error::Conflict { current }) => {
            assert_eq!(current["rev"], 2);
            assert_eq!(current["content"], "two");
        }
        other => panic!("expected Conflict, got {other:?}"),
    }
    let stored = store.get_note(&ws_id, &note.id).await.expect("get note");
    assert_eq!((stored.rev, stored.content.as_str()), (2, "two"));
    assert_eq!(
        newest_version(&store, &ws_id, &note.id).await,
        Some((2, "two".to_string()))
    );

    // Absent note → NotFound, no snapshot row for it.
    let mut ghost = note.clone();
    ghost.id = NoteId::new();
    match store
        .update_note_with_version(
            &store
                .lock_note_content(&ghost.workspace_id, &ghost.id)
                .await,
            &ghost,
            None,
            &author,
            &ts,
        )
        .await
    {
        Err(intent_core::Error::NotFound(_)) => {}
        other => panic!("expected NotFound for absent note, got {other:?}"),
    }
    assert_eq!(newest_version(&store, &ws_id, &ghost.id).await, None);
}

/// `insert_note_with_version` commits the row and its initial snapshot
/// atomically: the returned `v` matches the newest `note_version` row, the
/// base lookup by `note.rev` yields the initial content, and a failed insert
/// (duplicate `(id, workspace_id)`) leaves neither a row change nor a
/// snapshot behind.
#[tokio::test]
async fn insert_note_with_version_commits_row_and_snapshot_together() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");
    let mut note = task_note(&ws_id, "Note", None);
    note.content = "base".to_string();
    let author = version_author();
    let ts = now_iso();

    let v = store
        .insert_note_with_version(&note, &author, &ts)
        .await
        .expect("atomic insert");
    assert_eq!(v, 1);
    let stored = store.get_note(&ws_id, &note.id).await.expect("get note");
    assert_eq!((stored.rev, stored.content.as_str()), (0, "base"));
    assert_eq!(
        newest_version(&store, &ws_id, &note.id).await,
        Some((0, "base".to_string()))
    );
    assert_eq!(
        store
            .get_note_version_content_by_rev(&ws_id, &note.id, 0)
            .await
            .expect("lookup"),
        Some("base".to_string())
    );

    // Duplicate insert: the INSERT fails, so no second snapshot lands.
    note.content = "dup".to_string();
    assert!(store
        .insert_note_with_version(&note, &author, &ts)
        .await
        .is_err());
    let stored = store.get_note(&ws_id, &note.id).await.expect("get note");
    assert_eq!((stored.rev, stored.content.as_str()), (0, "base"));
    assert_eq!(
        newest_version(&store, &ws_id, &note.id).await,
        Some((0, "base".to_string()))
    );
    assert_eq!(
        store.write_pool().size(),
        1,
        "connection returned to the pool"
    );
}

/// `update_note_with_version_and_children` commits the gated parent write,
/// its snapshot, and every child row + initial snapshot together: on success
/// all are visible with recoverable bases; on a stale gate it is a `Conflict`
/// that persists nothing — no parent bump, no snapshot, and no child rows.
#[tokio::test]
async fn update_note_with_version_and_children_is_all_or_nothing() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");
    let mut parent = task_note(&ws_id, "Parent", None);
    parent.content = "base".to_string();
    store.insert_note(&parent).await.expect("insert parent");
    let author = version_author();
    let ts = now_iso();

    let mut child = task_note(&ws_id, "Child", None);
    child.parent_id = Some(parent.id.clone());
    child.content = "child body".to_string();
    parent.content = format!("- [ ] [Child](intent://local/task/{})", child.id.0);
    let (rev, v) = store
        .update_note_with_version_and_children(
            &store
                .lock_note_content(&parent.workspace_id, &parent.id)
                .await,
            &parent,
            Some(0),
            std::slice::from_ref(&child),
            &author,
            &ts,
        )
        .await
        .expect("gated write with child");
    assert_eq!((rev, v), (1, 1));
    let stored = store
        .get_note(&ws_id, &parent.id)
        .await
        .expect("get parent");
    assert_eq!(
        (stored.rev, stored.content.as_str()),
        (1, parent.content.as_str())
    );
    assert_eq!(
        newest_version(&store, &ws_id, &parent.id).await,
        Some((1, parent.content.clone()))
    );
    let stored_child = store.get_note(&ws_id, &child.id).await.expect("get child");
    assert_eq!(
        (stored_child.rev, stored_child.content.as_str()),
        (0, "child body")
    );
    assert_eq!(
        store
            .get_note_version_content_by_rev(&ws_id, &child.id, 0)
            .await
            .expect("lookup"),
        Some("child body".to_string())
    );

    // Stale gate: Conflict; neither the parent nor the second child persists.
    let mut ghost_child = task_note(&ws_id, "Ghost", None);
    ghost_child.parent_id = Some(parent.id.clone());
    ghost_child.content = "never".to_string();
    parent.content = "stale rewrite".to_string();
    match store
        .update_note_with_version_and_children(
            &store
                .lock_note_content(&parent.workspace_id, &parent.id)
                .await,
            &parent,
            Some(0),
            std::slice::from_ref(&ghost_child),
            &author,
            &ts,
        )
        .await
    {
        Err(intent_core::Error::Conflict { current }) => {
            assert_eq!(current["rev"], 1);
        }
        other => panic!("expected Conflict, got {other:?}"),
    }
    let stored = store
        .get_note(&ws_id, &parent.id)
        .await
        .expect("get parent");
    assert_eq!(stored.rev, 1);
    assert_eq!(
        newest_version(&store, &ws_id, &parent.id).await,
        Some((1, stored.content.clone()))
    );
    assert!(matches!(
        store.get_note(&ws_id, &ghost_child.id).await,
        Err(intent_core::Error::NotFound(_))
    ));
    assert_eq!(newest_version(&store, &ws_id, &ghost_child.id).await, None);
    assert_eq!(
        store.write_pool().size(),
        1,
        "connection returned to the pool"
    );
}

/// A failure *inside* the body of `update_note_with_version_and_children`
/// — after the parent UPDATE, its snapshot, and the first child have already
/// executed — rolls all of them back: the second child's duplicate
/// `(id, workspace_id)` INSERT fails, and afterwards the parent still holds
/// its pre-write content and rev with no extra snapshot, the child row and
/// its snapshot are absent, and the write pool is usable for the next write.
#[tokio::test]
async fn update_note_with_version_and_children_rolls_back_on_mid_body_child_error() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");
    let mut parent = task_note(&ws_id, "Parent", None);
    parent.content = "body".to_string();
    let author = version_author();
    let ts = now_iso();
    store
        .insert_note_with_version(&parent, &author, &ts)
        .await
        .expect("insert parent");

    let mut child = task_note(&ws_id, "Child", None);
    child.parent_id = Some(parent.id.clone());
    child.content = "child body".to_string();
    parent.content = "rewritten parent".to_string();
    let result = store
        .update_note_with_version_and_children(
            &store
                .lock_note_content(&parent.workspace_id, &parent.id)
                .await,
            &parent,
            Some(0),
            &[child.clone(), child.clone()],
            &author,
            &ts,
        )
        .await;
    assert!(
        matches!(result, Err(intent_core::Error::Internal(_))),
        "duplicate child insert fails the body: {result:?}"
    );

    let stored = store
        .get_note(&ws_id, &parent.id)
        .await
        .expect("get parent");
    assert_eq!((stored.content.as_str(), stored.rev), ("body", 0));
    assert_eq!(
        store
            .list_note_versions(&ws_id, &parent.id)
            .await
            .expect("versions")
            .len(),
        1,
        "parent snapshot rolled back"
    );
    assert!(matches!(
        store.get_note(&ws_id, &child.id).await,
        Err(intent_core::Error::NotFound(_))
    ));
    assert_eq!(
        newest_version(&store, &ws_id, &child.id).await,
        None,
        "first child's snapshot rolled back"
    );
    assert_eq!(
        store.write_pool().size(),
        1,
        "connection returned to the pool"
    );

    let (rev, v) = store
        .update_note_with_version(
            &store
                .lock_note_content(&parent.workspace_id, &parent.id)
                .await,
            &parent,
            Some(0),
            &author,
            &ts,
        )
        .await
        .expect("pool usable after rollback");
    assert_eq!((rev, v), (1, 2));
}

/// Regression for monorepo#680 at the `update_note_with_comment` site: a
/// `RAISE(ROLLBACK)` trigger on the note UPDATE fails the body *and*
/// auto-rolls the transaction back, so the explicit ROLLBACK fails and the
/// hardened arm must detach+close the connection (write pool size drops to
/// 0) instead of pooling the potentially poisoned handle.
#[tokio::test]
async fn update_note_with_comment_detaches_conn_on_failed_body_error_rollback() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");
    let mut note = task_note(&ws_id, "Note", None);
    store.insert_note(&note).await.expect("insert note");

    // Arm the trap: the note UPDATE fails its own statement and rolls the
    // whole transaction back, so the explicit ROLLBACK finds none open.
    sqlx::query(
        "CREATE TRIGGER rollback_trap AFTER UPDATE ON note BEGIN
             SELECT RAISE(ROLLBACK, 'rollback trap');
         END",
    )
    .execute(store.write_pool())
    .await
    .expect("create trap trigger");

    note.content = "rewrite-that-must-roll-back".to_string();
    let c1 = sample_comment(&note.id, "c1", "c1");
    let err = store
        .update_note_with_comment(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
            None,
            &c1,
            &version_author(),
        )
        .await
        .expect_err("UPDATE must fail on the rollback trigger");
    assert!(
        err.to_string().contains("update note failed"),
        "unexpected error: {err}"
    );

    // The failed ROLLBACK detached+closed the connection rather than
    // returning it to the pool.
    assert_eq!(store.write_pool().size(), 0);

    // Nothing persisted from the trapped call...
    let stored = store.get_note(&ws_id, &note.id).await.expect("get note");
    assert_eq!(stored.rev, 0);
    assert!(store.get_comment("c1").await.is_err());
    // ...and the pool opens a fresh replacement on demand: with the trap
    // disarmed, the same call succeeds.
    sqlx::query("DROP TRIGGER rollback_trap")
        .execute(store.write_pool())
        .await
        .expect("drop trap trigger");
    let rev = store
        .update_note_with_comment(
            &store.lock_note_content(&note.workspace_id, &note.id).await,
            &note,
            None,
            &c1,
            &version_author(),
        )
        .await
        .expect("update after detach");
    assert_eq!(rev, 1);
}

/// `update_comment` must not drop legacy/unknown `extra_json` keys preserved
/// by `insert_comment_with_extras` (legacy importer): the update rebuilds the
/// known fields but carries unknown keys over from the existing row.
#[tokio::test]
async fn comment_update_preserves_legacy_extra_keys() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "WS", false))
        .await
        .expect("insert ws");
    let note = task_note(&ws_id, "Note", None);
    store.insert_note(&note).await.expect("insert note");

    let c1 = sample_comment(&note.id, "thread-1", "c1");
    let mut legacy = serde_json::Map::new();
    legacy.insert("legacyMarkId".to_string(), json!("mark-7"));
    legacy.insert("legacyRev".to_string(), json!(3));
    // Wrong-typed legacy isOrphaned preserved verbatim by the importer.
    legacy.insert("isOrphaned".to_string(), json!("yes"));
    store
        .insert_comment_with_extras(&ws_id, &c1, &legacy)
        .await
        .expect("insert with extras");

    let mut updated = c1.clone();
    updated.status = CommentStatus::Resolved;
    store
        .update_comment(&ws_id, &updated)
        .await
        .expect("update c1");

    // Known fields round-trip through the wire-facing Comment...
    let reread = store.get_comment("c1").await.expect("reget c1");
    assert_eq!(reread.status, CommentStatus::Resolved);
    assert_eq!(reread.anchor_before, c1.anchor_before);
    // ...and the raw extra_json blob still carries the legacy keys.
    let row = sqlx::query("SELECT extra_json FROM comment WHERE id = 'c1'")
        .fetch_one(store.read_pool())
        .await
        .expect("raw extra_json");
    let raw: Option<String> = sqlx::Row::get(&row, "extra_json");
    let blob: serde_json::Value =
        serde_json::from_str(&raw.expect("extra_json present")).expect("valid json");
    assert_eq!(blob["legacyMarkId"], json!("mark-7"));
    assert_eq!(blob["legacyRev"], json!(3));
    // The non-bool isOrphaned survives updates too, even though the key is
    // otherwise store-owned.
    assert_eq!(blob["isOrphaned"], json!("yes"));
}

/// Store-layer defense-in-depth for comment mutations: UPDATE/DELETE and
/// `set_thread_status` all scope by `(id, workspace_id)`, so a caller
/// declaring workspace B cannot mutate a comment row that belongs to
/// workspace A. Bare-id probes surface as `NotFound` / zero-row updates
/// depending on the mutation shape (mirrors the `note_repo` 0022 pattern).
#[tokio::test]
async fn comment_mutations_reject_cross_workspace_bare_id_writes() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_a = WorkspaceId::new();
    let ws_b = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_a, "A", false))
        .await
        .expect("insert ws_a");
    store
        .insert_workspace(&sample_workspace(&ws_b, "B", false))
        .await
        .expect("insert ws_b");
    let note = task_note(&ws_a, "Note", None);
    store.insert_note(&note).await.expect("insert note");
    let c1 = sample_comment(&note.id, "thread-x", "c1");
    store
        .insert_comment(&ws_a, &c1)
        .await
        .expect("insert c1 in ws_a");

    // Cross-workspace UPDATE returns NotFound and does NOT mutate the row.
    let mut mutated = c1.clone();
    mutated.content = "cross-ws mutation".to_string();
    let err = store
        .update_comment(&ws_b, &mutated)
        .await
        .expect_err("cross-ws update must not mutate");
    assert!(matches!(err, Error::NotFound(_)), "update: {err:?}");
    let reread = store.get_comment("c1").await.expect("still readable");
    assert_ne!(reread.content, "cross-ws mutation");

    // Cross-workspace DELETE returns NotFound and does NOT remove the row.
    let err = store
        .delete_comment(&ws_b, "c1")
        .await
        .expect_err("cross-ws delete must not remove");
    assert!(matches!(err, Error::NotFound(_)), "delete: {err:?}");
    store.get_comment("c1").await.expect("row still present");

    // Cross-workspace resolve is a no-op (zero rows affected).
    let rows = store
        .set_thread_status(&ws_b, "thread-x", CommentStatus::Resolved, "now")
        .await
        .expect("set_thread_status returns");
    assert_eq!(rows, 0, "cross-ws set_thread_status must affect zero rows");
    let reread = store.get_comment("c1").await.expect("still readable");
    assert_eq!(
        reread.status,
        CommentStatus::Open,
        "row still open after failed cross-ws resolve"
    );

    // Owner can still resolve; row count is 1 (only the ws_a row matches).
    let rows = store
        .set_thread_status(&ws_a, "thread-x", CommentStatus::Resolved, "later")
        .await
        .expect("owner resolve");
    assert_eq!(rows, 1);
}

fn file_event(ws: &WorkspaceId, ts: &str, path: &str, actor: EventActor) -> NewEvent {
    NewEvent {
        workspace_id: ws.clone(),
        timestamp: ts.to_string(),
        event_type: events::FILE_CHANGED.to_string(),
        actor,
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: json!({ "path": path, "action": "modify" }),
    }
}

#[tokio::test]
async fn event_round_trip_and_queries() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    let other = WorkspaceId::new();

    let user = EventActor {
        actor_type: ActorType::User,
        id: Some("u1".to_string()),
        name: Some("Alice".to_string()),
        email: Some("alice@example.com".to_string()),
        ..Default::default()
    };
    let agent = EventActor {
        actor_type: ActorType::Agent,
        id: Some("agent-7".to_string()),
        model: Some("opus".to_string()),
        ..Default::default()
    };

    // Insert returns a UUIDv7 id and round-trips actor + data.
    let inserted = store
        .insert_event(&file_event(
            &ws,
            "2026-01-01T00:00:01Z",
            "src/a.rs",
            user.clone(),
        ))
        .await
        .expect("insert e1");
    assert_eq!(inserted.id.len(), 36, "UUIDv7 string id");
    assert_eq!(inserted.actor, user);
    assert_eq!(
        inserted.data,
        json!({ "path": "src/a.rs", "action": "modify" })
    );

    store
        .insert_event(&file_event(
            &ws,
            "2026-01-01T00:00:02Z",
            "docs/readme.md",
            agent.clone(),
        ))
        .await
        .expect("insert e2");
    store
        .insert_event(&NewEvent {
            workspace_id: ws.clone(),
            timestamp: "2026-01-01T00:00:03Z".to_string(),
            event_type: events::AGENT_TOOL_CALL.to_string(),
            actor: agent.clone(),
            session_id: Some("sess-1".to_string()),
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: json!({ "tool": "edit" }),
        })
        .await
        .expect("insert e3");
    // A different workspace must never leak into ws queries.
    store
        .insert_event(&file_event(
            &other,
            "2026-01-01T00:00:09Z",
            "src/z.rs",
            user,
        ))
        .await
        .expect("insert other");

    // events_by_workspace: all three ws events, newest first; no leak.
    let all = store.events_by_workspace(&ws, 10).await.expect("by ws");
    assert_eq!(all.len(), 3);
    assert_eq!(all[0].timestamp, "2026-01-01T00:00:03Z");

    // events_by_type filters on the taxonomy string.
    let edits = store
        .events_by_type(&ws, events::FILE_CHANGED, 10)
        .await
        .expect("by type");
    assert_eq!(edits.len(), 2);
    let calls = store
        .events_by_type(&ws, events::AGENT_TOOL_CALL, 10)
        .await
        .expect("by type tool-call");
    assert_eq!(calls.len(), 1);

    // path_prefix: prefix filter on data.path.
    let in_src = store
        .query_events(&EventQuery {
            workspace_id: Some(ws.clone()),
            event_types: vec![events::FILE_CHANGED.to_string()],
            path_prefix: Some("src/".to_string()),
            ..Default::default()
        })
        .await
        .expect("dir changes");
    assert_eq!(in_src.len(), 1);
    assert_eq!(in_src[0].data["path"], json!("src/a.rs"));

    // generic query: by actor type + session_id + time window.
    let by_agent = store
        .query_events(&EventQuery {
            workspace_id: Some(ws.clone()),
            actor_type: Some(ActorType::Agent),
            ..Default::default()
        })
        .await
        .expect("by actor");
    assert_eq!(by_agent.len(), 2);

    let by_session = store
        .query_events(&EventQuery {
            workspace_id: Some(ws.clone()),
            session_id: Some("sess-1".to_string()),
            ..Default::default()
        })
        .await
        .expect("by session");
    assert_eq!(by_session.len(), 1);
    assert_eq!(by_session[0].data, json!({ "tool": "edit" }));

    let windowed = store
        .query_events(&EventQuery {
            workspace_id: Some(ws.clone()),
            since: Some("2026-01-01T00:00:02Z".to_string()),
            until: Some("2026-01-01T00:00:02Z".to_string()),
            ..Default::default()
        })
        .await
        .expect("windowed");
    assert_eq!(windowed.len(), 1);
    assert_eq!(windowed[0].timestamp, "2026-01-01T00:00:02Z");

    // limit + offset paginate the newest-first stream.
    let page = store
        .query_events(&EventQuery {
            workspace_id: Some(ws.clone()),
            limit: Some(1),
            offset: Some(1),
            ..Default::default()
        })
        .await
        .expect("page");
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].timestamp, "2026-01-01T00:00:02Z");
}

fn typed_event(ws: &WorkspaceId, ts: &str, event_type: &str, actor: EventActor) -> NewEvent {
    NewEvent {
        workspace_id: ws.clone(),
        timestamp: ts.to_string(),
        event_type: event_type.to_string(),
        actor,
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: json!({}),
    }
}

#[tokio::test]
async fn event_metadata_round_trips_through_store() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    let actor = EventActor {
        actor_type: ActorType::Agent,
        id: Some("agent-9".to_string()),
        ..Default::default()
    };

    // With metadata: persists and reads back the camelCase `metadata` object.
    let with_meta = NewEvent {
        workspace_id: ws.clone(),
        timestamp: "2026-01-01T00:00:01Z".to_string(),
        event_type: events::AGENT_MESSAGE.to_string(),
        actor: actor.clone(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: Some(json!({ "source": "test", "retryCount": 2 })),
        data: json!({}),
    };
    let inserted = store.insert_event(&with_meta).await.expect("insert");
    assert_eq!(
        inserted.metadata,
        Some(json!({ "source": "test", "retryCount": 2 }))
    );

    // Without metadata: stays `None` through the round-trip (column is NULL).
    let without_meta = NewEvent {
        timestamp: "2026-01-01T00:00:02Z".to_string(),
        metadata: None,
        ..with_meta.clone()
    };
    store.insert_event(&without_meta).await.expect("insert");

    let all = store.events_by_workspace(&ws, 10).await.expect("query");
    assert_eq!(all.len(), 2);
    let newest = &all[0];
    assert_eq!(newest.metadata, None);
    let oldest = &all[1];
    assert_eq!(
        oldest.metadata,
        Some(json!({ "source": "test", "retryCount": 2 }))
    );
}

/// Regression for monorepo#670: a failed COMMIT in `insert_events` must roll
/// the transaction back so the sole write-pool connection (`max_connections=1`)
/// is not returned to the pool still holding an open transaction + write
/// lock. The `event` table has no FK on `workspace_id`, so unlike the
/// `note_version` variant this test plants a trap: a trigger on `event`
/// inserts into a table whose FK is `DEFERRABLE INITIALLY DEFERRED`, so the
/// violation only surfaces at COMMIT time, forcing the COMMIT itself to
/// fail. Pre-fix code propagated the error without ROLLBACK, poisoning the
/// connection so every later `BEGIN IMMEDIATE` failed.
#[tokio::test]
async fn insert_events_rolls_back_on_failed_commit() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let actor = EventActor {
        actor_type: ActorType::Agent,
        id: Some("agent-1".to_string()),
        ..Default::default()
    };

    // Plant the COMMIT trap: every event insert also inserts a row whose
    // deferred FK points at a nonexistent workspace, so the violation is
    // only detected when `insert_events` issues its COMMIT.
    sqlx::query(
        "CREATE TABLE commit_trap (
             event_id TEXT PRIMARY KEY,
             ws_ref   TEXT NOT NULL REFERENCES workspace(id)
                      DEFERRABLE INITIALLY DEFERRED
         )",
    )
    .execute(store.write_pool())
    .await
    .expect("create trap table");
    sqlx::query(
        "CREATE TRIGGER commit_trap_trigger AFTER INSERT ON event BEGIN
             INSERT INTO commit_trap (event_id, ws_ref)
             VALUES (NEW.id, 'ghost-workspace');
         END",
    )
    .execute(store.write_pool())
    .await
    .expect("create trap trigger");

    let trapped = typed_event(
        &ws,
        "2026-01-01T00:00:01Z",
        events::AGENT_MESSAGE,
        actor.clone(),
    );
    let err = store
        .insert_events(std::slice::from_ref(&trapped))
        .await
        .expect_err("COMMIT must fail on the deferred FK violation");
    assert!(
        err.to_string().contains("commit"),
        "unexpected error: {err}"
    );

    // Nothing persisted for the trapped insert...
    assert!(store
        .events_by_workspace(&ws, 10)
        .await
        .expect("query events")
        .is_empty());
    // ...and the failed COMMIT was rolled back, not left open: with the
    // trap disarmed, the next insert reuses the same pooled connection and
    // commits normally.
    sqlx::query("DROP TRIGGER commit_trap_trigger")
        .execute(store.write_pool())
        .await
        .expect("drop trap trigger");
    let ok_event = typed_event(&ws, "2026-01-01T00:00:02Z", events::AGENT_MESSAGE, actor);
    let inserted = store
        .insert_events(std::slice::from_ref(&ok_event))
        .await
        .expect("insert after failed COMMIT");
    assert_eq!(inserted.len(), 1);
}

/// A failed statement inside `insert_events`' transaction rolls the whole
/// batch back and leaves the pooled write connection usable (monorepo#669,
/// style of #453's `append_note_version_rolls_back_on_body_error`): an
/// `AFTER INSERT` trigger raising ABORT fails the multi-row INSERT at
/// statement time (not COMMIT time), nothing persists, and a subsequent
/// batch on the same pooled connection succeeds.
#[tokio::test]
async fn insert_events_rolls_back_on_body_error() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let actor = EventActor {
        actor_type: ActorType::Agent,
        id: Some("agent-1".to_string()),
        ..Default::default()
    };

    // Arm the body trap: any event insert aborts its own statement.
    sqlx::query(
        "CREATE TRIGGER body_trap AFTER INSERT ON event BEGIN
             SELECT RAISE(ABORT, 'body trap');
         END",
    )
    .execute(store.write_pool())
    .await
    .expect("create trap trigger");

    let events = vec![
        typed_event(
            &ws,
            "2026-01-01T00:00:01Z",
            events::AGENT_MESSAGE,
            actor.clone(),
        ),
        typed_event(
            &ws,
            "2026-01-01T00:00:02Z",
            events::AGENT_MESSAGE,
            actor.clone(),
        ),
    ];
    let err = store
        .insert_events(&events)
        .await
        .expect_err("INSERT must fail on the abort trigger");
    assert!(
        err.to_string().contains("insert events failed"),
        "unexpected error: {err}"
    );

    // Nothing persisted from the failed batch...
    assert!(store
        .events_by_workspace(&ws, 10)
        .await
        .expect("query events")
        .is_empty());
    // ...and the write connection is clean: with the trap disarmed, the same
    // batch succeeds on the same pooled connection.
    sqlx::query("DROP TRIGGER body_trap")
        .execute(store.write_pool())
        .await
        .expect("drop trap trigger");
    let inserted = store
        .insert_events(&events)
        .await
        .expect("insert after body error");
    assert_eq!(inserted.len(), 2);
}

/// Regression for monorepo#680 at the `insert_events` site: unlike the
/// `RAISE(ABORT)` body trap above (statement fails, transaction stays open,
/// explicit ROLLBACK succeeds), a `RAISE(ROLLBACK)` trigger fails the body
/// *and* auto-rolls the transaction back, so the explicit ROLLBACK fails
/// and the hardened arm must detach+close the connection (write pool size
/// drops to 0) instead of pooling the potentially poisoned handle.
#[tokio::test]
async fn insert_events_detaches_conn_on_failed_body_error_rollback() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let actor = EventActor {
        actor_type: ActorType::Agent,
        id: Some("agent-1".to_string()),
        ..Default::default()
    };

    // Arm the trap: the event INSERT fails its own statement and rolls the
    // whole transaction back, so the explicit ROLLBACK finds none open.
    sqlx::query(
        "CREATE TRIGGER rollback_trap AFTER INSERT ON event BEGIN
             SELECT RAISE(ROLLBACK, 'rollback trap');
         END",
    )
    .execute(store.write_pool())
    .await
    .expect("create trap trigger");

    let trapped = typed_event(
        &ws,
        "2026-01-01T00:00:01Z",
        events::AGENT_MESSAGE,
        actor.clone(),
    );
    let err = store
        .insert_events(std::slice::from_ref(&trapped))
        .await
        .expect_err("INSERT must fail on the rollback trigger");
    assert!(
        err.to_string().contains("insert events failed"),
        "unexpected error: {err}"
    );

    // The failed ROLLBACK detached+closed the connection rather than
    // returning it to the pool.
    assert_eq!(store.write_pool().size(), 0);

    // Nothing persisted from the trapped insert...
    assert!(store
        .events_by_workspace(&ws, 10)
        .await
        .expect("query events")
        .is_empty());
    // ...and the pool opens a fresh replacement on demand: with the trap
    // disarmed, the next insert succeeds.
    sqlx::query("DROP TRIGGER rollback_trap")
        .execute(store.write_pool())
        .await
        .expect("drop trap trigger");
    let inserted = store
        .insert_events(std::slice::from_ref(&trapped))
        .await
        .expect("insert after detach");
    assert_eq!(inserted.len(), 1);
}

/// Finding F4: extended ephemeral-event retention sweep deletes high-volume
/// families (`agent:stream:*`, `file:*`, `terminal:data`, `host:exec:*`,
/// `script:output`) older than the cutoff while preserving lifecycle/tool/
/// note/task/workspace events regardless of age. The sweep is idempotent and
/// the legacy `delete_stream_events_before` alias still works.
#[tokio::test]
async fn ephemeral_event_retention_sweep_extended_families() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    let agent = EventActor {
        actor_type: ActorType::Agent,
        id: Some("agent-1".to_string()),
        ..Default::default()
    };

    // Mixed families across ages. Old = 2026-01-01, new = 2026-06-01.
    let old = "2026-01-01T00:00:00Z";
    let new = "2026-06-01T00:00:00Z";
    let seed = vec![
        // Old ephemeral families (should be deleted by the sweep).
        typed_event(&ws, old, events::AGENT_STREAM_START, agent.clone()),
        typed_event(&ws, old, events::AGENT_STREAM_ACTIVITY, agent.clone()),
        typed_event(&ws, old, events::AGENT_STREAM_END, agent.clone()),
        typed_event(&ws, old, events::FILE_CHANGED, agent.clone()),
        typed_event(&ws, old, events::FILE_CREATED, agent.clone()),
        typed_event(&ws, old, events::FILE_DELETED, agent.clone()),
        typed_event(&ws, old, events::TERMINAL_DATA, agent.clone()),
        typed_event(&ws, old, events::HOST_EXEC_STDOUT, agent.clone()),
        typed_event(&ws, old, events::HOST_EXEC_STDERR, agent.clone()),
        typed_event(&ws, old, events::HOST_EXEC_EXIT, agent.clone()),
        typed_event(&ws, old, events::SCRIPT_OUTPUT, agent.clone()),
        // New ephemeral events (within TTL — must survive).
        typed_event(&ws, new, events::AGENT_STREAM_ACTIVITY, agent.clone()),
        typed_event(&ws, new, events::FILE_CHANGED, agent.clone()),
        typed_event(&ws, new, events::TERMINAL_DATA, agent.clone()),
        typed_event(&ws, new, events::HOST_EXEC_STDOUT, agent.clone()),
        typed_event(&ws, new, events::SCRIPT_OUTPUT, agent.clone()),
        // Old non-ephemeral families (must NEVER be deleted regardless of age).
        typed_event(&ws, old, events::AGENT_STARTED, agent.clone()),
        typed_event(&ws, old, events::AGENT_TOOL_CALL, agent.clone()),
        typed_event(&ws, old, events::NOTE_UPDATED, agent.clone()),
        typed_event(&ws, old, events::TASK_STATUS_CHANGED, agent.clone()),
        typed_event(&ws, old, events::TERMINAL_EXIT, agent.clone()), // not terminal:data
        typed_event(&ws, old, events::GIT_COMMIT, agent.clone()),
        typed_event(&ws, old, events::SCRIPT_STATE, agent.clone()), // not script:output
    ];
    for ev in &seed {
        store.insert_event(ev).await.expect("insert seed event");
    }

    // Cutoff between old and new: old ephemeral families are eligible.
    let cutoff = "2026-03-01T00:00:00Z";
    let removed = store
        .delete_ephemeral_events_before(cutoff)
        .await
        .expect("sweep");
    assert_eq!(
        removed, 11,
        "11 old ephemeral events removed (3 stream + 3 file + 1 terminal + 3 host:exec + 1 script:output)"
    );

    let remaining = store
        .events_by_workspace(&ws, 100)
        .await
        .expect("remaining");
    assert_eq!(
        remaining.len(),
        12,
        "5 new ephemeral + 7 preserved families"
    );

    // New ephemeral events survive.
    for t in [
        events::AGENT_STREAM_ACTIVITY,
        events::FILE_CHANGED,
        events::TERMINAL_DATA,
        events::HOST_EXEC_STDOUT,
        events::SCRIPT_OUTPUT,
    ] {
        assert!(
            remaining
                .iter()
                .any(|e| e.event_type == t && e.timestamp == new),
            "new ephemeral {t} missing"
        );
    }

    // Non-ephemeral families survive, including old ones.
    for t in [
        events::AGENT_STARTED,
        events::AGENT_TOOL_CALL,
        events::NOTE_UPDATED,
        events::TASK_STATUS_CHANGED,
        events::TERMINAL_EXIT,
        events::GIT_COMMIT,
        events::SCRIPT_STATE,
    ] {
        assert!(
            remaining.iter().any(|e| e.event_type == t),
            "preserved family {t} missing"
        );
    }

    // Explicit script:* assertions (monorepo#620): script:output is exact,
    // not a prefix, so its lifecycle sibling script:state must be preserved.
    // Stated directly rather than left to the count-based checks above so a
    // future regression on either side is unambiguous.
    assert!(
        remaining
            .iter()
            .any(|e| e.event_type == events::SCRIPT_STATE && e.timestamp == old),
        "script:state (old) must survive the ephemeral sweep"
    );
    assert!(
        !remaining
            .iter()
            .any(|e| e.event_type == events::SCRIPT_OUTPUT && e.timestamp == old),
        "old script:output must be pruned by the ephemeral sweep"
    );
    assert!(
        remaining
            .iter()
            .any(|e| e.event_type == events::SCRIPT_OUTPUT && e.timestamp == new),
        "new script:output (within TTL) must survive the ephemeral sweep"
    );

    // Idempotent: a re-run with the same cutoff removes nothing more.
    let removed_again = store
        .delete_ephemeral_events_before(cutoff)
        .await
        .expect("sweep re-run");
    assert_eq!(removed_again, 0);

    // Legacy alias still works (for backward compat during transition).
    let removed_via_alias = store
        .sqlite()
        .delete_stream_events_before(cutoff)
        .await
        .expect("legacy alias");
    assert_eq!(removed_via_alias, 0, "idempotent via alias too");
}

/// Spec P3: the high-churn state-notification families (`workspace:updated`,
/// `draft:changed`, `agent:status-changed`, `agent:idle`,
/// `agent:subscriptions-changed`, `settings:changed`,
/// `workspace:tokenUsage-changed`, `agent:queue:updated`) are swept on the
/// same cutoff as the other ephemeral families — every consumer takes them
/// from the live bus, nothing reads them back from the persisted log. Their
/// lifecycle siblings (`workspace:created`, `agent:created`,
/// `agent:completed`, `agent:queue:processing`, ...) are audit history and
/// must survive regardless of age (exact-type scoping, no prefix bleed).
#[tokio::test]
async fn state_notification_retention_sweep_churn_families() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    let agent = EventActor {
        actor_type: ActorType::Agent,
        id: Some("agent-1".to_string()),
        ..Default::default()
    };

    let old = "2026-01-01T00:00:00Z";
    let new = "2026-06-01T00:00:00Z";
    let churn = [
        events::WORKSPACE_UPDATED,
        events::DRAFT_CHANGED,
        events::AGENT_STATUS_CHANGED,
        events::AGENT_IDLE,
        events::AGENT_SUBSCRIPTIONS_CHANGED,
        events::SETTINGS_CHANGED,
        events::WORKSPACE_TOKEN_USAGE_CHANGED,
        events::AGENT_QUEUE_UPDATED,
    ];
    let preserved = [
        events::WORKSPACE_CREATED,
        events::WORKSPACE_DELETED,
        events::AGENT_CREATED,
        events::AGENT_COMPLETED,
        events::AGENT_QUEUE_PROCESSING, // sibling of agent:queue:updated
        events::TASK_STATUS_CHANGED,
    ];
    let mut seed = Vec::new();
    for t in churn {
        // Old rows are eligible; in-window rows must survive.
        seed.push(typed_event(&ws, old, t, agent.clone()));
        seed.push(typed_event(&ws, new, t, agent.clone()));
    }
    for t in preserved {
        seed.push(typed_event(&ws, old, t, agent.clone()));
    }
    for ev in &seed {
        store.insert_event(ev).await.expect("insert seed event");
    }

    let cutoff = "2026-03-01T00:00:00Z";
    let removed = store
        .delete_ephemeral_events_before(cutoff)
        .await
        .expect("sweep");
    assert_eq!(
        removed,
        churn.len() as u64,
        "exactly the old churn-family rows are removed"
    );

    let remaining = store
        .events_by_workspace(&ws, 100)
        .await
        .expect("remaining");
    assert_eq!(remaining.len(), churn.len() + preserved.len());
    for t in churn {
        assert!(
            !remaining
                .iter()
                .any(|e| e.event_type == t && e.timestamp == old),
            "old {t} must be pruned"
        );
        assert!(
            remaining
                .iter()
                .any(|e| e.event_type == t && e.timestamp == new),
            "in-window {t} must survive"
        );
    }
    for t in preserved {
        assert!(
            remaining
                .iter()
                .any(|e| e.event_type == t && e.timestamp == old),
            "lifecycle family {t} must survive regardless of age"
        );
    }

    // Idempotent: a re-run with the same cutoff removes nothing more.
    let removed_again = store
        .delete_ephemeral_events_before(cutoff)
        .await
        .expect("sweep re-run");
    assert_eq!(removed_again, 0);
}

/// Earlier test retained for coverage of the legacy behavior (stream-only sweep);
/// the new `ephemeral_event_retention_sweep_extended_families` above covers the
/// extended scope (finding F4).
#[tokio::test]
async fn stream_retention_sweep_trims_only_old_stream_events() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    let agent = EventActor {
        actor_type: ActorType::Agent,
        id: Some("agent-1".to_string()),
        ..Default::default()
    };

    // Mixed families across ages. Old = 2026-01-01, new = 2026-06-01.
    let old = "2026-01-01T00:00:00Z";
    let new = "2026-06-01T00:00:00Z";
    let seed = vec![
        // Old stream chunks (should be deleted by the sweep).
        typed_event(&ws, old, events::AGENT_STREAM_START, agent.clone()),
        typed_event(&ws, old, events::AGENT_STREAM_ACTIVITY, agent.clone()),
        typed_event(&ws, old, events::AGENT_STREAM_END, agent.clone()),
        // New stream event (within TTL — must survive).
        typed_event(&ws, new, events::AGENT_STREAM_ACTIVITY, agent.clone()),
        // Old non-stream families (must NEVER be deleted regardless of age).
        typed_event(&ws, old, events::AGENT_STARTED, agent.clone()),
        typed_event(&ws, old, events::AGENT_TOOL_CALL, agent.clone()),
        typed_event(&ws, old, events::FILE_CHANGED, agent.clone()),
        typed_event(&ws, old, events::NOTE_UPDATED, agent.clone()),
        typed_event(&ws, old, events::TASK_STATUS_CHANGED, agent.clone()),
    ];
    for ev in &seed {
        store.insert_event(ev).await.expect("insert seed event");
    }

    // Cutoff between old and new: only old stream chunks are eligible.
    let cutoff = "2026-03-01T00:00:00Z";
    let removed = store
        .sqlite()
        .delete_stream_events_before(cutoff)
        .await
        .expect("sweep");
    // NOTE: this test predates the finding F4 extension; after the extension
    // landed, `delete_stream_events_before` became an alias for
    // `delete_ephemeral_events_before`, so the old FILE_CHANGED event is now
    // also removed. The assertion below reflects the new behavior (4 removed:
    // 3 stream + 1 file). The legacy name is preserved for backward compat.
    assert_eq!(removed, 4, "extended sweep includes file:* (finding F4)");

    let remaining = store
        .events_by_workspace(&ws, 100)
        .await
        .expect("remaining");
    assert_eq!(remaining.len(), 5);
    // The surviving stream event is the new one; no old stream events remain.
    let stream_types: Vec<&str> = remaining
        .iter()
        .filter(|e| e.event_type.starts_with(events::AGENT_STREAM_PREFIX))
        .map(|e| e.timestamp.as_str())
        .collect();
    assert_eq!(stream_types, vec![new]);
    // Every non-ephemeral family survives, including the old ones (file:* is
    // now ephemeral so the old FILE_CHANGED was removed).
    for t in [
        events::AGENT_STARTED,
        events::AGENT_TOOL_CALL,
        events::NOTE_UPDATED,
        events::TASK_STATUS_CHANGED,
    ] {
        assert!(
            remaining.iter().any(|e| e.event_type == t),
            "preserved family {t} missing"
        );
    }

    // Idempotent: a re-run with the same cutoff removes nothing more.
    let removed_again = store
        .sqlite()
        .delete_stream_events_before(cutoff)
        .await
        .expect("sweep re-run");
    assert_eq!(removed_again, 0);
}

/// Finding F4 (fsync half): `connect()` sets `PRAGMA synchronous = NORMAL`
/// (safe under WAL) to cut fsync load on high-write workloads. This test
/// asserts that a fresh pool has `synchronous = NORMAL` (2 in `SQLite`'s integer
/// encoding: 0=OFF, 1=NORMAL, 2=FULL).
#[tokio::test]
async fn connect_sets_synchronous_normal_under_wal() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    // Query the PRAGMA value. SQLite returns the integer code: 0=OFF, 1=NORMAL, 2=FULL.
    let row: (i64,) = sqlx::query_as("PRAGMA synchronous")
        .fetch_one(store.read_pool())
        .await
        .expect("query pragma");
    assert_eq!(row.0, 1, "synchronous should be NORMAL (1) under WAL");

    // Verify WAL mode is also set (journal_mode).
    let jm: (String,) = sqlx::query_as("PRAGMA journal_mode")
        .fetch_one(store.read_pool())
        .await
        .expect("query journal_mode");
    assert_eq!(jm.0.to_lowercase(), "wal", "journal_mode should be WAL");
}

#[tokio::test]
async fn stream_retention_sweep_disabled_is_noop_in_practice() {
    // The daemon disables the sweep at TTL=0 by never calling it; at the store
    // layer a cutoff older than every row is a safe no-op (nothing eligible).
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    let agent = EventActor {
        actor_type: ActorType::Agent,
        id: Some("agent-1".to_string()),
        ..Default::default()
    };
    store
        .insert_event(&typed_event(
            &ws,
            "2026-06-01T00:00:00Z",
            events::AGENT_STREAM_ACTIVITY,
            agent,
        ))
        .await
        .expect("insert");

    let removed = store
        .sqlite()
        .delete_stream_events_before("2020-01-01T00:00:00Z")
        .await
        .expect("sweep");
    assert_eq!(removed, 0);
    assert_eq!(store.events_by_workspace(&ws, 10).await.unwrap().len(), 1);
}

/// `agent:tool:call` has its own TTL sweep (`delete_tool_call_events_before`):
/// tool calls older than the cutoff are removed, newer ones are retained, and
/// no other family is touched. The ephemeral sweep continues to leave tool
/// calls alone regardless of age.
#[tokio::test]
async fn tool_call_retention_sweep_trims_only_old_tool_calls() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    let agent = EventActor {
        actor_type: ActorType::Agent,
        id: Some("agent-1".to_string()),
        ..Default::default()
    };

    let old = "2026-01-01T00:00:00Z";
    let new = "2026-06-01T00:00:00Z";
    let seed = vec![
        // Old tool calls (eligible for the tool-call TTL sweep).
        typed_event(&ws, old, events::AGENT_TOOL_CALL, agent.clone()),
        typed_event(&ws, old, events::AGENT_TOOL_CALL, agent.clone()),
        // New tool call (within TTL — must survive).
        typed_event(&ws, new, events::AGENT_TOOL_CALL, agent.clone()),
        // Other old families — the tool-call sweep must not touch them.
        typed_event(&ws, old, events::AGENT_STARTED, agent.clone()),
        typed_event(&ws, old, events::NOTE_UPDATED, agent.clone()),
        typed_event(&ws, old, events::FILE_CHANGED, agent.clone()),
    ];
    for ev in &seed {
        store.insert_event(ev).await.expect("insert seed event");
    }

    let cutoff = "2026-03-01T00:00:00Z";
    let removed = store
        .delete_tool_call_events_before(cutoff)
        .await
        .expect("tool-call sweep");
    assert_eq!(removed, 2, "only the 2 old tool calls are removed");

    let remaining = store
        .events_by_workspace(&ws, 100)
        .await
        .expect("remaining");
    assert_eq!(remaining.len(), 4);
    assert!(
        remaining
            .iter()
            .any(|e| e.event_type == events::AGENT_TOOL_CALL && e.timestamp == new),
        "new tool call must survive"
    );
    for t in [
        events::AGENT_STARTED,
        events::NOTE_UPDATED,
        events::FILE_CHANGED,
    ] {
        assert!(
            remaining.iter().any(|e| e.event_type == t),
            "other family {t} must be untouched"
        );
    }

    // Idempotent: a re-run with the same cutoff removes nothing more.
    let removed_again = store
        .delete_tool_call_events_before(cutoff)
        .await
        .expect("re-run");
    assert_eq!(removed_again, 0);

    // The ephemeral sweep still never touches tool calls, even with a cutoff
    // newer than every row (it removes only the old FILE_CHANGED here).
    let ephemeral_removed = store
        .delete_ephemeral_events_before("2027-01-01T00:00:00Z")
        .await
        .expect("ephemeral sweep");
    assert_eq!(ephemeral_removed, 1, "only FILE_CHANGED is ephemeral here");
    let after = store.events_by_workspace(&ws, 100).await.expect("after");
    assert!(
        after
            .iter()
            .any(|e| e.event_type == events::AGENT_TOOL_CALL && e.timestamp == new),
        "tool call survives the ephemeral sweep"
    );
}

/// Chunked deletion completes: seeding more old tool-call rows than
/// `RETENTION_DELETE_CHUNK` still sweeps them all in a single call (the
/// chunk loop keeps going until a short chunk), and newer rows survive.
#[tokio::test]
async fn retention_sweep_chunked_deletion_completes() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    let agent = EventActor {
        actor_type: ActorType::Agent,
        id: Some("agent-1".to_string()),
        ..Default::default()
    };

    let old = "2026-01-01T00:00:00Z";
    let new = "2026-06-01T00:00:00Z";
    let total_old = usize::try_from(crate::event_repo::RETENTION_DELETE_CHUNK)
        .expect("value fits in usize")
        * 2
        + 50;
    let mut seed: Vec<NewEvent> = (0..total_old)
        .map(|_| typed_event(&ws, old, events::AGENT_TOOL_CALL, agent.clone()))
        .collect();
    seed.push(typed_event(
        &ws,
        new,
        events::AGENT_TOOL_CALL,
        agent.clone(),
    ));
    for batch in seed.chunks(500) {
        store.insert_events(batch).await.expect("insert batch");
    }

    let removed = store
        .delete_tool_call_events_before("2026-03-01T00:00:00Z")
        .await
        .expect("chunked sweep");
    assert_eq!(removed, total_old as u64, "all old chunks swept");

    let remaining = store
        .events_by_type(&ws, events::AGENT_TOOL_CALL, 10)
        .await
        .expect("remaining");
    assert_eq!(remaining.len(), 1, "only the new tool call survives");
    assert_eq!(remaining[0].timestamp, new);
}

/// The retention DELETEs must be index-driven (no full table scan): the inner
/// row-selection of both the prefix-family and exact-type shapes uses the
/// composite `idx_event_type_time` index (migration 0051).
#[tokio::test]
async fn retention_delete_query_plan_uses_index() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let prefix_plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(
        "EXPLAIN QUERY PLAN DELETE FROM event WHERE rowid IN (
            SELECT rowid FROM event
            WHERE event_type >= ? AND event_type < ? AND timestamp < ?
            LIMIT ?
        )",
    )
    .bind("agent:stream:")
    .bind("agent:stream;")
    .bind("2026-01-01T00:00:00Z")
    .bind(1000_i64)
    .fetch_all(store.read_pool())
    .await
    .expect("explain prefix delete");

    let exact_plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(
        "EXPLAIN QUERY PLAN DELETE FROM event WHERE rowid IN (
            SELECT rowid FROM event
            WHERE event_type = ? AND timestamp < ?
            LIMIT ?
        )",
    )
    .bind("agent:tool:call")
    .bind("2026-01-01T00:00:00Z")
    .bind(1000_i64)
    .fetch_all(store.read_pool())
    .await
    .expect("explain exact delete");

    for (name, plan) in [("prefix", &prefix_plan), ("exact", &exact_plan)] {
        let details: Vec<&str> = plan.iter().map(|r| r.3.as_str()).collect();
        assert!(
            details.iter().any(|d| d.contains("idx_event_type_time")),
            "{name} plan should use idx_event_type_time: {details:?}"
        );
        assert!(
            !details.iter().any(|d| d.trim() == "SCAN event"),
            "{name} plan must not full-scan the event table: {details:?}"
        );
    }
}

/// Disk-space reclamation: a freshly created database is in
/// `auto_vacuum = INCREMENTAL` mode, pages emptied by retention deletes land
/// on the freelist, and bounded `Store::incremental_vacuum_chunk` calls actually
/// release them (freelist shrinks, logical `page_count` drops).
#[tokio::test]
async fn incremental_vacuum_releases_freelist_pages() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    let agent = EventActor {
        actor_type: ActorType::Agent,
        id: Some("agent-1".to_string()),
        ..Default::default()
    };

    // New databases must be created in incremental auto-vacuum mode (2).
    let auto_vacuum: i64 = sqlx::query("PRAGMA auto_vacuum")
        .fetch_one(store.write_pool())
        .await
        .expect("query auto_vacuum")
        .get(0);
    assert_eq!(auto_vacuum, 2, "new DB should have auto_vacuum=INCREMENTAL");

    // Seed enough bulky ephemeral events to allocate a meaningful number of
    // pages (~4KB payload each, several hundred rows).
    let payload = "x".repeat(4096);
    let seed: Vec<NewEvent> = (0..300)
        .map(|_| NewEvent {
            workspace_id: ws.clone(),
            timestamp: "2026-01-01T00:00:00Z".to_string(),
            event_type: events::TERMINAL_DATA.to_string(),
            actor: agent.clone(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: json!({ "chunk": payload }),
        })
        .collect();
    for batch in seed.chunks(100) {
        store.insert_events(batch).await.expect("insert batch");
    }

    let pages_before: i64 = sqlx::query("PRAGMA page_count")
        .fetch_one(store.write_pool())
        .await
        .expect("page_count before")
        .get(0);

    // Retention sweep deletes every seeded row; the emptied pages go to the
    // freelist instead of being returned to the filesystem.
    let removed = store
        .delete_ephemeral_events_before("2027-01-01T00:00:00Z")
        .await
        .expect("sweep");
    assert_eq!(removed, 300);
    let freelist_after_delete = store.freelist_count().await.expect("freelist");
    assert!(
        freelist_after_delete > 0,
        "deletes should leave pages on the freelist (got {freelist_after_delete})"
    );

    // A bounded call frees at most `max_pages` per invocation.
    let freed_bounded = store
        .incremental_vacuum_chunk(8)
        .await
        .expect("bounded vacuum")
        .pages_freed;
    assert!(
        freed_bounded > 0 && freed_bounded <= 8,
        "bounded incremental_vacuum should free 1..=8 pages (got {freed_bounded})"
    );

    // Draining the rest empties the freelist and shrinks the logical DB size.
    let freed_rest = store
        .incremental_vacuum_chunk(1_000_000)
        .await
        .expect("drain vacuum")
        .pages_freed;
    assert_eq!(
        freed_bounded + freed_rest,
        freelist_after_delete.cast_unsigned(),
        "all freelist pages should be released"
    );
    assert_eq!(store.freelist_count().await.expect("freelist"), 0);

    let pages_after: i64 = sqlx::query("PRAGMA page_count")
        .fetch_one(store.write_pool())
        .await
        .expect("page_count after")
        .get(0);
    assert!(
        pages_after < pages_before,
        "page_count should shrink after vacuum ({pages_before} -> {pages_after})"
    );
}

/// `Store::incremental_vacuum_chunk` frees at most `max_pages` per step on
/// one write connection, reports the freelist left behind exactly as
/// `PRAGMA freelist_count` sees it, and releases the connection so the next
/// writer can acquire it immediately (intent-hq/intent#7448).
#[tokio::test]
async fn incremental_vacuum_chunk_reports_freed_and_remaining() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    let payload = "x".repeat(4096);
    let seed: Vec<NewEvent> = (0..200)
        .map(|_| NewEvent {
            workspace_id: ws.clone(),
            timestamp: "2026-01-01T00:00:00Z".to_string(),
            event_type: events::TERMINAL_DATA.to_string(),
            actor: EventActor::default(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: json!({ "chunk": payload }),
        })
        .collect();
    for batch in seed.chunks(100) {
        store.insert_events(batch).await.expect("insert batch");
    }
    store
        .delete_ephemeral_events_before("2027-01-01T00:00:00Z")
        .await
        .expect("sweep");
    let freelist_before = store.freelist_count().await.expect("freelist");
    assert!(
        freelist_before > 8,
        "seed should leave a freelist (got {freelist_before})"
    );

    let chunk = store.incremental_vacuum_chunk(4).await.expect("chunk");
    assert!(
        (1..=4).contains(&chunk.pages_freed),
        "a 4-page chunk frees 1..=4 pages (got {})",
        chunk.pages_freed
    );
    let freelist_after = store.freelist_count().await.expect("freelist");
    assert_eq!(chunk.freelist_remaining, freelist_after.cast_unsigned());
    assert_eq!(
        chunk.pages_freed + chunk.freelist_remaining,
        freelist_before.cast_unsigned()
    );
    // Pool release on drop is asynchronous in sqlx, so wait briefly rather
    // than `try_acquire`; a held connection would block for the full 10 s
    // acquire timeout.
    let reacquired = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(2)),
        store.write_pool().acquire(),
    )
    .await;
    assert!(
        matches!(reacquired, Ok(Ok(_))),
        "the chunk must hand the write connection back to the pool"
    );
    drop(reacquired);
    assert!(store.page_size().await.expect("page_size") > 0);

    // `PRAGMA incremental_vacuum(0)` means "the whole freelist" to SQLite;
    // the chunk clamps it to a single page instead.
    let zero = store.incremental_vacuum_chunk(0).await.expect("zero chunk");
    assert_eq!(
        zero.pages_freed, 1,
        "a 0-page request must free exactly 1 page"
    );
    assert!(zero.freelist_remaining > 0);
}

/// One-time activation (monorepo#720 finding 1): a legacy database created
/// without `auto_vacuum` stays in NONE mode when reopened through `Store::open`
/// (the connect pragma is recorded but inert), so
/// `Store::activate_incremental_vacuum` must run a VACUUM that converts it to
/// incremental mode, shrinks the file, and makes subsequent bounded
/// `incremental_vacuum` calls effective. A second activation is a no-op.
#[tokio::test]
async fn activate_incremental_vacuum_converts_legacy_none_db() {
    let tmp = TempDb::new();

    // Build the legacy database with a raw connection that does NOT apply the
    // auto_vacuum pragma (SQLite defaults to NONE), then seed + delete bulky
    // rows so the freelist is non-empty and the file is bloated.
    {
        let opts = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&tmp.path)
            .create_if_missing(true);
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(opts)
            .await
            .expect("open legacy pool");
        sqlx::query("CREATE TABLE filler (id INTEGER PRIMARY KEY, data BLOB)")
            .execute(&pool)
            .await
            .expect("create filler");
        for i in 0..64i64 {
            sqlx::query("INSERT INTO filler (id, data) VALUES (?, zeroblob(65536))")
                .bind(i)
                .execute(&pool)
                .await
                .expect("insert filler");
        }
        sqlx::query("DELETE FROM filler")
            .execute(&pool)
            .await
            .expect("delete filler");
        let mode: i64 = sqlx::query("PRAGMA auto_vacuum")
            .fetch_one(&pool)
            .await
            .expect("query auto_vacuum")
            .get(0);
        assert_eq!(mode, 0, "legacy DB should be created in NONE mode");
        pool.close().await;
    }

    let store = Store::open(&tmp.path).await.expect("open store");
    // The connect pragma alone does not convert an existing NONE database.
    let mode: i64 = sqlx::query("PRAGMA auto_vacuum")
        .fetch_one(store.write_pool())
        .await
        .expect("query auto_vacuum")
        .get(0);
    assert_eq!(mode, 0, "reopened legacy DB should still report NONE");
    assert!(
        store.freelist_count().await.expect("freelist") > 0,
        "seed deletes should leave pages on the freelist"
    );

    // Activation runs the one-time VACUUM: incremental mode on, file shrunk.
    match store
        .activate_incremental_vacuum()
        .await
        .expect("activation")
    {
        AutoVacuumActivation::Activated {
            pages_before,
            pages_after,
            ..
        } => assert!(
            pages_after < pages_before,
            "VACUUM should shrink the file ({pages_before} -> {pages_after})"
        ),
        AutoVacuumActivation::AlreadyIncremental => {
            panic!("first activation on a NONE DB should run VACUUM")
        }
    }
    let mode: i64 = sqlx::query("PRAGMA auto_vacuum")
        .fetch_one(store.write_pool())
        .await
        .expect("query auto_vacuum")
        .get(0);
    assert_eq!(mode, 2, "activation should leave auto_vacuum=INCREMENTAL");

    // Post-activation churn proves incremental_vacuum is now effective:
    // deletes land on the freelist and the bounded call releases them.
    sqlx::query("CREATE TABLE churn (id INTEGER PRIMARY KEY, data BLOB)")
        .execute(store.write_pool())
        .await
        .expect("create churn");
    for i in 0..16i64 {
        sqlx::query("INSERT INTO churn (id, data) VALUES (?, zeroblob(65536))")
            .bind(i)
            .execute(store.write_pool())
            .await
            .expect("insert churn");
    }
    sqlx::query("DELETE FROM churn")
        .execute(store.write_pool())
        .await
        .expect("delete churn");
    assert!(
        store.freelist_count().await.expect("freelist") > 0,
        "churn deletes should leave pages on the freelist"
    );
    let freed = store
        .incremental_vacuum_chunk(1_000_000)
        .await
        .expect("incremental vacuum")
        .pages_freed;
    assert!(
        freed > 0,
        "incremental_vacuum should release pages after activation (got {freed})"
    );

    // Second activation is a no-op on the now-incremental database.
    assert_eq!(
        store
            .activate_incremental_vacuum()
            .await
            .expect("second activation"),
        AutoVacuumActivation::AlreadyIncremental
    );
}

fn sample_agent_session(id: &AgentId, ws: &WorkspaceId) -> AgentSession {
    let ts = now_iso();
    AgentSession {
        id: id.clone(),
        workspace_id: ws.clone(),
        name: "Builder".to_string(),
        model: Some("opus".to_string()),
        system_prompt: Some("be helpful".to_string()),
        created_at: ts.clone(),
        updated_at: ts,
        ..Default::default()
    }
}
/// The `IS NULL` guard's race contract at the store level: the first
/// materialization wins, and a second call with a DIFFERENT snapshot (the
/// lost-race path — caller's in-memory session still NULL while the DB row
/// was stamped concurrently) leaves the row untouched and returns the
/// winner's snapshot. `updated_at` stays untouched throughout.
#[tokio::test]
async fn materialize_harness_features_first_write_wins() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent_id = AgentId::from("agent-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
    let session = sample_agent_session(&agent_id, &ws);
    let original_updated_at = session.updated_at.clone();
    store
        .insert_agent_session(&session)
        .await
        .expect("insert session");

    let winner = serde_json::json!({"taskGraph": true});
    let loser = serde_json::json!({"taskGraph": false});
    let first = store
        .materialize_agent_session_harness_features(&agent_id, &winner)
        .await
        .expect("first materialization");
    assert_eq!(first, Some(winner.clone()), "first write persists");
    let second = store
        .materialize_agent_session_harness_features(&agent_id, &loser)
        .await
        .expect("second materialization");
    assert_eq!(
        second,
        Some(winner),
        "lost race adopts the winner's snapshot, not the loser's"
    );
    let row = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get session");
    assert_eq!(
        row.updated_at, original_updated_at,
        "materialization must not touch updated_at"
    );
}

#[tokio::test]
async fn agent_session_round_trip_and_append_only_log() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");

    let agent_id = AgentId::from("agent-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws))
        .await
        .expect("insert session");

    // Append-only log: seq is monotonic per agent, starting at 0.
    let m0 = store
        .append_agent_message(
            &agent_id,
            "user",
            &json!([{ "type": "text", "text": "hi" }]),
            "t0",
        )
        .await
        .expect("append m0");
    let m1 = store
        .append_agent_message(
            &agent_id,
            "assistant",
            &json!([{ "type": "text", "text": "yo" }]),
            "t1",
        )
        .await
        .expect("append m1");
    assert_eq!(m0.seq, 0);
    assert_eq!(m1.seq, 1);

    // Round-trip the session with its full message log (chronological order).
    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    assert_eq!(loaded.name, "Builder");
    assert_eq!(loaded.model.as_deref(), Some("opus"));
    assert_eq!(loaded.status, AgentStatus::Pending);
    assert_eq!(loaded.messages.len(), 2);
    assert_eq!(loaded.messages[0].seq, 0);
    assert_eq!(loaded.messages[0].role, "user");
    assert_eq!(
        loaded.messages[0].content,
        json!([{ "type": "text", "text": "hi" }])
    );
    assert_eq!(loaded.messages[1].seq, 1);

    // getConversation cap: most-recent N, still oldest→newest.
    assert_eq!(
        store.count_agent_messages(&agent_id).await.expect("count"),
        2
    );
    let recent = store
        .get_agent_messages(&agent_id, Some(1))
        .await
        .expect("recent");
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0].seq, 1);

    let listed = store
        .list_agent_sessions_with_transcripts(&ws)
        .await
        .expect("list");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, agent_id);
    assert_eq!(listed[0].messages.len(), 2);
}

/// Attention-request fields (`attention_request_kind` / `..._reason` /
/// `..._timestamp`) round-trip through insert → `set_attention_request` →
/// get, and `clear_attention_request` clears them exactly once: `true` when a
/// request was pending, `false` on the no-op repeat, `NotFound` for a missing
/// session or workspace mismatch.
#[tokio::test]
async fn agent_session_attention_request_round_trip_and_clear() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");

    let agent_id = AgentId::from("agent-eeeeeeee-1111-2222-3333-555555555555");
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws))
        .await
        .expect("insert session");

    // No request pending: the clear is a no-op returning false.
    assert!(!store
        .clear_attention_request(&ws, &agent_id, "t-clear-0")
        .await
        .expect("noop clear"));

    // Persist a pending request via the narrow attention writer.
    store
        .set_attention_request(&ws, &agent_id, "blocker", "sandbox is broken", "t-attn")
        .await
        .expect("set attention request");

    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("reload");
    assert_eq!(loaded.attention_request_kind.as_deref(), Some("blocker"));
    assert_eq!(
        loaded.attention_request_reason.as_deref(),
        Some("sandbox is broken")
    );
    assert_eq!(
        loaded.attention_request_timestamp.as_deref(),
        Some("t-attn")
    );

    // Workspace mismatch → NotFound, and the pending request survives.
    let other_ws = WorkspaceId::new();
    assert!(matches!(
        store
            .clear_attention_request(&other_ws, &agent_id, "t-clear-x")
            .await,
        Err(Error::NotFound(_))
    ));

    // Present → cleared (true), fields NULLed, updated_at refreshed.
    assert!(store
        .clear_attention_request(&ws, &agent_id, "t-clear-1")
        .await
        .expect("clear"));
    let cleared = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("cleared");
    assert_eq!(cleared.attention_request_kind, None);
    assert_eq!(cleared.attention_request_reason, None);
    assert_eq!(cleared.attention_request_timestamp, None);
    assert_eq!(cleared.updated_at, "t-clear-1");

    // Repeat is the no-op false again; a missing session is NotFound.
    assert!(!store
        .clear_attention_request(&ws, &agent_id, "t-clear-2")
        .await
        .expect("noop clear 2"));
    assert!(matches!(
        store
            .clear_attention_request(&ws, &AgentId::from("agent-missing"), "t")
            .await,
        Err(Error::NotFound(_))
    ));

    // Narrow-writer NotFound parity: missing session and workspace mismatch.
    assert!(matches!(
        store
            .set_attention_request(&ws, &AgentId::from("agent-missing"), "blocker", "r", "t")
            .await,
        Err(Error::NotFound(_))
    ));
    assert!(matches!(
        store
            .set_attention_request(&WorkspaceId::new(), &agent_id, "blocker", "r", "t")
            .await,
        Err(Error::NotFound(_))
    ));
}

/// G9 regression (attention-clobber race): the full-row
/// `update_agent_session` must NOT write the `attention_request_*` columns.
/// A long-lived in-memory `AgentSession` persisted mid-race can therefore
/// neither resurrect a request that `clear_attention_request` already `NULLed`
/// nor clobber a fresh one written by `set_attention_request` in the interim.
#[tokio::test]
async fn full_row_update_never_touches_attention_request_columns() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent_id = AgentId::from("agent-eeeeeeee-1111-2222-3333-666666666666");
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws))
        .await
        .expect("insert session");

    // Race A: a stale session snapshot carrying a pending request must not
    // resurrect it after a narrow clear.
    store
        .set_attention_request(&ws, &agent_id, "blocker", "sandbox broken", "t-attn")
        .await
        .expect("set attention request");
    let stale = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("snapshot");
    assert_eq!(stale.attention_request_kind.as_deref(), Some("blocker"));
    assert!(store
        .clear_attention_request(&ws, &agent_id, "t-clear")
        .await
        .expect("clear"));
    store
        .update_agent_session(&ws, &stale)
        .await
        .expect("racing full-row persist");
    let after = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("reload");
    assert_eq!(
        after.attention_request_kind, None,
        "full-row persist of a stale session must not resurrect a cleared request"
    );
    assert_eq!(after.attention_request_reason, None);
    assert_eq!(after.attention_request_timestamp, None);

    // Race B: a stale request-free snapshot must not clobber a fresh request.
    let stale = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("snapshot");
    store
        .set_attention_request(&ws, &agent_id, "discussion", "need a decision", "t-attn-2")
        .await
        .expect("set attention request");
    store
        .update_agent_session(&ws, &stale)
        .await
        .expect("racing full-row persist");
    let after = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("reload");
    assert_eq!(
        after.attention_request_kind.as_deref(),
        Some("discussion"),
        "full-row persist of a stale session must not clobber a fresh request"
    );
    assert_eq!(
        after.attention_request_reason.as_deref(),
        Some("need a decision")
    );
    assert_eq!(
        after.attention_request_timestamp.as_deref(),
        Some("t-attn-2")
    );
}

/// `insert_agent_session_with_messages` persists the session and its whole
/// transcript in one transaction: on success everything lands with 0-based
/// monotonic seq, and on failure (duplicate session id) NOTHING lands — no
/// session row and no message rows (the legacy importer's retry-safety
/// contract).
#[tokio::test]
async fn agent_session_with_messages_is_atomic() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");

    let agent_id = AgentId::from("agent-cccccccc-1111-2222-3333-444444444444");
    let metadata = json!({ "source": "legacy" });
    let contents = [
        json!([{ "type": "text", "text": "hi" }]),
        json!([{ "type": "text", "text": "yo" }]),
    ];
    let rows = vec![
        crate::ReplaceMessage {
            role: "user",
            content: &contents[0],
            metadata: Some(&metadata),
            created_at: "t0",
        },
        crate::ReplaceMessage {
            role: "assistant",
            content: &contents[1],
            metadata: None,
            created_at: "t1",
        },
    ];
    store
        .insert_agent_session_with_messages(&sample_agent_session(&agent_id, &ws), &rows)
        .await
        .expect("insert with messages");

    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    assert_eq!(loaded.messages.len(), 2);
    assert_eq!(loaded.messages[0].seq, 0);
    assert_eq!(loaded.messages[0].role, "user");
    assert_eq!(loaded.messages[0].metadata.as_ref(), Some(&metadata));
    assert_eq!(loaded.messages[1].seq, 1);
    assert!(loaded.messages[1].metadata.is_none());

    // Re-inserting the same id fails wholesale: the original transcript is
    // untouched and no extra rows landed.
    let err = store
        .insert_agent_session_with_messages(&sample_agent_session(&agent_id, &ws), &rows)
        .await;
    assert!(err.is_err());
    assert_eq!(
        store.count_agent_messages(&agent_id).await.expect("count"),
        2
    );
}

/// `get_agent_session_status` is the lightweight status-only accessor backing
/// the STAB-52 queue-drain gate: it returns the persisted status without
/// loading the message log, tracks `set_agent_session_status` updates, and
/// mirrors `get_agent_session_with_transcript`'s `NotFound` for missing rows.
#[tokio::test]
async fn agent_session_status_only_lookup() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent_id = AgentId::from("agent-aaaaaaaa-5555-6666-7777-888888888888");
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws))
        .await
        .expect("insert session");

    let status = store
        .get_agent_session_status(&agent_id)
        .await
        .expect("status");
    assert_eq!(status, AgentStatus::Pending);

    store
        .set_agent_session_status(&ws, &agent_id, AgentStatus::Error, false, "t1", None)
        .await
        .expect("set status");
    let status = store
        .get_agent_session_status(&agent_id)
        .await
        .expect("status after update");
    assert_eq!(status, AgentStatus::Error);

    let missing = AgentId::from("agent-ffffffff-0000-0000-0000-000000000000");
    assert!(matches!(
        store.get_agent_session_status(&missing).await,
        Err(intent_core::Error::NotFound(_))
    ));
}

/// `set_agent_session_resolved_model` (D13/D14) guard: the write lands only
/// while the NORMALIZED `model` still equals `expected_model` (`None`
/// matches NULL) — callers hold the model surfaced by reads, which the 0113
/// backstop always splits — and a mismatch (concurrent `agent.setModel`)
/// returns `false` and leaves `resolved_model` untouched.
/// `clear_agent_session_resolved_model` is idempotent (already-NULL column
/// and absent row are both no-ops).
#[tokio::test]
async fn agent_session_resolved_model_guard_and_clear() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent_id = AgentId::from("agent-aaaaaaaa-1111-2222-3333-555555555555");
    let mut session = sample_agent_session(&agent_id, &ws);
    session.model = Some("claude-code:claude-fable-5[1m]".to_string());
    store
        .insert_agent_session(&session)
        .await
        .expect("insert session");

    // Guard failure: expected_model no longer matches → false, no write.
    let landed = store
        .set_agent_session_resolved_model(&ws, &agent_id, Some("sonnet"), Some("Sonnet 5"))
        .await
        .expect("guarded write");
    assert!(!landed, "mismatched expected_model must not land");
    let (_, resolved, _, _) = store
        .get_agent_session_token_usage(&ws, &agent_id)
        .await
        .expect("read");
    assert_eq!(resolved, None, "resolved_model untouched on guard failure");

    // Guard failure: expecting NULL against a non-NULL model → false.
    let landed = store
        .set_agent_session_resolved_model(&ws, &agent_id, None, Some("Fable 5"))
        .await
        .expect("guarded write");
    assert!(!landed, "None expected_model must not match a set model");

    // Guard success: the split model (what a read of this legacy compound
    // row surfaces) lands the resolution.
    let landed = store
        .set_agent_session_resolved_model(
            &ws,
            &agent_id,
            Some("claude-fable-5[1m]"),
            Some("Fable 5"),
        )
        .await
        .expect("guarded write");
    assert!(landed);
    let (_, resolved, _, _) = store
        .get_agent_session_token_usage(&ws, &agent_id)
        .await
        .expect("read");
    assert_eq!(resolved.as_deref(), Some("Fable 5"));

    // A None resolution overwrites (clears) via the same guarded write.
    let landed = store
        .set_agent_session_resolved_model(&ws, &agent_id, Some("claude-fable-5[1m]"), None)
        .await
        .expect("guarded clear");
    assert!(landed);
    let (_, resolved, _, _) = store
        .get_agent_session_token_usage(&ws, &agent_id)
        .await
        .expect("read");
    assert_eq!(resolved, None);

    // clear is idempotent: already-NULL column and absent row are no-ops.
    store
        .clear_agent_session_resolved_model(&ws, &agent_id)
        .await
        .expect("clear on already-NULL column");
    let missing = AgentId::from("agent-ffffffff-0000-0000-0000-000000000001");
    store
        .clear_agent_session_resolved_model(&ws, &missing)
        .await
        .expect("clear on absent row is a no-op");

    // D13: a NULL-model session is guarded with `None` expected_model.
    let null_model_id = AgentId::from("agent-aaaaaaaa-1111-2222-3333-666666666666");
    let mut null_session = sample_agent_session(&null_model_id, &ws);
    null_session.model = None;
    store
        .insert_agent_session(&null_session)
        .await
        .expect("insert NULL-model session");
    let landed = store
        .set_agent_session_resolved_model(&ws, &null_model_id, None, Some("Opus 4.8"))
        .await
        .expect("guarded write on NULL model");
    assert!(landed, "None expected_model matches NULL");
    let (model, resolved, _, _) = store
        .get_agent_session_token_usage(&ws, &null_model_id)
        .await
        .expect("read");
    assert_eq!(model, None, "model stays NULL");
    assert_eq!(resolved.as_deref(), Some("Opus 4.8"));
}

/// `set_agent_session_status` `stop_reason` parameter: `None` leaves the column
/// untouched; `Some(None)` clears it to NULL; `Some(Some(reason))` sets the
/// new value. Exercises the three-way encoding for set/clear/leave-unchanged
/// across a status update. `stop_reason_timestamp` is coupled: set → stamped
/// with the update's `updated_at`, clear → NULL, unchanged → untouched.
#[tokio::test]
async fn agent_session_stop_reason_set_clear_unchanged() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent_id = AgentId::from("agent-aaaaaaaa-1111-2222-3333-444444444444");
    let mut session = sample_agent_session(&agent_id, &ws);
    session.stop_reason = None;
    store
        .insert_agent_session(&session)
        .await
        .expect("insert session");

    // Verify initial state: stop_reason is None.
    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get session");
    assert_eq!(loaded.stop_reason, None);
    assert_eq!(loaded.stop_reason_timestamp, None);

    // Set a stop reason via set_agent_session_status with Some(Some("error")).
    store
        .set_agent_session_status(
            &ws,
            &agent_id,
            AgentStatus::Error,
            false,
            "t1",
            Some(Some("error".to_string())),
        )
        .await
        .expect("set status with stop_reason");
    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get after set");
    assert_eq!(loaded.stop_reason, Some("error".to_string()));
    assert_eq!(loaded.stop_reason_timestamp, Some("t1".to_string()));
    assert_eq!(loaded.status, AgentStatus::Error);

    // Leave stop_reason untouched (pass None) when updating status.
    store
        .set_agent_session_status(&ws, &agent_id, AgentStatus::RuntimeIdle, false, "t2", None)
        .await
        .expect("set status without touching stop_reason");
    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get after unchanged");
    assert_eq!(loaded.stop_reason, Some("error".to_string()));
    assert_eq!(loaded.stop_reason_timestamp, Some("t1".to_string()));
    assert_eq!(loaded.status, AgentStatus::RuntimeIdle);

    // Clear stop_reason via Some(None).
    store
        .set_agent_session_status(
            &ws,
            &agent_id,
            AgentStatus::Pending,
            false,
            "t3",
            Some(None),
        )
        .await
        .expect("clear stop_reason");
    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get after clear");
    assert_eq!(loaded.stop_reason, None);
    assert_eq!(loaded.stop_reason_timestamp, None);
    assert_eq!(loaded.status, AgentStatus::Pending);

    // update_agent_session also persists stop_reason + stop_reason_timestamp.
    let mut updated = loaded.clone();
    updated.stop_reason = Some("max_turns".to_string());
    updated.stop_reason_timestamp = Some("t4".to_string());
    updated.status = AgentStatus::Completed;
    store
        .update_agent_session(&ws, &updated)
        .await
        .expect("update with stop_reason");
    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get after update");
    assert_eq!(loaded.stop_reason, Some("max_turns".to_string()));
    assert_eq!(loaded.stop_reason_timestamp, Some("t4".to_string()));
    assert_eq!(loaded.status, AgentStatus::Completed);
}

/// `stop_reason_error_code` and `stop_reason_provider_id` couple to
/// `stop_reason` across set, unchanged (`None`), unclassified overwrite,
/// clear (`Some(None)`), and `update_agent_session` — and `provider_id` is
/// never orphaned without an `error_code`.
#[tokio::test]
async fn agent_session_stop_reason_error_classification_set_unchanged_overwrite_clear() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::from("ws-sr-cls");
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent_id = AgentId::from("agent-sr-cls");
    let mut session = sample_agent_session(&agent_id, &ws);
    session.stop_reason = None;
    session.stop_reason_timestamp = None;
    session.stop_reason_error_code = None;
    session.stop_reason_provider_id = None;
    store
        .insert_agent_session(&session)
        .await
        .expect("insert session");

    // Set classified error: both columns persist on full and summary reads.
    store
        .set_agent_session_status_with_error_classification(
            &ws,
            &agent_id,
            AgentStatus::Error,
            false,
            "t1",
            Some(Some("429 usage limit".to_string())),
            Some("quota-exceeded"),
            Some("codex"),
        )
        .await
        .expect("set classified error");
    let full = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("full read");
    let summary = store
        .get_agent_session_summary(&agent_id)
        .await
        .expect("summary read");
    for loaded in [&full, &*summary] {
        assert_eq!(loaded.stop_reason.as_deref(), Some("429 usage limit"));
        assert_eq!(loaded.stop_reason_timestamp.as_deref(), Some("t1"));
        assert_eq!(
            loaded.stop_reason_error_code.as_deref(),
            Some("quota-exceeded")
        );
        assert_eq!(loaded.stop_reason_provider_id.as_deref(), Some("codex"));
    }

    // Unrelated status update (stop_reason = None) leaves all four untouched.
    store
        .set_agent_session_status(&ws, &agent_id, AgentStatus::RuntimeIdle, false, "t2", None)
        .await
        .expect("unchanged status");
    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("after unchanged");
    assert_eq!(
        loaded.stop_reason_error_code.as_deref(),
        Some("quota-exceeded")
    );
    assert_eq!(loaded.stop_reason_provider_id.as_deref(), Some("codex"));

    // Overwriting stop_reason with an unclassified error clears classification.
    store
        .set_agent_session_status(
            &ws,
            &agent_id,
            AgentStatus::Error,
            false,
            "t3",
            Some(Some("boom".to_string())),
        )
        .await
        .expect("unclassified overwrite");
    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("after unclassified overwrite");
    assert_eq!(loaded.stop_reason.as_deref(), Some("boom"));
    assert_eq!(loaded.stop_reason_error_code, None);
    assert_eq!(loaded.stop_reason_provider_id, None);

    // Passing provider_id without error_code never orphans provider_id.
    store
        .set_agent_session_status_with_error_classification(
            &ws,
            &agent_id,
            AgentStatus::Error,
            false,
            "t4",
            Some(Some("boom".to_string())),
            None,
            Some("codex"),
        )
        .await
        .expect("no orphan provider");
    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("after orphan guard");
    assert_eq!(loaded.stop_reason_error_code, None);
    assert_eq!(loaded.stop_reason_provider_id, None);

    // Providerless classification keeps error_code and leaves provider_id None.
    store
        .set_agent_session_status_with_error_classification(
            &ws,
            &agent_id,
            AgentStatus::Error,
            false,
            "t5",
            Some(Some("429".to_string())),
            Some("quota-exceeded"),
            None,
        )
        .await
        .expect("providerless quota");
    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("after providerless quota");
    assert_eq!(
        loaded.stop_reason_error_code.as_deref(),
        Some("quota-exceeded")
    );
    assert_eq!(loaded.stop_reason_provider_id, None);

    // Clear via Some(None) clears all four columns.
    store
        .set_agent_session_status(
            &ws,
            &agent_id,
            AgentStatus::Pending,
            false,
            "t6",
            Some(None),
        )
        .await
        .expect("clear stop_reason");
    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("after clear");
    assert_eq!(loaded.stop_reason, None);
    assert_eq!(loaded.stop_reason_timestamp, None);
    assert_eq!(loaded.stop_reason_error_code, None);
    assert_eq!(loaded.stop_reason_provider_id, None);

    // update_agent_session round-trips both columns.
    let mut updated = loaded.clone();
    updated.stop_reason = Some("quota".to_string());
    updated.stop_reason_timestamp = Some("t7".to_string());
    updated.stop_reason_error_code = Some("quota-exceeded".to_string());
    updated.stop_reason_provider_id = Some("claude-code@work".to_string());
    store
        .update_agent_session(&ws, &updated)
        .await
        .expect("update_agent_session");
    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("after update_agent_session");
    assert_eq!(
        loaded.stop_reason_error_code.as_deref(),
        Some("quota-exceeded")
    );
    assert_eq!(
        loaded.stop_reason_provider_id.as_deref(),
        Some("claude-code@work")
    );
}

/// `append_agent_message_with_metadata` persists the opaque per-message
/// `messageMetadata` payload (PROTOCOL §5.5) verbatim on the row and
/// round-trips it on transcript reads; the plain `append_agent_message`
/// path continues to store `NULL` for messages without metadata.
#[tokio::test]
async fn agent_message_metadata_round_trip() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent_id = AgentId::from("agent-aaaaaaaa-1111-2222-3333-444444444444");
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws))
        .await
        .expect("insert session");

    let metadata = json!({ "source": "system", "tag": "restart" });
    let stored = store
        .append_agent_message_with_metadata(
            &agent_id,
            "user",
            &json!([{ "type": "text", "text": "hi" }]),
            Some(&metadata),
            "t0",
        )
        .await
        .expect("append with metadata");
    assert_eq!(stored.metadata.as_ref(), Some(&metadata));

    // Plain append leaves metadata as NULL.
    let plain = store
        .append_agent_message(
            &agent_id,
            "assistant",
            &json!([{ "type": "text", "text": "yo" }]),
            "t1",
        )
        .await
        .expect("append plain");
    assert!(
        plain.metadata.is_none(),
        "plain append persists NULL metadata"
    );

    // Both survive the read path in order.
    let messages = store
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].metadata.as_ref(), Some(&metadata));
    assert!(messages[1].metadata.is_none());

    // The metadata payload also round-trips through the get_agent_session_with_transcript
    // aggregate loader (transcript embedded on the session).
    let session = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    assert_eq!(session.messages.len(), 2);
    assert_eq!(session.messages[0].metadata.as_ref(), Some(&metadata));
    assert!(session.messages[1].metadata.is_none());
}

/// Attachment-registry rows round-trip (insert → get), an unknown id is
/// `NotFound`, and the optional `mime_type` persists as NULL when absent
/// (PROTOCOL §5.9).
#[tokio::test]
async fn attachment_registry_round_trip() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();

    let record = crate::AttachmentRecord {
        id: "0193e001-0000-7000-8000-000000000001".to_string(),
        workspace_id: ws.clone(),
        file_name: "report.pdf".to_string(),
        mime_type: Some("application/pdf".to_string()),
        size: 12345,
        uploaded_at: "2026-08-12T00:00:00Z".to_string(),
        stored_path: ".intent/attachments/report.pdf".to_string(),
    };
    store.insert_attachment(&record).await.expect("insert");
    let loaded = store.get_attachment(&record.id).await.expect("get");
    assert_eq!(loaded, record);

    // Absent mime_type stays None.
    let no_mime = crate::AttachmentRecord {
        id: "0193e001-0000-7000-8000-000000000002".to_string(),
        mime_type: None,
        ..record.clone()
    };
    store.insert_attachment(&no_mime).await.expect("insert 2");
    let loaded2 = store.get_attachment(&no_mime.id).await.expect("get 2");
    assert_eq!(loaded2.mime_type, None);

    // Unknown id → NotFound.
    let missing = store.get_attachment("no-such-id").await;
    assert!(
        matches!(missing, Err(intent_core::Error::NotFound(_))),
        "{missing:?}"
    );
}

/// Idempotency-key bindings (PROTOCOL §5.9 "Idempotent placement",
/// intent-hq/intent#4691): the keyed insert lands the `attachments` row and
/// the binding together; lookup is scoped per workspace (the same key in
/// another workspace is unknown); a second insert under a bound key is
/// rejected with nothing persisted; the binding survives a store reopen
/// (daemon restart); bindings at/before the retention cutoff read as
/// unknown and are removed by the sweep while the attachment row stays.
#[tokio::test]
async fn attachment_idempotency_key_binding_round_trip_isolation_expiry() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    let other_ws = WorkspaceId::new();

    let record = crate::AttachmentRecord {
        id: "0193e001-0000-7000-8000-000000000011".to_string(),
        workspace_id: ws.clone(),
        file_name: "report.pdf".to_string(),
        mime_type: Some("application/pdf".to_string()),
        size: 12345,
        uploaded_at: "2026-08-12T00:00:00Z".to_string(),
        stored_path: ".intent/attachments/report.pdf".to_string(),
    };
    // A cutoff before `uploaded_at` keeps the binding live.
    let cutoff = "2026-08-11T00:00:00Z";
    store
        .insert_attachment_with_idempotency_key(&record, "key-1", "fp-1", cutoff)
        .await
        .expect("keyed insert");
    let (binding, loaded) = store
        .get_attachment_by_idempotency_key(&ws, "key-1", cutoff)
        .await
        .expect("lookup")
        .expect("bound");
    assert_eq!(loaded, record);
    assert_eq!(
        binding,
        crate::AttachmentIdempotencyBinding {
            workspace_id: ws.clone(),
            key: "key-1".to_string(),
            attachment_id: record.id.clone(),
            fingerprint: "fp-1".to_string(),
            created_at: record.uploaded_at.clone(),
        }
    );
    // The attachment row itself is a normal registry row.
    assert_eq!(store.get_attachment(&record.id).await.expect("get"), record);

    // Cross-workspace isolation: the same key is unknown elsewhere.
    assert!(store
        .get_attachment_by_idempotency_key(&other_ws, "key-1", cutoff)
        .await
        .expect("lookup other ws")
        .is_none());
    // Unknown key → None.
    assert!(store
        .get_attachment_by_idempotency_key(&ws, "key-nope", cutoff)
        .await
        .expect("lookup unknown")
        .is_none());

    // A second keyed insert under the same (workspace, key) is rejected and
    // persists nothing — neither the binding nor the attachment row.
    let dup = crate::AttachmentRecord {
        id: "0193e001-0000-7000-8000-000000000012".to_string(),
        ..record.clone()
    };
    let res = store
        .insert_attachment_with_idempotency_key(&dup, "key-1", "fp-other", cutoff)
        .await;
    assert!(
        matches!(res, Err(intent_core::Error::InvalidParams(_))),
        "{res:?}"
    );
    assert!(matches!(
        store.get_attachment(&dup.id).await,
        Err(intent_core::Error::NotFound(_))
    ));
    // The same key in ANOTHER workspace binds independently.
    let elsewhere = crate::AttachmentRecord {
        id: "0193e001-0000-7000-8000-000000000013".to_string(),
        workspace_id: other_ws.clone(),
        ..record.clone()
    };
    store
        .insert_attachment_with_idempotency_key(&elsewhere, "key-1", "fp-1", cutoff)
        .await
        .expect("keyed insert other ws");

    // Restart durability: reopen the store and the binding is still there.
    drop(store);
    let store = Store::open(&tmp.path).await.expect("reopen store");
    let (_, reloaded) = store
        .get_attachment_by_idempotency_key(&ws, "key-1", cutoff)
        .await
        .expect("lookup after reopen")
        .expect("bound after reopen");
    assert_eq!(reloaded.id, record.id);

    // Expiry: at/after the cutoff the binding reads as unknown even before
    // the sweep; the sweep removes it (and only it — the row in the other
    // workspace was created at the same instant, so it goes too, but a
    // newer binding stays) while the attachment rows survive.
    let at_cutoff = record.uploaded_at.as_str();
    assert!(store
        .get_attachment_by_idempotency_key(&ws, "key-1", at_cutoff)
        .await
        .expect("lookup at cutoff")
        .is_none());
    let newer = crate::AttachmentRecord {
        id: "0193e001-0000-7000-8000-000000000014".to_string(),
        uploaded_at: "2026-08-13T00:00:00Z".to_string(),
        ..record.clone()
    };
    store
        .insert_attachment_with_idempotency_key(&newer, "key-2", "fp-2", cutoff)
        .await
        .expect("keyed insert newer");
    let removed = store
        .sweep_expired_attachment_idempotency_keys(at_cutoff)
        .await
        .expect("sweep");
    assert_eq!(removed, 2);
    assert!(store
        .get_attachment_by_idempotency_key(&ws, "key-1", cutoff)
        .await
        .expect("lookup swept")
        .is_none());
    assert!(store
        .get_attachment_by_idempotency_key(&ws, "key-2", cutoff)
        .await
        .expect("lookup newer")
        .is_some());
    assert_eq!(
        store
            .get_attachment(&record.id)
            .await
            .expect("row survives"),
        record
    );
    assert_eq!(
        store
            .sweep_expired_attachment_idempotency_keys(at_cutoff)
            .await
            .expect("sweep again"),
        0
    );
}

/// Regression (intentd#1841 review): a binding that crosses the retention
/// boundary between the sweep and the keyed insert — or that a failed sweep
/// left behind — is replaced by the keyed insert at the SAME cutoff instead
/// of tripping the primary key: the new row + binding land, the key resolves
/// to the new row, and the original attachment row is untouched. At a
/// cutoff that still judges the binding live, the insert stays rejected.
#[tokio::test]
async fn attachment_idempotency_key_insert_replaces_expired_binding_at_cutoff() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();

    let original = crate::AttachmentRecord {
        id: "0193e001-0000-7000-8000-000000000021".to_string(),
        workspace_id: ws.clone(),
        file_name: "report.pdf".to_string(),
        mime_type: Some("application/pdf".to_string()),
        size: 500,
        uploaded_at: "2026-08-12T00:00:00.500Z".to_string(),
        stored_path: ".intent/attachments/report.pdf".to_string(),
    };
    let live_cutoff = "2026-08-12T00:00:00.400Z";
    store
        .insert_attachment_with_idempotency_key(&original, "key-x", "fp-x", live_cutoff)
        .await
        .expect("keyed insert");
    // Sweep at the earlier cutoff: nothing removed (the binding is live).
    assert_eq!(
        store
            .sweep_expired_attachment_idempotency_keys(live_cutoff)
            .await
            .expect("sweep"),
        0
    );

    let replacement = crate::AttachmentRecord {
        id: "0193e001-0000-7000-8000-000000000022".to_string(),
        uploaded_at: "2026-08-19T00:00:01Z".to_string(),
        stored_path: ".intent/attachments/report-2.pdf".to_string(),
        ..original.clone()
    };
    // Still live at this cutoff → rejected, nothing persisted.
    let res = store
        .insert_attachment_with_idempotency_key(&replacement, "key-x", "fp-x", live_cutoff)
        .await;
    assert!(
        matches!(res, Err(intent_core::Error::InvalidParams(_))),
        "{res:?}"
    );
    assert!(matches!(
        store.get_attachment(&replacement.id).await,
        Err(intent_core::Error::NotFound(_))
    ));

    // The boundary crossed (lookup at this cutoff reads unknown): the keyed
    // insert replaces the expired binding in its own transaction.
    let expired_cutoff = "2026-08-12T00:00:00.600Z";
    assert!(store
        .get_attachment_by_idempotency_key(&ws, "key-x", expired_cutoff)
        .await
        .expect("lookup")
        .is_none());
    store
        .insert_attachment_with_idempotency_key(&replacement, "key-x", "fp-x", expired_cutoff)
        .await
        .expect("keyed insert replaces expired binding");
    let (binding, row) = store
        .get_attachment_by_idempotency_key(&ws, "key-x", expired_cutoff)
        .await
        .expect("lookup rebound")
        .expect("rebound");
    assert_eq!(row, replacement);
    assert_eq!(binding.attachment_id, replacement.id);
    assert_eq!(binding.created_at, replacement.uploaded_at);
    assert_eq!(
        store.get_attachment(&original.id).await.expect("original"),
        original
    );
}

/// The P3-1.2b persistence-gap fields round-trip through insert → get →
/// update → get: `completion_report(_timestamp)`, `delegation_depth`,
/// `initial_message`, the JSON `context_references` / `image_blocks`, and
/// `is_background` (G-A1/P3-1.2c).
#[tokio::test]
async fn agent_session_gap_fields_round_trip() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");

    let agent_id = AgentId::from("agent-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
    let mut session = sample_agent_session(&agent_id, &ws);
    session.delegation_depth = Some(2);
    session.initial_message = Some("kick off".to_string());
    session.context_references = Some(json!([{ "type": "file", "path": "src/a.rs" }]));
    session.image_blocks = Some(json!([{ "type": "image", "data": "abc" }]));
    session.file_blocks =
        Some(json!([{ "type": "file", "attachmentId": "att-1", "fileName": "r.pdf" }]));
    session.is_background = true;
    store
        .insert_agent_session(&session)
        .await
        .expect("insert session");

    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    assert_eq!(loaded.delegation_depth, Some(2));
    assert!(loaded.is_background, "is_background must round-trip");
    assert_eq!(loaded.initial_message.as_deref(), Some("kick off"));
    assert_eq!(
        loaded.context_references,
        Some(json!([{ "type": "file", "path": "src/a.rs" }]))
    );
    assert_eq!(
        loaded.image_blocks,
        Some(json!([{ "type": "image", "data": "abc" }]))
    );
    assert_eq!(
        loaded.file_blocks,
        Some(json!([{ "type": "file", "attachmentId": "att-1", "fileName": "r.pdf" }]))
    );
    assert_eq!(loaded.completion_report, None);

    // The report fields land via the update path.
    let mut updated = loaded.clone();
    updated.completion_report = Some("done".to_string());
    updated.completion_report_timestamp = Some("t9".to_string());
    store
        .update_agent_session(&ws, &updated)
        .await
        .expect("update");
    let reloaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("reload");
    assert_eq!(reloaded.completion_report.as_deref(), Some("done"));
    assert_eq!(reloaded.completion_report_timestamp.as_deref(), Some("t9"));
    // The spawn-time fields survive the update untouched.
    assert_eq!(reloaded.delegation_depth, Some(2));
    assert_eq!(reloaded.initial_message.as_deref(), Some("kick off"));
    assert!(reloaded.is_background, "is_background survives update");
}

/// Transient streaming flags are NEVER persisted (P3-1.2b; the daemon-side
/// mirror of the FE `performAtomicWrite` scrub): the `agent_session` schema
/// has no column for them, and the persisted session's wire form carries no
/// `isResponding` / `isStreaming` / `isProcessing` / `currentStreamId` keys —
/// those exist only on the runtime-overlaid `AgentLite` projection.
#[tokio::test]
async fn transient_streaming_flags_are_never_persisted() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");

    // Schema guard: no transient-flag column exists on agent_session.
    let cols: Vec<String> = sqlx::query("PRAGMA table_info(agent_session)")
        .fetch_all(store.read_pool())
        .await
        .expect("pragma")
        .iter()
        .map(|r| sqlx::Row::get::<String, _>(r, "name"))
        .collect();
    for forbidden in [
        "is_responding",
        "is_streaming",
        "is_processing",
        "current_stream_id",
    ] {
        assert!(
            !cols.iter().any(|c| c == forbidden),
            "agent_session must not have a `{forbidden}` column"
        );
    }

    // Wire guard: a persisted-and-reloaded session serializes without any
    // transient streaming keys.
    let agent_id = AgentId::from("agent-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws))
        .await
        .expect("insert session");
    let loaded = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    let v = serde_json::to_value(&loaded).expect("session json");
    let obj = v.as_object().expect("object");
    for forbidden in [
        "isResponding",
        "isStreaming",
        "isProcessing",
        "currentStreamId",
    ] {
        assert!(
            !obj.contains_key(forbidden),
            "persisted AgentSession must not carry `{forbidden}`"
        );
    }
}

#[tokio::test]
async fn agent_session_parent_agent_id_round_trips() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");

    // Default: no parent linkage persists as None.
    let orphan = AgentId::from("agent-11111111-2222-3333-4444-555555555555");
    store
        .insert_agent_session(&sample_agent_session(&orphan, &ws))
        .await
        .expect("insert orphan");
    assert_eq!(
        store
            .get_agent_session_with_transcript(&orphan)
            .await
            .expect("get")
            .parent_agent_id,
        None
    );

    // Inserted parent linkage round-trips on get and list.
    let parent = AgentId::from("agent-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
    let child = AgentId::from("agent-bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
    let mut session = sample_agent_session(&child, &ws);
    session.parent_agent_id = Some(parent.clone());
    store
        .insert_agent_session(&session)
        .await
        .expect("insert child");
    assert_eq!(
        store
            .get_agent_session_with_transcript(&child)
            .await
            .expect("get")
            .parent_agent_id,
        Some(parent.clone())
    );

    // Update clears the linkage back to None.
    let mut cleared = store
        .get_agent_session_with_transcript(&child)
        .await
        .expect("get");
    cleared.parent_agent_id = None;
    store
        .update_agent_session(&ws, &cleared)
        .await
        .expect("update");
    assert_eq!(
        store
            .get_agent_session_with_transcript(&child)
            .await
            .expect("get")
            .parent_agent_id,
        None
    );
}

#[tokio::test]
async fn agent_session_specialist_round_trips() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");

    // Default: no specialist persists as None.
    let plain = AgentId::from("agent-cccccccc-cccc-cccc-cccc-cccccccccccc");
    store
        .insert_agent_session(&sample_agent_session(&plain, &ws))
        .await
        .expect("insert plain");
    assert_eq!(
        store
            .get_agent_session_with_transcript(&plain)
            .await
            .expect("get")
            .specialist,
        None
    );

    // Inserted specialist round-trips on get and survives an update.
    let spec_agent = AgentId::from("agent-dddddddd-dddd-dddd-dddd-dddddddddddd");
    let mut session = sample_agent_session(&spec_agent, &ws);
    session.specialist = Some("implementor".to_string());
    store
        .insert_agent_session(&session)
        .await
        .expect("insert specialist");
    assert_eq!(
        store
            .get_agent_session_with_transcript(&spec_agent)
            .await
            .expect("get")
            .specialist,
        Some("implementor".to_string())
    );

    let mut updated = store
        .get_agent_session_with_transcript(&spec_agent)
        .await
        .expect("get");
    updated.name = "Renamed".to_string();
    store
        .update_agent_session(&ws, &updated)
        .await
        .expect("update");
    assert_eq!(
        store
            .get_agent_session_with_transcript(&spec_agent)
            .await
            .expect("get")
            .specialist,
        Some("implementor".to_string())
    );
}

#[tokio::test]
async fn agent_acp_session_id_is_write_once() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent_id = AgentId::new();
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws))
        .await
        .expect("insert session");

    // First write succeeds; re-setting the same value is idempotent.
    store
        .set_acp_session_id(&ws, &agent_id, "acp-1")
        .await
        .expect("first set");
    store
        .set_acp_session_id(&ws, &agent_id, "acp-1")
        .await
        .expect("idempotent set");
    // Changing it to a different value is rejected.
    assert!(store
        .set_acp_session_id(&ws, &agent_id, "acp-2")
        .await
        .is_err());

    // update_agent_session also refuses to overwrite a set acpSessionId.
    let mut s = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    s.acp_session_id = Some("acp-3".to_string());
    assert!(store.update_agent_session(&ws, &s).await.is_err());
}

#[tokio::test]
async fn replace_acp_session_id_is_no_clobber_cas() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent_id = AgentId::new();
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws))
        .await
        .expect("insert session");

    store
        .set_acp_session_id(&ws, &agent_id, "acp-1")
        .await
        .expect("first set");

    // CAS no-clobber: a stale expected-old does NOT overwrite the canonical id;
    // the stored value is returned for the caller to reuse.
    let kept = store
        .replace_acp_session_id(&ws, &agent_id, "wrong-old", "acp-2")
        .await
        .expect("cas returns canonical");
    assert_eq!(kept, "acp-1", "diverged expected-old reuses the stored id");
    let stored = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    assert_eq!(stored.acp_session_id.as_deref(), Some("acp-1"));

    // CAS swap: a matching expected-old replaces with the fresh id (the
    // resume-impossible fallback, where `set_acp_session_id` would reject).
    let swapped = store
        .replace_acp_session_id(&ws, &agent_id, "acp-1", "acp-2")
        .await
        .expect("cas swaps on match");
    assert_eq!(swapped, "acp-2");
    let stored = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    assert_eq!(stored.acp_session_id.as_deref(), Some("acp-2"));

    // A missing session surfaces NotFound rather than a silent no-op.
    assert!(store
        .replace_acp_session_id(&ws, &AgentId::new(), "acp-2", "acp-x")
        .await
        .is_err());
}

#[tokio::test]
async fn agent_provider_is_immutable_once_set() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent_id = AgentId::new();
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws))
        .await
        .expect("insert session");

    // Provider starts unset, so first set (via update) is allowed.
    let mut s = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    s.provider = Some("auggie".to_string());
    s.status = AgentStatus::Active;
    store
        .update_agent_session(&ws, &s)
        .await
        .expect("set provider");

    // Provider can still be changed before first real use (before acp_session_id is set).
    let mut s = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    s.provider = Some("opencode".to_string());
    store
        .update_agent_session(&ws, &s)
        .await
        .expect("change provider before first use");

    // Once acp_session_id is set (first real use), provider becomes immutable.
    store
        .set_acp_session_id(&ws, &agent_id, "acp-1")
        .await
        .expect("set acp session id");

    // Now changing the provider is rejected.
    let mut s = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    s.provider = Some("claude-code".to_string());
    assert!(store.update_agent_session(&ws, &s).await.is_err());
}

#[tokio::test]
async fn agent_provider_immutable_after_acp_session_even_from_none() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent_id = AgentId::new();
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws))
        .await
        .expect("insert session");

    // Provider starts None, and we set acp_session_id while provider is still None.
    store
        .set_acp_session_id(&ws, &agent_id, "acp-1")
        .await
        .expect("set acp session id");

    // Now trying to set provider from None→Some should be rejected.
    let mut s = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    assert_eq!(s.provider, None);
    s.provider = Some("auggie".to_string());
    assert!(store.update_agent_session(&ws, &s).await.is_err());
}

#[tokio::test]
async fn agent_provider_change_rejected_when_setting_acp_session_id() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent_id = AgentId::new();
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws))
        .await
        .expect("insert session");

    // Set provider first
    let mut s = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    s.provider = Some("auggie".to_string());
    store
        .update_agent_session(&ws, &s)
        .await
        .expect("set provider");

    // Trying to change provider in the same update that sets acp_session_id should be rejected.
    let mut s = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    s.provider = Some("opencode".to_string());
    s.acp_session_id = Some("acp-1".to_string());
    assert!(store.update_agent_session(&ws, &s).await.is_err());
}

#[tokio::test]
async fn client_upsert_sets_first_seen_once_and_touches_last_seen() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let id = ClientId::from_string("cli-abc");

    let host = ClientHostInfo {
        hostname: Some("mbp.local".to_string()),
        pretty_hostname: Some("Clement's MacBook Pro".to_string()),
        device_kind: Some("laptop".to_string()),
    };
    store
        .upsert_client(
            &id,
            Some("Laptop"),
            Some(&json!({ "forward": true })),
            &host,
        )
        .await
        .expect("insert client");
    let first = store.get_client(&id).await.expect("get").expect("present");
    assert_eq!(first.name, Some("Laptop".to_string()));
    assert_eq!(first.capabilities, json!({ "forward": true }));
    assert_eq!(first.host, host, "host identification round-trips");
    assert!(
        first.last_hello_at.is_some(),
        "a hello stamps last_hello_at"
    );

    // Re-hello updates name/capabilities/host and touches last_seen;
    // first_seen stays. A hello that omits the host triple clears it.
    store
        .upsert_client(
            &id,
            Some("Desktop"),
            Some(&json!({ "forward": false })),
            &ClientHostInfo::default(),
        )
        .await
        .expect("re-upsert");
    let again = store.get_client(&id).await.expect("get").expect("present");
    assert_eq!(again.name, Some("Desktop".to_string()));
    assert_eq!(again.capabilities, json!({ "forward": false }));
    assert_eq!(again.host, ClientHostInfo::default());
    assert_eq!(
        again.first_seen, first.first_seen,
        "first_seen is preserved"
    );
    assert!(store
        .get_client(&ClientId::from_string("missing"))
        .await
        .unwrap()
        .is_none());

    // A draft-only placeholder exists but never hello'd; ensuring an
    // already-hello'd id is a no-op that keeps its identity and hello stamp.
    let anon = ClientId::from_string("anon-draft");
    store.ensure_client(&anon).await.expect("ensure");
    let placeholder = store.get_client(&anon).await.unwrap().expect("present");
    assert_eq!(placeholder.name, None);
    assert_eq!(placeholder.capabilities, json!({}));
    assert_eq!(placeholder.last_hello_at, None, "no hello recorded");
    store.ensure_client(&id).await.expect("ensure existing");
    let kept = store.get_client(&id).await.unwrap().expect("present");
    assert_eq!(kept, again, "ensure never clobbers a hello'd row");

    // The 0117 upgrade backfill uses `name` as the hello-provenance proxy: a
    // pre-upgrade *named* row (shaped here by nulling the stamp on a hello'd
    // row) is stamped from `last_seen`; a pre-upgrade *nameless* row (the
    // placeholder above) stays unstamped; an already-stamped row is left
    // alone. Re-run just the backfill statement — the ALTERs in the same
    // file cannot run twice.
    let legacy = ClientId::from_string("legacy-named");
    store
        .upsert_client(
            &legacy,
            Some("Old Laptop"),
            None,
            &ClientHostInfo::default(),
        )
        .await
        .expect("insert legacy");
    sqlx::query("UPDATE client SET last_hello_at = NULL WHERE id = ?")
        .bind(legacy.as_str())
        .execute(store.write_pool())
        .await
        .expect("shape pre-upgrade row");
    assert_eq!(
        store
            .get_client(&legacy)
            .await
            .unwrap()
            .unwrap()
            .last_hello_at,
        None
    );
    let backfill = include_str!("../migrations/0117_client_host_identity.sql")
        .lines()
        .find(|l| l.starts_with("UPDATE client SET last_hello_at"))
        .expect("0117 backfill statement");
    sqlx::raw_sql(backfill)
        .execute(store.write_pool())
        .await
        .expect("re-run backfill");
    let legacy_row = store.get_client(&legacy).await.unwrap().expect("present");
    assert_eq!(
        legacy_row.last_hello_at,
        Some(legacy_row.last_seen.clone()),
        "a pre-upgrade named row counts as hello'd at its last touch"
    );
    let placeholder = store.get_client(&anon).await.unwrap().expect("present");
    assert_eq!(
        placeholder.last_hello_at, None,
        "a pre-upgrade nameless row fails closed"
    );
    let kept = store.get_client(&id).await.unwrap().expect("present");
    assert_eq!(kept, again, "an already-stamped row keeps its own stamp");
}

/// A `SqliteEventTx` dropped mid-transaction (its caller's future was
/// cancelled) must not hand the sole write connection back with the
/// transaction open: its append is gone, nothing was handed off, and the
/// next writer commits normally.
#[tokio::test]
async fn an_unfinished_event_tx_rolls_back_and_frees_the_write_connection() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "Pinned", false))
        .await
        .expect("insert");
    let event = |pin: &str| crate::NewEvent {
        workspace_id: ws_id.clone(),
        timestamp: "2026-11-27T00:00:00Z".into(),
        event_type: "workspace:updated".into(),
        actor: intent_core::EventActor::default(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: serde_json::json!({ "pin": pin }),
    };

    let mut tx = crate::event_repo::SqliteEventTx::begin(store.sqlite())
        .await
        .expect("begin");
    tx.append_event(&event("dropped")).await.expect("append");
    drop(tx);

    let (_, seq) = store
        .set_workspace_browser_client_with_event(
            &ws_id,
            Some(&ClientId::from_string("desktop-a")),
            &event("kept"),
            std::sync::Arc::new(crate::NoHandOff),
        )
        .await
        .expect("the next writer gets a clean write connection");
    let logged: Vec<_> = store
        .events_after(0, -1)
        .await
        .unwrap()
        .into_iter()
        .map(|(e, s)| (e.data["pin"].clone(), s))
        .collect();
    assert_eq!(logged, vec![(serde_json::json!("kept"), seq)]);
}

/// Records every hand-off of an event transaction.
#[derive(Default)]
struct HandOffs(std::sync::Mutex<Vec<Vec<crate::EventSeq>>>);

impl crate::CommittedEvents for HandOffs {
    fn committed(&self, events: &[(intent_core::Event, crate::EventLink)]) {
        self.0
            .lock()
            .unwrap()
            .push(events.iter().map(|(_, link)| link.seq).collect());
    }
}

fn tx_event(ws: &WorkspaceId, pin: &str) -> crate::NewEvent {
    crate::NewEvent {
        workspace_id: ws.clone(),
        timestamp: "2026-11-27T00:00:00Z".into(),
        event_type: "workspace:updated".into(),
        actor: intent_core::EventActor::default(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: serde_json::json!({ "pin": pin }),
    }
}

/// An event transaction cancelled right after `BEGIN` succeeded (its
/// caller's future dropped there) closes its write connection: the next
/// writer gets a clean one and commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_tx_cancelled_after_begin_frees_the_write_connection() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "Pinned", false))
        .await
        .expect("insert");
    let pause = intentd_test_support::PausePoint::new("after BEGIN");
    let mut caller = tokio::spawn({
        let (store, pause) = (store.clone(), pause.clone());
        async move {
            let pauses = crate::event_repo::TxPauses {
                after_begin: Some(pause),
                ..Default::default()
            };
            crate::event_repo::SqliteEventTx::begin_paused(store.sqlite(), pauses)
                .await
                .map(drop)
        }
    });
    assert!(pause.reached(&mut caller).await.is_none());
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());

    store
        .set_workspace_browser_client_with_event(
            &ws_id,
            Some(&ClientId::from_string("desktop-a")),
            &tx_event(&ws_id, "kept"),
            std::sync::Arc::new(crate::NoHandOff),
        )
        .await
        .expect("the next writer gets a clean write connection");
    assert_eq!(
        store.workspace_browser_client(&ws_id).await.unwrap(),
        Some(ClientId::from_string("desktop-a"))
    );
}

/// A caller cancelled once its COMMIT is under way does not lose the
/// hand-off: the commit task finishes the commit and hands the event off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_tx_cancelled_at_commit_still_hands_off() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws_id, "Pinned", false))
        .await
        .expect("insert");
    let pause = intentd_test_support::PausePoint::new("after COMMIT");
    let hand_offs = std::sync::Arc::new(HandOffs::default());
    let mut caller = tokio::spawn({
        let (store, pause, hand_offs, ws_id) = (
            store.clone(),
            pause.clone(),
            hand_offs.clone(),
            ws_id.clone(),
        );
        async move {
            let pauses = crate::event_repo::TxPauses {
                after_commit: Some(pause),
                ..Default::default()
            };
            let mut tx = crate::event_repo::SqliteEventTx::begin_paused(store.sqlite(), pauses)
                .await
                .expect("begin");
            tx.append_event(&tx_event(&ws_id, "committed"))
                .await
                .expect("append");
            tx.finish(Ok(()), hand_offs).await.map(drop)
        }
    });
    assert!(pause.reached(&mut caller).await.is_none());
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    assert!(hand_offs.0.lock().unwrap().is_empty());
    pause.release();

    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        async {
            while hand_offs.0.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        },
    )
    .await
    .expect("the commit task hands the event off");
    let logged = store.events_after(0, -1).await.unwrap();
    assert_eq!(logged.len(), 1);
    assert_eq!(*hand_offs.0.lock().unwrap(), vec![vec![logged[0].1]]);
}

/// REV-2 per-workspace browser-client pin: NULL (unpinned) by default, a
/// scoped set/clear round-trips, the column rides `Workspace` reads, and an
/// unknown workspace is `NotFound`. The scoped setter is the column's only
/// writer after insert: a full-row `update_workspace` from a snapshot read
/// before the pin must not revert it.
#[tokio::test]
async fn workspace_browser_client_pin_round_trip() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    let ws = sample_workspace(&ws_id, "Pinned", false);
    store.insert_workspace(&ws).await.expect("insert");

    assert_eq!(store.workspace_browser_client(&ws_id).await.unwrap(), None);
    let stale = store.get_workspace(&ws_id).await.unwrap();
    assert_eq!(stale.browser_client_id, None);

    let desktop = ClientId::from_string("desktop-b");
    store
        .set_workspace_browser_client(&ws_id, Some(&desktop))
        .await
        .expect("pin");
    assert_eq!(
        store.workspace_browser_client(&ws_id).await.unwrap(),
        Some(desktop.clone())
    );
    let loaded = store.get_workspace(&ws_id).await.unwrap();
    assert_eq!(loaded.browser_client_id, Some(desktop.clone()));
    let json = serde_json::to_value(&loaded).unwrap();
    assert_eq!(json["browserClientId"], "desktop-b");

    // A general update from a snapshot taken before the pin (a concurrent
    // `workspace.update` that read early and committed late) leaves the
    // pin alone; so does one from a fresh snapshot.
    store.update_workspace(&stale).await.expect("stale update");
    assert_eq!(
        store.workspace_browser_client(&ws_id).await.unwrap(),
        Some(desktop.clone()),
        "full-row update must not revert the scoped pin"
    );
    store.update_workspace(&loaded).await.expect("update");
    assert_eq!(
        store.workspace_browser_client(&ws_id).await.unwrap(),
        Some(desktop)
    );

    store
        .set_workspace_browser_client(&ws_id, None)
        .await
        .expect("clear");
    assert_eq!(store.workspace_browser_client(&ws_id).await.unwrap(), None);
    let json = serde_json::to_value(store.get_workspace(&ws_id).await.unwrap()).unwrap();
    assert!(
        json.get("browserClientId").is_none(),
        "unpinned workspaces omit browserClientId: {json}"
    );

    let missing = WorkspaceId::new();
    assert!(matches!(
        store.workspace_browser_client(&missing).await,
        Err(Error::NotFound(_))
    ));
    assert!(matches!(
        store.set_workspace_browser_client(&missing, None).await,
        Err(Error::NotFound(_))
    ));
}

#[tokio::test]
async fn draft_round_trip_upsert_get_delete() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let client = ClientId::from_string("cli-1");
    store
        .upsert_client(&client, None, None, &ClientHostInfo::default())
        .await
        .expect("client");
    let agent = AgentId::from_string("agent-1");

    assert!(store
        .get_draft(&ws, &agent, &client)
        .await
        .unwrap()
        .is_none());
    store
        .upsert_draft(&ws, &agent, &client, "hello", None)
        .await
        .expect("set");
    let got = store
        .get_draft(&ws, &agent, &client)
        .await
        .unwrap()
        .expect("present");
    assert_eq!(got.text, "hello");
    assert_eq!(
        got.attachments, None,
        "a text-only draft has no attachments"
    );

    // Upsert overwrites text and attachments in place.
    let attachments = json!([{ "type": "image", "imageData": "aGk=" }]);
    store
        .upsert_draft(&ws, &agent, &client, "world", Some(&attachments))
        .await
        .expect("set2");
    let got = store
        .get_draft(&ws, &agent, &client)
        .await
        .unwrap()
        .expect("present");
    assert_eq!(got.text, "world");
    assert_eq!(
        got.attachments,
        Some(attachments),
        "attachments round-trip verbatim"
    );

    // An upsert without attachments drops the stored ones.
    store
        .upsert_draft(&ws, &agent, &client, "world", None)
        .await
        .expect("set3");
    assert_eq!(
        store
            .get_draft(&ws, &agent, &client)
            .await
            .unwrap()
            .unwrap()
            .attachments,
        None
    );

    assert!(
        store.delete_draft(&ws, &agent, &client).await.unwrap(),
        "row removed"
    );
    assert!(
        !store.delete_draft(&ws, &agent, &client).await.unwrap(),
        "idempotent no-op"
    );
    assert!(store
        .get_draft(&ws, &agent, &client)
        .await
        .unwrap()
        .is_none());
}

/// Regression (PROTOCOL §5.16 "Opaque keys & reserved sentinels"): draft keys
/// are opaque — the daemon never validates `workspace_id` against live
/// workspaces, so a `drafts.set` under the FE's `__new-workspace__` /
/// `__initializer__` sentinel pair (no workspace row exists yet) must succeed
/// and round-trip.
#[tokio::test]
async fn draft_round_trip_for_workspace_id_without_row() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let client = ClientId::from_string("cli-1");
    store
        .upsert_client(&client, None, None, &ClientHostInfo::default())
        .await
        .expect("client");
    let ws = WorkspaceId::from("__new-workspace__");
    let agent = AgentId::from_string("__initializer__");

    store
        .upsert_draft(&ws, &agent, &client, "pre-create draft", None)
        .await
        .expect("drafts.set succeeds for a workspaceId with no workspace row");
    let got = store
        .get_draft(&ws, &agent, &client)
        .await
        .unwrap()
        .expect("present");
    assert_eq!(got.text, "pre-create draft");

    assert!(
        store.delete_draft(&ws, &agent, &client).await.unwrap(),
        "clear removes the sentinel draft"
    );
    assert!(store
        .get_draft(&ws, &agent, &client)
        .await
        .unwrap()
        .is_none());
}

/// The 0050 rebuild (drop the draft→workspace FK) upgrades the pre-0050
/// schema in place without losing rows — text, attachments, and the
/// NULL-attachments shape all survive the create-new → copy → drop → rename
/// cycle, and the workspace FK is actually gone afterwards. The embedded
/// migrator has already run against an empty DB by the time we can insert
/// rows, so the old 0007+0048 table shape (workspace FK included) is rebuilt
/// by hand before replaying the migration SQL.
#[tokio::test]
async fn draft_fk_drop_migration_preserves_existing_rows() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let client = ClientId::from_string("cli-1");
    store
        .upsert_client(&client, None, None, &ClientHostInfo::default())
        .await
        .unwrap();

    // Restore the pre-0050 shape: 0007 columns + workspace FK, with the 0048
    // `attachments` column appended.
    sqlx::raw_sql(
        "DROP TABLE draft;
         CREATE TABLE draft (
           workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
           agent_id     TEXT NOT NULL,
           client_id    TEXT NOT NULL REFERENCES client(id) ON DELETE CASCADE,
           text         TEXT NOT NULL,
           updated_at   TEXT NOT NULL,
           attachments  TEXT,
           PRIMARY KEY (workspace_id, agent_id, client_id)
         );
         CREATE INDEX idx_draft_client ON draft(client_id);",
    )
    .execute(store.write_pool())
    .await
    .expect("rebuild pre-0050 shape");

    let agent = AgentId::from_string("agent-1");
    let attachments = json!([{ "type": "image", "imageData": "aGk=" }]);
    store
        .upsert_draft(&ws, &agent, &client, "keep me", Some(&attachments))
        .await
        .unwrap();
    let plain_agent = AgentId::from_string("agent-2");
    store
        .upsert_draft(&ws, &plain_agent, &client, "no attachments", None)
        .await
        .unwrap();
    let sentinel_ws = WorkspaceId::from("__new-workspace__");
    let sentinel_agent = AgentId::from_string("__initializer__");
    store
        .upsert_draft(&sentinel_ws, &sentinel_agent, &client, "rejected", None)
        .await
        .expect_err("pre-0050 FK rejects the sentinel workspaceId");

    sqlx::raw_sql(include_str!(
        "../migrations/0050_draft_drop_workspace_fk.sql"
    ))
    .execute(store.write_pool())
    .await
    .expect("run rebuild against the old shape");

    // The FK is really gone: the sentinel write now succeeds.
    store
        .upsert_draft(&sentinel_ws, &sentinel_agent, &client, "accepted", None)
        .await
        .expect("post-0050 sentinel write succeeds");

    let got = store
        .get_draft(&ws, &agent, &client)
        .await
        .unwrap()
        .expect("row survives the rebuild");
    assert_eq!(got.text, "keep me");
    assert_eq!(got.attachments, Some(attachments));
    let got = store
        .get_draft(&ws, &plain_agent, &client)
        .await
        .unwrap()
        .expect("attachment-less row survives too");
    assert_eq!(got.text, "no attachments");
    assert_eq!(got.attachments, None);
}

#[tokio::test]
async fn drafts_are_isolated_by_client_and_removed_on_workspace_delete() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent = AgentId::from_string("agent-1");
    let a = ClientId::from_string("cli-a");
    let b = ClientId::from_string("cli-b");
    let no_host = ClientHostInfo::default();
    store.upsert_client(&a, None, None, &no_host).await.unwrap();
    store.upsert_client(&b, None, None, &no_host).await.unwrap();

    store
        .upsert_draft(&ws, &agent, &a, "from-a", None)
        .await
        .unwrap();
    store
        .upsert_draft(&ws, &agent, &b, "from-b", None)
        .await
        .unwrap();
    assert_eq!(
        store
            .get_draft(&ws, &agent, &a)
            .await
            .unwrap()
            .unwrap()
            .text,
        "from-a"
    );
    assert_eq!(
        store
            .get_draft(&ws, &agent, &b)
            .await
            .unwrap()
            .unwrap()
            .text,
        "from-b"
    );

    store.delete_workspace(&ws).await.expect("delete ws");
    assert!(
        store.get_draft(&ws, &agent, &a).await.unwrap().is_none(),
        "delete_workspace removes the workspace's drafts"
    );
    assert!(
        store.get_draft(&ws, &agent, &b).await.unwrap().is_none(),
        "delete_workspace removes drafts for every client"
    );
}

#[tokio::test]
async fn known_repo_upsert_idempotent_on_path() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    store
        .upsert_known_repo("/src/a", "a", Some("owner-a"))
        .await
        .expect("insert");
    // Re-upserting the same path must not create a duplicate row.
    store
        .upsert_known_repo("/src/a", "a", Some("owner-a"))
        .await
        .expect("upsert");
    let repos = store.list_known_repos().await.expect("list");
    assert_eq!(repos.len(), 1, "path is unique");
    let added_at = repos[0].added_at.clone();

    // Conflict updates name/owner when provided and keeps the original addedAt.
    store
        .upsert_known_repo("/src/a", "a-renamed", Some("owner-b"))
        .await
        .expect("update");
    let repos = store.list_known_repos().await.expect("list");
    assert_eq!(repos.len(), 1);
    assert_eq!(repos[0].name, "a-renamed");
    assert_eq!(repos[0].owner.as_deref(), Some("owner-b"));
    assert_eq!(repos[0].added_at, added_at, "addedAt is preserved");

    // An absent owner preserves the existing one (TS `?? existing`).
    store
        .upsert_known_repo("/src/a", "a-renamed", None)
        .await
        .expect("update no owner");
    let repos = store.list_known_repos().await.expect("list");
    assert_eq!(repos[0].owner.as_deref(), Some("owner-b"));
}

#[tokio::test]
async fn known_repo_list_orders_by_last_used_desc() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    // Insert three repos; each upsert stamps last_used_at = now, so the most
    // recently upserted sorts first. Small sleeps keep the ISO timestamps
    // strictly ordered regardless of clock resolution.
    let gap = std::time::Duration::from_millis(5);
    store.upsert_known_repo("/src/a", "a", None).await.unwrap();
    tokio::time::sleep(gap).await;
    store.upsert_known_repo("/src/b", "b", None).await.unwrap();
    tokio::time::sleep(gap).await;
    store.upsert_known_repo("/src/c", "c", None).await.unwrap();
    tokio::time::sleep(gap).await;
    // Bump /src/a so it becomes the most-recently-used.
    store.upsert_known_repo("/src/a", "a", None).await.unwrap();

    let repos = store.list_known_repos().await.expect("list");
    let paths: Vec<&str> = repos.iter().map(|r| r.path.as_str()).collect();
    assert_eq!(paths, vec!["/src/a", "/src/c", "/src/b"]);
}

#[tokio::test]
async fn known_repo_remove_deletes_by_path_and_tolerates_missing() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    store.upsert_known_repo("/src/a", "a", None).await.unwrap();
    store.upsert_known_repo("/src/b", "b", None).await.unwrap();

    // Removing a registered path deletes exactly that row.
    let removed = store.remove_known_repo("/src/a").await.expect("remove");
    assert!(removed, "existing path reports removed=true");
    let repos = store.list_known_repos().await.expect("list");
    let paths: Vec<&str> = repos.iter().map(|r| r.path.as_str()).collect();
    assert_eq!(paths, vec!["/src/b"], "only the targeted repo is deleted");

    // Removing an unregistered path is a no-op, not an error.
    let removed = store.remove_known_repo("/src/a").await.expect("remove");
    assert!(!removed, "missing path reports removed=false");
    assert_eq!(store.list_known_repos().await.expect("list").len(), 1);
}

#[tokio::test]
async fn script_upsert_list_remove_round_trip() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let mut env = std::collections::BTreeMap::new();
    env.insert("PORT".to_string(), "3000".to_string());
    let script = intent_core::Script {
        purpose: intent_core::ScriptPurpose::Saved,
        archived_at: None,
        last_run: None,
        id: "s-1".to_string(),
        workspace_id: "ws-1".to_string(),
        name: "dev server".to_string(),
        command: "npm run dev".to_string(),
        cwd: Some("web".to_string()),
        env: Some(env),
        mode: intent_core::ScriptMode::Service,
        category: Some("dev".to_string()),
        source: "user".to_string(),
        auto_start: Some(true),
        created_at: now_iso(),
        updated_at: None,
        remote_author: None,
        health_url: None,
        ready_pattern: None,
    };
    store.upsert_script(&script).await.expect("insert");

    // Every field round-trips, including the JSON env map and optionals.
    let listed = store.list_all_scripts().await.expect("list");
    assert_eq!(listed, vec![script.clone()]);

    // Upsert on the same id replaces the row (no duplicate).
    let mut renamed = script.clone();
    renamed.name = "dev server 2".to_string();
    renamed.updated_at = Some(now_iso());
    store.upsert_script(&renamed).await.expect("replace");
    let listed = store.list_all_scripts().await.expect("list");
    assert_eq!(listed, vec![renamed]);

    // Sparse optionals persist as NULL and read back as None.
    let sparse = intent_core::Script {
        purpose: intent_core::ScriptPurpose::Saved,
        archived_at: None,
        last_run: None,
        id: "s-2".to_string(),
        workspace_id: "ws-2".to_string(),
        name: "build".to_string(),
        command: "make".to_string(),
        cwd: None,
        env: None,
        mode: intent_core::ScriptMode::Command,
        category: None,
        source: "user".to_string(),
        auto_start: None,
        created_at: now_iso(),
        updated_at: None,
        remote_author: None,
        health_url: None,
        ready_pattern: None,
    };
    store.upsert_script(&sparse).await.expect("insert sparse");
    let listed = store.list_all_scripts().await.expect("list");
    assert_eq!(listed.len(), 2);
    assert!(listed.contains(&sparse));

    // Remove deletes exactly the targeted row; a missing id is not an error.
    assert!(store.remove_script("s-1").await.expect("remove"));
    assert!(!store.remove_script("s-1").await.expect("remove again"));
    let listed = store.list_all_scripts().await.expect("list");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, "s-2");
}

#[tokio::test]
async fn script_remote_author_round_trips_and_reaches_summaries() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let remote_author = intent_core::ScriptRemoteAuthor {
        node_id: "mac-studio".to_string(),
        agent_id: intent_core::AgentId::from("agent-r1"),
    };
    let script = intent_core::Script {
        purpose: intent_core::ScriptPurpose::Saved,
        archived_at: None,
        last_run: None,
        id: "s-remote".to_string(),
        workspace_id: "ws-1".to_string(),
        name: "test".to_string(),
        command: "cargo test".to_string(),
        cwd: None,
        env: None,
        mode: intent_core::ScriptMode::Command,
        category: None,
        source: "agent".to_string(),
        auto_start: None,
        created_at: now_iso(),
        updated_at: None,
        remote_author: Some(remote_author.clone()),
        health_url: None,
        ready_pattern: None,
    };
    store.upsert_script(&script).await.expect("insert");
    store
        .upsert_scripts(&[intent_core::Script {
            id: "s-local".to_string(),
            remote_author: None,
            health_url: None,
            ready_pattern: None,
            ..script.clone()
        }])
        .await
        .expect("bulk insert");
    let ws = WorkspaceId::from("ws-1");
    let got = store
        .get_script_in_workspace(&ws, "s-remote")
        .await
        .expect("get")
        .expect("present");
    assert_eq!(got.remote_author, Some(remote_author));
    assert_eq!(
        serde_json::to_value(&got).unwrap()["remoteAuthor"],
        serde_json::json!({ "nodeId": "mac-studio", "agentId": "agent-r1" })
    );
    let local = store
        .get_script_in_workspace(&ws, "s-local")
        .await
        .expect("get")
        .expect("present");
    assert_eq!(local.remote_author, None);
    assert!(serde_json::to_value(&local)
        .unwrap()
        .get("remoteAuthor")
        .is_none());
}

#[tokio::test]
async fn script_bulk_upsert_round_trip_replace_and_chunking() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    // An empty slice is a no-op, not an error.
    store.upsert_scripts(&[]).await.expect("empty upsert");
    assert!(store.list_all_scripts().await.expect("list").is_empty());

    // 2100 scripts cross the 2048-rows-per-statement chunk boundary; every
    // field round-trips, including the JSON env map and sparse optionals.
    let mut env = std::collections::BTreeMap::new();
    env.insert("PORT".to_string(), "3000".to_string());
    let scripts: Vec<intent_core::Script> = (0..2100)
        .map(|i| intent_core::Script {
            purpose: intent_core::ScriptPurpose::Saved,
            archived_at: None,
            last_run: None,
            id: format!("s-{i}"),
            workspace_id: "ws-1".to_string(),
            name: format!("script {i}"),
            command: format!("echo {i}"),
            cwd: (i % 2 == 0).then(|| "web".to_string()),
            env: (i % 2 == 0).then(|| env.clone()),
            mode: intent_core::ScriptMode::Command,
            category: (i % 2 == 0).then(|| "dev".to_string()),
            source: "user".to_string(),
            auto_start: (i % 2 == 0).then_some(true),
            created_at: now_iso(),
            updated_at: None,
            remote_author: None,
            health_url: None,
            ready_pattern: None,
        })
        .collect();
    store.upsert_scripts(&scripts).await.expect("bulk insert");
    let listed = store.list_all_scripts().await.expect("list");
    assert_eq!(listed.len(), 2100);
    for script in &scripts {
        assert!(listed.contains(script), "missing {}", script.id);
    }

    // Bulk upsert on existing ids replaces the rows (no duplicates).
    let mut renamed = scripts.clone();
    for script in &mut renamed {
        script.name = format!("{} v2", script.name);
    }
    store.upsert_scripts(&renamed).await.expect("bulk replace");
    let listed = store.list_all_scripts().await.expect("list");
    assert_eq!(listed.len(), 2100);
    for script in &renamed {
        assert!(listed.contains(script), "missing replaced {}", script.id);
    }
}

#[tokio::test]
async fn script_was_running_marker_set_clear_and_reset_semantics() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    let script = |ws: &str, id: &str| intent_core::Script {
        purpose: intent_core::ScriptPurpose::Saved,
        archived_at: None,
        last_run: None,
        id: id.to_string(),
        workspace_id: ws.to_string(),
        name: "dev".to_string(),
        command: "npm run dev".to_string(),
        cwd: None,
        env: None,
        mode: intent_core::ScriptMode::Service,
        category: None,
        source: "user".to_string(),
        auto_start: None,
        created_at: now_iso(),
        updated_at: None,
        remote_author: None,
        health_url: None,
        ready_pattern: None,
    };
    store
        .upsert_script(&script("ws-1", "s-1"))
        .await
        .expect("insert");
    store
        .upsert_script(&script("ws-1", "s-2"))
        .await
        .expect("insert");

    // Fresh rows carry no marker.
    assert!(store
        .list_was_running_script_ids()
        .await
        .expect("list")
        .is_empty());

    // Set is scoped to the targeted (workspace, id) and survives repeated
    // reads.
    store
        .set_script_was_running("ws-1", "s-1", true)
        .await
        .expect("set");
    assert_eq!(
        store.list_was_running_script_ids().await.expect("list"),
        vec![("ws-1".to_string(), "s-1".to_string())]
    );
    assert_eq!(
        store.list_was_running_script_ids().await.expect("list"),
        vec![("ws-1".to_string(), "s-1".to_string())],
        "marker persists until explicitly cleared"
    );

    // A write against the same id in a different workspace must not touch
    // the row owned by ws-1 (the runtime registry permits the same
    // client-supplied id in separate workspaces).
    store
        .set_script_was_running("ws-2", "s-1", false)
        .await
        .expect("cross-workspace no-op");
    assert_eq!(
        store.list_was_running_script_ids().await.expect("list"),
        vec![("ws-1".to_string(), "s-1".to_string())],
        "cross-workspace write is a no-op"
    );

    // An upsert (INSERT OR REPLACE) resets the marker — a replaced
    // definition starts a fresh runtime life.
    store
        .upsert_script(&script("ws-1", "s-1"))
        .await
        .expect("replace");
    assert!(store
        .list_was_running_script_ids()
        .await
        .expect("list")
        .is_empty());

    // Clear is durable; an unknown id is a no-op, not an error.
    store
        .set_script_was_running("ws-1", "s-2", true)
        .await
        .expect("set");
    store
        .set_script_was_running("ws-1", "s-2", false)
        .await
        .expect("clear");
    store
        .set_script_was_running("ws-1", "missing", true)
        .await
        .expect("unknown id no-op");
    assert!(store
        .list_was_running_script_ids()
        .await
        .expect("list")
        .is_empty());

    // Remove deletes the row (marker gone with it).
    store
        .set_script_was_running("ws-1", "s-2", true)
        .await
        .expect("set");
    assert!(store.remove_script("s-2").await.expect("remove"));
    assert!(store
        .list_was_running_script_ids()
        .await
        .expect("list")
        .is_empty());
}

/// `delete_idempotent` drops only the named key, so a later put under it
/// records afresh; deleting a missing key is a no-op.
#[tokio::test]
async fn idempotency_delete_drops_only_the_named_key() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    for (ws, key) in [("ws-1", "k1"), ("ws-1", "k2"), ("ws-2", "k1")] {
        store
            .put_idempotent(ws, key, "agent.handOff", "{}")
            .await
            .unwrap();
    }
    store.delete_idempotent("ws-1", "k1").await.unwrap();
    assert!(store.get_idempotent("ws-1", "k1").await.unwrap().is_none());
    assert!(store.get_idempotent("ws-1", "k2").await.unwrap().is_some());
    assert!(store.get_idempotent("ws-2", "k1").await.unwrap().is_some());
    store.delete_idempotent("ws-1", "k1").await.unwrap();
    assert!(store
        .put_idempotent("ws-1", "k1", "agent.handOff", "{\"again\":1}")
        .await
        .unwrap());
}

#[tokio::test]
async fn idempotency_get_put_round_trips_and_dedupes() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    assert!(
        store.get_idempotent("ws-1", "k1").await.unwrap().is_none(),
        "missing key reads as None"
    );
    let inserted = store
        .put_idempotent("ws-1", "k1", "note.create", "{\"id\":\"n1\"}")
        .await
        .unwrap();
    assert!(inserted, "first put inserts the row");
    assert_eq!(
        store.get_idempotent("ws-1", "k1").await.unwrap().as_deref(),
        Some("{\"id\":\"n1\"}")
    );
    // A second put under the same (ws,key) is an INSERT OR IGNORE no-op that
    // keeps the original stored result.
    let inserted_again = store
        .put_idempotent("ws-1", "k1", "note.create", "{\"id\":\"n2\"}")
        .await
        .unwrap();
    assert!(!inserted_again, "duplicate put is a no-op");
    assert_eq!(
        store.get_idempotent("ws-1", "k1").await.unwrap().as_deref(),
        Some("{\"id\":\"n1\"}"),
        "duplicate put must not overwrite the original result"
    );
    // The same key is independent across workspaces (and the "" global sentinel).
    assert!(store.get_idempotent("ws-2", "k1").await.unwrap().is_none());
    assert!(store.get_idempotent("", "k1").await.unwrap().is_none());
}

#[tokio::test]
async fn idempotency_reaper_deletes_only_rows_older_than_cutoff() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    // One row well in the past, one fresh row (put stamps created_at = now).
    let old_ts = intent_core::iso_minutes_ago(48 * 60);
    sqlx::query(
        "INSERT INTO idempotency_key \
         (workspace_id, idempotency_key, method, result_json, created_at) \
         VALUES (?,?,?,?,?)",
    )
    .bind("ws-1")
    .bind("old")
    .bind("note.create")
    .bind("{\"id\":\"old\"}")
    .bind(&old_ts)
    .execute(store.write_pool())
    .await
    .expect("seed old row");
    store
        .put_idempotent("ws-1", "fresh", "note.create", "{\"id\":\"fresh\"}")
        .await
        .unwrap();

    let cutoff = intent_core::iso_minutes_ago(24 * 60);
    let removed = store.reap_idempotent(&cutoff).await.expect("reap");
    assert_eq!(removed, 1, "only the >24h row is reaped");
    assert!(store.get_idempotent("ws-1", "old").await.unwrap().is_none());
    assert!(store
        .get_idempotent("ws-1", "fresh")
        .await
        .unwrap()
        .is_some());

    // Re-running the sweep removes nothing more (idempotent).
    assert_eq!(store.reap_idempotent(&cutoff).await.expect("reap"), 0);
}

/// Concurrent write + read stress test: verify that the single-writer pool
/// eliminates `SQLITE_BUSY` (code 5) errors under heavy concurrent load.
/// Spawns ~50 concurrent writes + concurrent reads; all must succeed without
/// `busy_timeout` errors, and no read may be latency-coupled to the write storm
/// (which is what a shared read/write pool regression looks like).
#[tokio::test]
async fn concurrent_writes_no_sqlite_busy() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.unwrap();

    let storm_start = std::time::Instant::now();

    // Spawn 50 concurrent single-row writes
    let write_handles: Vec<_> = (0..50)
        .map(|i| {
            let store = store.clone();
            tokio::spawn(async move {
                let ws_id = WorkspaceId::new();
                let ts = now_iso();
                let workspace = Workspace {
                    id: ws_id.clone(),
                    title: format!("Workspace {i}"),
                    branch: format!("main-{i}"),
                    attention: WorkspaceAttention::Unread,
                    created_at: ts.clone(),
                    updated_at: ts.clone(),
                    path: Some(format!("/tmp/ws-{i}")),
                    ..Default::default()
                };
                store.insert_workspace(&workspace).await
            })
        })
        .collect();

    // Spawn 50 concurrent reads (list workspaces); each measures its own
    // completion latency so the read bound is not inflated by waiting on the
    // write joins below (the 50 fsync-heavy writes can take a while on a
    // loaded host).
    let read_handles: Vec<_> = (0..50)
        .map(|_| {
            let store = store.clone();
            let started = std::time::Instant::now();
            tokio::spawn(async move {
                let result = store
                    .list_workspaces(intent_core::WorkspaceListFilter::ACTIVE)
                    .await
                    .map(|ws| ws.len());
                (result, started.elapsed())
            })
        })
        .collect();

    // All writes must succeed (no SQLITE_BUSY errors)
    for handle in write_handles {
        let result = handle.await.unwrap();
        assert!(
            result.is_ok(),
            "Write failed (SQLITE_BUSY would be Error::Internal with 'database is locked'): {result:?}"
        );
    }
    let write_storm = storm_start.elapsed();

    // All reads must succeed, and none may be latency-coupled to the write
    // storm. The budget is relative to the measured storm duration (floor 5s)
    // rather than an absolute wall-clock bound: on a CI box co-tenant with
    // other heavy jobs (monorepo#1239) fsync/scheduler contention slows
    // everything uniformly, but only a shared-pool regression makes reads
    // queue behind the writers and finish with the storm.
    let mut slowest_read = std::time::Duration::ZERO;
    for handle in read_handles {
        let (result, elapsed) = handle.await.unwrap();
        assert!(result.is_ok(), "Read failed: {result:?}");
        slowest_read = slowest_read.max(elapsed);
    }
    let read_budget = std::cmp::max(std::time::Duration::from_secs(5), write_storm / 2);
    assert!(
        slowest_read < read_budget,
        "Slowest read took {slowest_read:?} (budget {read_budget:?}, write storm {write_storm:?}) — reads queueing behind writers?"
    );

    // Verify all 50 workspaces were written
    let all_workspaces = store
        .list_workspaces(intent_core::WorkspaceListFilter::ACTIVE)
        .await
        .unwrap();
    assert_eq!(
        all_workspaces.len(),
        50,
        "Expected 50 workspaces, got {}",
        all_workspaces.len()
    );
}

/// Test the periodic WAL checkpoint task: verify it runs on schedule and stops
/// cleanly when the handle is aborted. The task runs every 60s and executes
/// PRAGMA `wal_checkpoint(PASSIVE)` via the write pool.
#[tokio::test]
async fn periodic_wal_checkpoint_runs_and_stops() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.unwrap();

    // Spawn the periodic checkpoint task
    let handle = store.spawn_periodic_wal_checkpoint();

    // The task should be running (not immediately finished)
    assert!(!handle.is_finished(), "checkpoint task finished too early");

    // Abort the task (simulates daemon shutdown)
    handle.abort();

    // Give it a moment to clean up
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Task should be finished now
    assert!(
        handle.is_finished(),
        "checkpoint task did not stop after abort"
    );

    // Verify the store still works after aborting the checkpoint task
    let ws = sample_workspace(&WorkspaceId::new(), "Test", false);
    store.insert_workspace(&ws).await.unwrap();
    let loaded = store
        .list_workspaces(intent_core::WorkspaceListFilter::ACTIVE)
        .await
        .unwrap();
    assert_eq!(loaded.len(), 1);
}

/// intent-hq/intent#10613: under steady load some read transaction is
/// always open, so a PASSIVE checkpoint never backfills the whole WAL and
/// `SQLite` never rewinds it; the file grew to 50 GB. Readers here are
/// short (each ends 100 ms after the tick starts) but always overlap, as
/// the daemon's 32-connection read pool does under many agents.
#[tokio::test]
async fn periodic_wal_checkpoint_bounds_wal_under_overlapping_readers() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.unwrap();
    let wal_path = PathBuf::from(format!("{}-wal", tmp.path.display()));
    sqlx::query("CREATE TABLE wal_load (id INTEGER PRIMARY KEY, body BLOB NOT NULL)")
        .execute(store.write_pool())
        .await
        .unwrap();

    for pool in [store.write_pool(), store.read_pool()] {
        let limit: i64 = sqlx::query_scalar("PRAGMA journal_size_limit")
            .fetch_one(pool)
            .await
            .unwrap();
        assert_eq!(limit, 64 * 1024 * 1024, "journal_size_limit on every pool");
    }

    let mut checkpointer = crate::WalCheckpointer::new(256, 0);
    let body = vec![7_u8; 256 * 1024];
    let mut peak_wal = 0_u64;
    for round in 0..60_i64 {
        let mut reader = store.read_pool().begin().await.unwrap();
        sqlx::query("SELECT count(*) FROM wal_load")
            .fetch_one(&mut *reader)
            .await
            .unwrap();
        sqlx::query("INSERT INTO wal_load (id, body) VALUES (?, ?)")
            .bind(round)
            .bind(&body)
            .execute(store.write_pool())
            .await
            .unwrap();
        let release = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            reader.rollback().await.unwrap();
        });
        store.sqlite().wal_checkpoint_tick(&mut checkpointer).await;
        release.await.unwrap();
        peak_wal = peak_wal.max(std::fs::metadata(&wal_path).map_or(0, |m| m.len()));
    }

    let written = 60 * body.len() as u64;
    let wal = std::fs::metadata(&wal_path).map_or(0, |m| m.len());
    assert!(
        wal < written / 4,
        "WAL must stay bounded: {wal} bytes after writing {written} (peak {peak_wal})"
    );
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM wal_load")
        .fetch_one(store.read_pool())
        .await
        .unwrap();
    assert_eq!(rows, 60);
}

/// intent-hq/intent#10613: `std::fs::canonicalize` returns a `\\?\C:\...`
/// path on Windows, and `SQLite` 3.51.3 treats any path starting with `\\` as
/// a network share: every connection then shares one `-shm` lock handle, whose
/// read locks can leak and pin the WAL. The daemon must open `SQLite` on a
/// plain path, on every pool.
#[cfg(windows)]
#[tokio::test]
async fn the_daemon_opens_sqlite_on_a_plain_windows_path() {
    let tmp = TempDb::new();
    let store = Store::open_for_daemon(&tmp.path).await.unwrap();
    for pool in [store.write_pool(), store.read_pool()] {
        let file: String =
            sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name = 'main'")
                .fetch_one(pool)
                .await
                .unwrap();
        assert!(!file.starts_with(r"\\"), "SQLite opened {file}");
    }
}

/// Store with a `wal_load` table and `frames` WAL frames past the last
/// checkpoint, for the pinned-reader checkpoint tests.
async fn store_with_wal_frames(tmp: &TempDb) -> Store {
    let store = Store::open(&tmp.path).await.unwrap();
    sqlx::query("CREATE TABLE wal_load (id INTEGER PRIMARY KEY, body BLOB NOT NULL)")
        .execute(store.write_pool())
        .await
        .unwrap();
    store
}

async fn writer_of(store: &Store) -> crate::connection_tracking::Writer {
    let mut conn = store.write_pool().acquire().await.unwrap();
    crate::connection_tracking::Writer::of(&mut conn)
        .await
        .unwrap()
}

async fn write_wal_frames(store: &Store, first_id: i64) {
    let body = vec![7_u8; 256 * 1024];
    for id in first_id..first_id + 8 {
        sqlx::query("INSERT INTO wal_load (id, body) VALUES (?, ?)")
            .bind(id)
            .bind(&body)
            .execute(store.write_pool())
            .await
            .unwrap();
    }
}

/// intent-hq/intent#10613 follow-up: a read transaction that no intentd
/// connection owns (another process with the database open) pins the WAL
/// for good. Draining the read pool cannot help, and the tick says so.
#[tokio::test]
async fn forced_wal_checkpoint_blames_a_reader_outside_intentd() {
    use sqlx::{ConnectOptions, Connection};

    let tmp = TempDb::new();
    let store = store_with_wal_frames(&tmp).await;
    write_wal_frames(&store, 0).await;
    let mut outside = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&tmp.path)
        .read_only(true)
        .connect()
        .await
        .unwrap();
    sqlx::query("BEGIN").execute(&mut outside).await.unwrap();
    sqlx::query("SELECT count(*) FROM wal_load")
        .fetch_one(&mut outside)
        .await
        .unwrap();
    write_wal_frames(&store, 100).await;

    let size_before = store.read_pool().size();
    let mut checkpointer = crate::WalCheckpointer::new(16, 0);
    let outcome = store.sqlite().wal_checkpoint_tick(&mut checkpointer).await;
    assert_eq!(outcome, crate::WalTickOutcome::PinnedOutside);
    assert_eq!(
        store.read_pool().size(),
        size_before,
        "the drain only takes idle connections, so a partly filled pool is not counted"
    );

    sqlx::query("ROLLBACK").execute(&mut outside).await.unwrap();
    outside.close().await.unwrap();
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM wal_load")
        .fetch_one(store.read_pool())
        .await
        .unwrap();
    assert_eq!(rows, 16, "the drain hands every read connection back");
    assert_eq!(
        store.sqlite().wal_checkpoint_tick(&mut checkpointer).await,
        crate::WalTickOutcome::Truncated
    );
}

/// intent-hq/intent#10613: an idle read-pool connection that still holds a
/// read transaction pins the WAL, and the drain used to count it as idle and
/// blame another process. The drain now closes it, and the retry truncates.
#[tokio::test]
async fn forced_wal_checkpoint_closes_an_idle_read_connection_left_in_a_transaction() {
    let tmp = TempDb::new();
    let wal_path = PathBuf::from(format!("{}-wal", tmp.path.display()));
    let store = store_with_wal_frames(&tmp).await;
    write_wal_frames(&store, 0).await;
    {
        // A raw BEGIN is invisible to SQLx, so the connection goes back to
        // the pool idle with its read transaction still open.
        let mut leaked = store.read_pool().acquire().await.unwrap();
        sqlx::query("BEGIN").execute(&mut *leaked).await.unwrap();
        sqlx::query("SELECT count(*) FROM wal_load")
            .fetch_one(&mut *leaked)
            .await
            .unwrap();
    }
    write_wal_frames(&store, 100).await;

    let mut checkpointer = crate::WalCheckpointer::new(16, 0);
    let outcome = store.sqlite().wal_checkpoint_tick(&mut checkpointer).await;
    assert_eq!(
        outcome,
        crate::WalTickOutcome::TruncatedAfterDrain {
            closed_stale_readers: 1
        }
    );
    assert_eq!(std::fs::metadata(&wal_path).map_or(0, |m| m.len()), 0);
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM wal_load")
        .fetch_one(store.read_pool())
        .await
        .unwrap();
    assert_eq!(
        rows, 16,
        "the read pool reopens a connection for later reads"
    );
}

/// A stale read names the statements that opened its transaction, even after
/// later statements ran inside it; a new transaction replaces them.
#[tokio::test]
async fn stale_read_connection_reports_the_statements_that_opened_it() {
    let tmp = TempDb::new();
    let store = store_with_wal_frames(&tmp).await;
    let mut conn = store.read_pool().acquire().await.unwrap();
    sqlx::query("SELECT 1").fetch_one(&mut *conn).await.unwrap();
    assert!(crate::open_read_state(&mut conn).await.unwrap().is_none());

    // `SELECT 1` reads no table, so the deferred BEGIN holds no read until
    // the count; the statement after the count runs inside the read.
    sqlx::query("BEGIN").execute(&mut *conn).await.unwrap();
    sqlx::query("SELECT 1").fetch_one(&mut *conn).await.unwrap();
    sqlx::query("SELECT count(*) FROM wal_load")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    sqlx::query("SELECT 2").fetch_one(&mut *conn).await.unwrap();
    let open = crate::open_read_state(&mut conn)
        .await
        .unwrap()
        .expect("the BEGIN left a transaction open");
    assert!(open.explicit_transaction);
    assert_eq!(open.opened_by, "BEGIN | SELECT count(*) FROM wal_load");
    assert!(open.opened_ago.is_some());

    sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
    sqlx::query("SELECT 3").fetch_one(&mut *conn).await.unwrap();
    sqlx::query("BEGIN").execute(&mut *conn).await.unwrap();
    sqlx::query("SELECT count(*) + 4 FROM wal_load")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    let open = crate::open_read_state(&mut conn)
        .await
        .unwrap()
        .expect("the second BEGIN left a transaction open");
    assert_eq!(open.opened_by, "BEGIN | SELECT count(*) + 4 FROM wal_load");
    sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
}

/// A statement stepped but never reset holds a read with autocommit on: it
/// is both the running statement and the opener.
#[tokio::test]
async fn stale_read_connection_reports_an_unreset_statement_as_its_opener() {
    const SQL: &str = "SELECT count(*) FROM wal_load";
    let tmp = TempDb::new();
    let store = store_with_wal_frames(&tmp).await;
    let mut conn = store.read_pool().acquire().await.unwrap();
    let stmt = {
        let mut handle = conn.lock_handle().await.unwrap();
        let db = handle.as_raw_handle().as_ptr();
        let sql = std::ffi::CString::new(SQL).unwrap();
        let mut stmt = std::ptr::null_mut();
        // SAFETY: the handle is locked; the statement is finalized below,
        // before the connection goes back to the pool.
        unsafe {
            assert_eq!(
                libsqlite3_sys::sqlite3_prepare_v2(
                    db,
                    sql.as_ptr(),
                    -1,
                    &raw mut stmt,
                    std::ptr::null_mut()
                ),
                libsqlite3_sys::SQLITE_OK
            );
            assert_eq!(
                libsqlite3_sys::sqlite3_step(stmt),
                libsqlite3_sys::SQLITE_ROW
            );
        }
        stmt
    };
    let open = crate::open_read_state(&mut conn)
        .await
        .unwrap()
        .expect("the unreset statement holds a read");
    assert!(!open.explicit_transaction);
    assert_eq!(open.running_sql, SQL);
    assert_eq!(open.opened_by, SQL);

    let _handle = conn.lock_handle().await.unwrap();
    // SAFETY: the statement came from this connection and is finalized once.
    unsafe { libsqlite3_sys::sqlite3_finalize(stmt) };
}

/// Closing a read connection releases its tracker.
#[tokio::test]
async fn closing_a_read_connection_stops_tracking_it() {
    use sqlx::Connection;

    let tmp = TempDb::new();
    let store = store_with_wal_frames(&tmp).await;
    let mut conn = store.read_pool().acquire().await.unwrap();
    let db = conn.lock_handle().await.unwrap().as_raw_handle().as_ptr() as usize;
    assert!(crate::connection_tracking::is_tracked(db));
    conn.detach().close().await.unwrap();
    assert!(!crate::connection_tracking::is_tracked(db));
}

/// Full-text search keeps statements open on its connection until the close
/// disconnects it; such a connection still closes and leaves the registry.
#[tokio::test]
async fn closing_a_connection_that_used_full_text_search_stops_tracking_it() {
    use sqlx::Connection;

    let tmp = TempDb::new();
    let store = store_with_wal_frames(&tmp).await;
    sqlx::query("CREATE VIRTUAL TABLE tracking_fts USING fts5(body)")
        .execute(store.write_pool())
        .await
        .unwrap();
    sqlx::query("INSERT INTO tracking_fts(body) VALUES ('pinned wal')")
        .execute(store.write_pool())
        .await
        .unwrap();
    let mut conn = store.read_pool().acquire().await.unwrap();
    let hits: i64 =
        sqlx::query_scalar("SELECT count(*) FROM tracking_fts WHERE tracking_fts MATCH 'wal'")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(hits, 1);
    let db = conn.lock_handle().await.unwrap().as_raw_handle().as_ptr() as usize;
    conn.detach().close().await.unwrap();
    assert!(!crate::connection_tracking::is_tracked(db));
    let report = crate::connection_tracking::report(
        Some(&writer_of(&store).await),
        std::time::Duration::ZERO,
        &[],
    );
    assert!(report.oldest.iter().all(|c| !c.close_refused), "{report}");
}

/// A close `SQLite` refuses (a statement still open) leaves the connection
/// open; it stays tracked and is reported as such. `SQLx` panics on a refused
/// close, so the test calls `sqlite3_close` itself.
#[tokio::test]
async fn a_refused_close_stays_tracked_and_reported() {
    use sqlx::Connection;

    let tmp = TempDb::new();
    let store = store_with_wal_frames(&tmp).await;
    let mut conn = store.read_pool().acquire().await.unwrap();
    let (db, stmt) = {
        let mut handle = conn.lock_handle().await.unwrap();
        let db = handle.as_raw_handle().as_ptr();
        let sql = std::ffi::CString::new("SELECT 1").unwrap();
        let mut stmt = std::ptr::null_mut();
        // SAFETY: the handle is locked. The statement stays unfinalized until
        // after the close, so `SQLite` refuses the close.
        unsafe {
            assert_eq!(
                libsqlite3_sys::sqlite3_prepare_v2(
                    db,
                    sql.as_ptr(),
                    -1,
                    &raw mut stmt,
                    std::ptr::null_mut()
                ),
                libsqlite3_sys::SQLITE_OK
            );
            assert_eq!(
                libsqlite3_sys::sqlite3_close(db),
                libsqlite3_sys::SQLITE_BUSY
            );
        }
        (db as usize, stmt as usize)
    };
    assert!(crate::connection_tracking::is_tracked(db));
    let report = crate::connection_tracking::report(
        Some(&writer_of(&store).await),
        std::time::Duration::ZERO,
        &[],
    );
    assert!(
        report
            .oldest
            .iter()
            .any(|c| c.role == "read" && c.close_refused),
        "{report}"
    );

    {
        let _handle = conn.lock_handle().await.unwrap();
        // SAFETY: the handle is locked and the statement belongs to it.
        unsafe {
            libsqlite3_sys::sqlite3_finalize(stmt as *mut libsqlite3_sys::sqlite3_stmt);
        }
    }
    conn.detach().close().await.unwrap();
    assert!(!crate::connection_tracking::is_tracked(db));
}

/// A connection that left the write pool still holding a read pins the WAL
/// from outside both pools: the drain finds nothing, and the connection
/// report counts it and names the statements that opened its read. The
/// pooled writer and another database's connections stay out of it.
#[tokio::test]
async fn pinned_wal_report_names_a_leaked_write_connection() {
    let other_tmp = TempDb::new();
    let other = store_with_wal_frames(&other_tmp).await;
    write_wal_frames(&other, 0).await;
    let tmp = TempDb::new();
    let store = store_with_wal_frames(&tmp).await;
    write_wal_frames(&store, 0).await;
    // Idle readers whose last reads are older than the leaked one must not
    // crowd it out of the report.
    let mut readers = Vec::new();
    for _ in 0..9 {
        let mut conn = store.read_pool().acquire().await.unwrap();
        sqlx::query("SELECT 'idle reader', count(*) FROM wal_load")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        readers.push(conn);
    }
    drop(readers);
    let mut leaked = store.write_pool().acquire().await.unwrap().detach();
    sqlx::query("BEGIN").execute(&mut leaked).await.unwrap();
    sqlx::query("SELECT count(*) FROM wal_load")
        .fetch_one(&mut leaked)
        .await
        .unwrap();
    write_wal_frames(&store, 100).await;

    let mut checkpointer = crate::WalCheckpointer::new(16, 0);
    let outcome = store.sqlite().wal_checkpoint_tick(&mut checkpointer).await;
    assert_eq!(outcome, crate::WalTickOutcome::PinnedOutside);

    let logged = crate::LAST_PIN_REPORT
        .with(|last| last.borrow().clone())
        .expect("the pinned tick logs a connection report");
    assert!(logged.contains("write=2 "), "{logged}");
    assert_eq!(
        logged.matches("write connected").count(),
        1,
        "only the leaked writer, not the pooled one: {logged}"
    );
    assert!(
        logged.contains("BEGIN | SELECT count(*) FROM wal_load"),
        "{logged}"
    );
    assert!(!logged.contains("idle reader"), "{logged}");
    sqlx::query("ROLLBACK").execute(&mut leaked).await.unwrap();
    drop(other);
}

/// A pin that ended does not date the next one: a new pin at the same frame
/// lists a holder that opened its read after the first pin was seen.
#[tokio::test]
async fn a_new_pin_at_the_same_frame_reports_its_own_holder() {
    use sqlx::Connection;

    let tmp = TempDb::new();
    let store = store_with_wal_frames(&tmp).await;
    let mut checkpointer = crate::WalCheckpointer::new(16, 0);

    for (episode, (holder, opener)) in [
        (
            "first holder",
            "SELECT 'first holder', count(*) FROM wal_load",
        ),
        (
            "second holder",
            "SELECT 'second holder', count(*) FROM wal_load",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(store.write_pool())
            .await
            .unwrap();
        let mut leaked = store.write_pool().acquire().await.unwrap().detach();
        sqlx::query("BEGIN").execute(&mut leaked).await.unwrap();
        sqlx::query(opener).fetch_one(&mut leaked).await.unwrap();
        write_wal_frames(&store, i64::try_from(episode).unwrap() * 100).await;

        assert_eq!(
            store.sqlite().wal_checkpoint_tick(&mut checkpointer).await,
            crate::WalTickOutcome::PinnedOutside
        );
        let logged = crate::LAST_PIN_REPORT
            .with(|last| last.borrow().clone())
            .expect("the pinned tick logs a connection report");
        assert!(logged.contains(holder), "{logged}");

        sqlx::query("ROLLBACK").execute(&mut leaked).await.unwrap();
        leaked.close().await.unwrap();
        if episode == 0 {
            assert_eq!(
                store.sqlite().wal_checkpoint_tick(&mut checkpointer).await,
                crate::WalTickOutcome::Truncated
            );
        }
    }
}

/// A rewind seen while backing off ends the pin too: the WAL can grow past
/// its old size before the next forced attempt, which pins at the same frame
/// but must still list a holder opened after the first pin.
#[tokio::test]
async fn a_wal_rewind_seen_while_backing_off_starts_a_new_pin() {
    use sqlx::Connection;

    let tmp = TempDb::new();
    let store = store_with_wal_frames(&tmp).await;
    let mut checkpointer = crate::WalCheckpointer::new(16, 1);
    sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(store.write_pool())
        .await
        .unwrap();
    let mut first = store.write_pool().acquire().await.unwrap().detach();
    sqlx::query("BEGIN").execute(&mut first).await.unwrap();
    sqlx::query("SELECT 'first holder', count(*) FROM wal_load")
        .fetch_one(&mut first)
        .await
        .unwrap();
    write_wal_frames(&store, 0).await;
    assert_eq!(
        store.sqlite().wal_checkpoint_tick(&mut checkpointer).await,
        crate::WalTickOutcome::PinnedOutside
    );
    sqlx::query("ROLLBACK").execute(&mut first).await.unwrap();
    first.close().await.unwrap();

    // Copy every frame so the next write rewinds the WAL, then pin it again
    // at frame 0 and write fewer frames than before.
    sqlx::query("PRAGMA wal_checkpoint(PASSIVE)")
        .execute(store.write_pool())
        .await
        .unwrap();
    let mut second = store.write_pool().acquire().await.unwrap().detach();
    sqlx::query("BEGIN").execute(&mut second).await.unwrap();
    sqlx::query("SELECT 'second holder', count(*) FROM wal_load")
        .fetch_one(&mut second)
        .await
        .unwrap();
    let body = vec![7_u8; 256 * 1024];
    sqlx::query("INSERT INTO wal_load (id, body) VALUES (100, ?)")
        .bind(&body)
        .execute(store.write_pool())
        .await
        .unwrap();
    assert_eq!(
        store.sqlite().wal_checkpoint_tick(&mut checkpointer).await,
        crate::WalTickOutcome::BackingOff
    );
    write_wal_frames(&store, 200).await;
    assert_eq!(
        store.sqlite().wal_checkpoint_tick(&mut checkpointer).await,
        crate::WalTickOutcome::PinnedOutside
    );
    let logged = crate::LAST_PIN_REPORT
        .with(|last| last.borrow().clone())
        .expect("the pinned tick logs a connection report");
    assert!(logged.contains("second holder"), "{logged}");
    sqlx::query("ROLLBACK").execute(&mut second).await.unwrap();
}

/// A read-pool transaction that never ends is an intentd bug: the drain
/// times out on it and the tick counts the connections still in use.
#[tokio::test]
async fn forced_wal_checkpoint_counts_a_stuck_intentd_reader() {
    let tmp = TempDb::new();
    let store = store_with_wal_frames(&tmp).await;
    write_wal_frames(&store, 0).await;
    let mut stuck = store.read_pool().begin().await.unwrap();
    sqlx::query("SELECT count(*) FROM wal_load")
        .fetch_one(&mut *stuck)
        .await
        .unwrap();
    write_wal_frames(&store, 100).await;

    let mut checkpointer = crate::WalCheckpointer::new(16, 0);
    let outcome = store.sqlite().wal_checkpoint_tick(&mut checkpointer).await;
    assert_eq!(
        outcome,
        crate::WalTickOutcome::DrainTimedOut {
            connections_busy: 1
        }
    );

    stuck.rollback().await.unwrap();
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM wal_load")
        .fetch_one(store.read_pool())
        .await
        .unwrap();
    assert_eq!(rows, 16, "the timed-out drain hands its connections back");
    assert_eq!(
        store.sqlite().wal_checkpoint_tick(&mut checkpointer).await,
        crate::WalTickOutcome::Truncated
    );
}

/// A reader that outlives the forced checkpoint's busy wait but returns
/// while the drain waits for it: the retried checkpoint truncates the WAL.
#[tokio::test]
async fn forced_wal_checkpoint_truncates_after_draining_the_read_pool() {
    truncate_after_draining(false).await;
}

/// The busy TRUNCATE copied every frame and waited only on a reader at the
/// newest frame. Once the drain sees it end, the unchanged but complete copy
/// is no sign of an outside reader: the retry truncates.
#[tokio::test]
async fn forced_wal_checkpoint_retries_a_fully_copied_wal_after_the_drain() {
    truncate_after_draining(true).await;
}

/// Hold a read-pool transaction opened before the second batch of writes,
/// or after both (`at_newest_frame`), and release it once the drain has
/// taken the idle read connection.
async fn truncate_after_draining(at_newest_frame: bool) {
    let tmp = TempDb::new();
    let wal_path = PathBuf::from(format!("{}-wal", tmp.path.display()));
    let store = store_with_wal_frames(&tmp).await;
    write_wal_frames(&store, 0).await;
    if at_newest_frame {
        write_wal_frames(&store, 100).await;
    }
    let mut held = store.read_pool().begin().await.unwrap();
    sqlx::query("SELECT count(*) FROM wal_load")
        .fetch_one(&mut *held)
        .await
        .unwrap();
    if !at_newest_frame {
        write_wal_frames(&store, 100).await;
    }

    // One idle read connection beside the held one: the drain takes it first.
    sqlx::query("SELECT 1")
        .execute(store.read_pool())
        .await
        .unwrap();
    let read_pool = store.read_pool().clone();
    let idle_then_taken = async move {
        while read_pool.num_idle() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        while read_pool.num_idle() > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    };
    let release = tokio::spawn(async move {
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(30)),
            idle_then_taken,
        )
        .await
        .expect("the drain never took the idle read connection");
        held.rollback().await.unwrap();
    });
    let mut checkpointer = crate::WalCheckpointer::new(16, 0).with_drain_wait(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(60)),
    );
    let outcome = store.sqlite().wal_checkpoint_tick(&mut checkpointer).await;
    if outcome
        != (crate::WalTickOutcome::TruncatedAfterDrain {
            closed_stale_readers: 0,
        })
    {
        release.abort();
        panic!("expected TruncatedAfterDrain, got {outcome:?}");
    }
    release.await.unwrap();
    assert_eq!(std::fs::metadata(&wal_path).map_or(0, |m| m.len()), 0);
}

/// Smoke test: verify the two-pool split sizing (write pool `max_connections=1`,
/// read pool `max_connections=32`) and that both pools support basic queries.
/// The write pool is single-connection to serialize all mutations and eliminate
/// in-process writer-vs-writer `busy_timeout` contention. The read pool size (32)
/// is sized to absorb the client-driven startup read burst without slow-acquire
/// warnings (STAB-6, STAB-46), scaled up from 16 for the RAM-based agent
/// process cap raise to 56 (intent-hq/intentd#296).
#[tokio::test]
async fn pool_smoke_test_with_explicit_config() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");

    // Verify the write pool is single-connection.
    assert_eq!(store.write_pool().options().get_max_connections(), 1);

    // Verify the read pool is 32 connections.
    assert_eq!(store.read_pool().options().get_max_connections(), 32);

    // Verify both pools are usable and the configuration doesn't break basic ops.
    let row: (i64,) = sqlx::query_as("SELECT 1")
        .fetch_one(store.read_pool())
        .await
        .expect("basic query works on read pool");
    assert_eq!(row.0, 1);

    let row2: (i64,) = sqlx::query_as("SELECT 1")
        .fetch_one(store.write_pool())
        .await
        .expect("basic query works on write pool");
    assert_eq!(row2.0, 1);

    // Verify multiple concurrent acquires work on the read pool (max_connections=32).
    let mut handles = Vec::new();
    for _ in 0..5 {
        let p = store.read_pool().clone();
        handles.push(tokio::spawn(async move {
            let row: (i64,) = sqlx::query_as("SELECT 1").fetch_one(&p).await?;
            Ok::<_, sqlx::Error>(row.0)
        }));
    }
    for h in handles {
        assert_eq!(h.await.expect("task completes").expect("query"), 1);
    }

    store.close().await;
}

/// Regression test for STAB-19: appending a message to an agent session
/// must refresh `agent_session.updated_at` so the FE agent-card timestamp
/// reflects real activity, not just status transitions.
#[tokio::test]
async fn agent_message_append_refreshes_updated_at() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");

    let agent_id = AgentId::from("agent-bbbbbbbb-1111-2222-3333-444444444444");
    let mut session = sample_agent_session(&agent_id, &ws);
    session.updated_at = "2026-01-01T00:00:00Z".to_string();
    store
        .insert_agent_session(&session)
        .await
        .expect("insert session");

    // Baseline: the session was inserted with updated_at = "2026-01-01T00:00:00Z".
    let before = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    assert_eq!(before.updated_at, "2026-01-01T00:00:00Z");

    // Append a message with a later timestamp.
    let later = "2026-01-01T01:00:00Z";
    store
        .append_agent_message(
            &agent_id,
            "user",
            &json!([{ "type": "text", "text": "test message" }]),
            later,
        )
        .await
        .expect("append message");

    // STAB-19 fix: refresh_agent_session_timestamp is called by the services
    // layer after append_agent_message. Simulate that here.
    store
        .refresh_agent_session_timestamp(&ws, &agent_id, later)
        .await
        .expect("refresh timestamp");

    // The session's updated_at should now reflect the message timestamp.
    let after = store
        .get_agent_session_with_transcript(&agent_id)
        .await
        .expect("get");
    assert_eq!(
        after.updated_at, later,
        "updated_at must advance when a message is appended"
    );
    assert_eq!(after.messages.len(), 1, "message log should have 1 entry");
}

fn queue_row(agent_id: &AgentId, position: i64, content: &str) -> AgentQueueRow {
    // Matches production, where the row id is the queued message id and a
    // fresh enqueue's turn_id equals its id (monorepo#1022).
    let id = uuid::Uuid::new_v4().to_string();
    AgentQueueRow {
        id: id.clone(),
        agent_id: agent_id.clone(),
        position,
        payload: json!({
            "id": id,
            "turnId": id,
            "content": content,
            "queuedAt": now_iso(),
            "editing": false,
            "persisted": true,
            "requeuedAfterFailure": false,
            "messageMetadata": { "source": "test" },
        }),
        created_at: now_iso(),
        turn_id: id,
    }
}

#[tokio::test]
async fn agent_queue_replace_load_delete_round_trip() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent = AgentId::new();
    store
        .insert_agent_session(&sample_agent_session(&agent, &ws))
        .await
        .expect("insert session");

    // Snapshot with two entries round-trips in position order with the payload intact.
    let rows = vec![
        queue_row(&agent, 0, "first"),
        queue_row(&agent, 1, "second"),
    ];
    store
        .replace_agent_queue(&agent, &rows)
        .await
        .expect("replace queue");
    let loaded = store.load_all_agent_queues().await.expect("load queues");
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded[0].agent_id, agent);
    assert_eq!(loaded[0].position, 0);
    assert_eq!(loaded[0].payload["content"], "first");
    assert_eq!(loaded[0].payload["persisted"], json!(true));
    assert_eq!(loaded[0].payload["messageMetadata"]["source"], "test");
    assert_eq!(loaded[0].turn_id, rows[0].turn_id, "turn_id round-trips");
    assert_eq!(loaded[1].position, 1);
    assert_eq!(loaded[1].payload["content"], "second");
    assert_eq!(loaded[1].turn_id, rows[1].turn_id, "turn_id round-trips");

    // Replace is a whole-queue snapshot: a shorter snapshot drops the rest.
    store
        .replace_agent_queue(&agent, &[queue_row(&agent, 0, "only")])
        .await
        .expect("replace shorter");
    let loaded = store.load_all_agent_queues().await.expect("load queues");
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].payload["content"], "only");

    // Per-agent delete clears the persisted queue.
    store
        .sqlite()
        .delete_agent_queue(&agent)
        .await
        .expect("delete queue");
    assert!(store
        .load_all_agent_queues()
        .await
        .expect("load queues")
        .is_empty());
}

/// Regression test for intent-hq/monorepo#3540: the write-through queue
/// persist used to insert one row per statement, so every send against an
/// N-entry queue cost O(N) statements. The bulk insert is chunked at 4096
/// rows per statement — a snapshot crossing the chunk boundary must still
/// round-trip completely and in order.
#[tokio::test]
async fn agent_queue_replace_round_trips_across_chunk_boundary() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent = AgentId::new();
    store
        .insert_agent_session(&sample_agent_session(&agent, &ws))
        .await
        .expect("insert session");

    // 4100 rows: one full 4096-row chunk plus a 4-row tail chunk.
    let rows: Vec<AgentQueueRow> = (0..4100)
        .map(|i| queue_row(&agent, i, &format!("m{i}")))
        .collect();
    store
        .replace_agent_queue(&agent, &rows)
        .await
        .expect("replace queue");
    let loaded = store.load_all_agent_queues().await.expect("load queues");
    assert_eq!(loaded.len(), 4100);
    assert!(loaded
        .iter()
        .enumerate()
        .all(|(i, r)| r.position == i64::try_from(i).unwrap()
            && r.payload["content"] == format!("m{i}").as_str()));
}

#[tokio::test]
async fn agent_queue_move_is_atomic_hand_off() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let poisoned = AgentId::new();
    let target = AgentId::new();
    store
        .insert_agent_session(&sample_agent_session(&poisoned, &ws))
        .await
        .expect("insert poisoned");
    store
        .insert_agent_session(&sample_agent_session(&target, &ws))
        .await
        .expect("insert target");

    // Seed persisted rows on BOTH agents. The migrated entries reuse the
    // poisoned rows' ids — `agent_queue.id` is a global primary key, so a
    // non-atomic clear-then-replace would conflict; the single-transaction
    // move must land them under the target while both agents' old rows go.
    let old = vec![
        queue_row(&poisoned, 0, "first"),
        queue_row(&poisoned, 1, "second"),
    ];
    store
        .replace_agent_queue(&poisoned, &old)
        .await
        .expect("seed poisoned");
    store
        .replace_agent_queue(&target, &[queue_row(&target, 0, "stale-target")])
        .await
        .expect("seed target");

    let moved: Vec<AgentQueueRow> = old
        .iter()
        .map(|r| AgentQueueRow {
            agent_id: target.clone(),
            ..r.clone()
        })
        .collect();
    store
        .move_agent_queue(&poisoned, &target, &moved, &[], &|_| {})
        .await
        .expect("move queue");

    // One load observes the whole hand-off: the poisoned queue is empty and
    // the target holds exactly the moved rows (ids preserved, in order).
    let loaded = store.load_all_agent_queues().await.expect("load queues");
    assert!(loaded.iter().all(|r| r.agent_id == target));
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded[0].id, old[0].id);
    assert_eq!(loaded[0].payload["content"], "first");
    assert_eq!(loaded[1].id, old[1].id);
    assert_eq!(loaded[1].payload["content"], "second");

    // Row/agent mismatch (rows not owned by `to`) fails fast without
    // touching either queue.
    let bad = vec![queue_row(&poisoned, 0, "wrong-owner")];
    assert!(store
        .move_agent_queue(&poisoned, &target, &bad, &[], &|_| {})
        .await
        .is_err());
    let loaded = store.load_all_agent_queues().await.expect("load queues");
    assert_eq!(loaded.len(), 2);
    assert!(loaded.iter().all(|r| r.agent_id == target));

    // An empty move just clears both queues.
    store
        .move_agent_queue(&target, &poisoned, &[], &[], &|_| {})
        .await
        .expect("empty move");
    assert!(store
        .load_all_agent_queues()
        .await
        .expect("load queues")
        .is_empty());
}

#[tokio::test]
async fn agent_queue_cascades_with_agent_session() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let doomed = AgentId::new();
    let survivor = AgentId::new();
    for agent in [&doomed, &survivor] {
        store
            .insert_agent_session(&sample_agent_session(agent, &ws))
            .await
            .expect("insert session");
        store
            .replace_agent_queue(agent, &[queue_row(agent, 0, "queued")])
            .await
            .expect("replace queue");
    }

    // Deleting the agent session cascades its queue rows via the FK.
    assert!(store
        .delete_agent_session(&ws, &doomed)
        .await
        .expect("delete session"));
    let loaded = store.load_all_agent_queues().await.expect("load queues");
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].agent_id, survivor);

    // Workspace delete cascades the remaining session and its queue rows.
    store.delete_workspace(&ws).await.expect("delete ws");
    assert!(store
        .load_all_agent_queues()
        .await
        .expect("load queues")
        .is_empty());
}

#[tokio::test]
async fn agent_queue_replace_rejects_mismatched_agent_id() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent = AgentId::new();
    store
        .insert_agent_session(&sample_agent_session(&agent, &ws))
        .await
        .expect("insert session");

    // A row stamped with a different agent id fails fast instead of being
    // silently persisted under `agent`.
    let other = AgentId::new();
    let err = store
        .replace_agent_queue(&agent, &[queue_row(&other, 0, "misfiled")])
        .await
        .expect_err("mismatched row must be rejected");
    assert!(err.to_string().contains("belongs to agent"));
    assert!(store
        .load_all_agent_queues()
        .await
        .expect("load queues")
        .is_empty());
}

#[tokio::test]
async fn agent_queue_load_survives_corrupt_payload() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent = AgentId::new();
    store
        .insert_agent_session(&sample_agent_session(&agent, &ws))
        .await
        .expect("insert session");
    let rows = vec![queue_row(&agent, 0, "bad"), queue_row(&agent, 1, "good")];
    let corrupt_id = rows[0].id.clone();
    store
        .replace_agent_queue(&agent, &rows)
        .await
        .expect("replace queue");

    // Corrupt one payload behind the API's back (e.g. a manual DB edit).
    sqlx::query("UPDATE agent_queue SET payload = 'not json' WHERE id = ?")
        .bind(&corrupt_id)
        .execute(store.write_pool())
        .await
        .expect("corrupt payload");

    // Load stays best-effort: the corrupt row comes back as Null instead of
    // failing the whole load, and the healthy row is intact.
    let loaded = store.load_all_agent_queues().await.expect("load queues");
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded[0].payload, serde_json::Value::Null);
    assert_eq!(loaded[1].payload["content"], "good");
}

/// Legacy rows persisted before migration 0065 have a NULL `turn_id` column;
/// the load query defaults them to the row `id` (monorepo#1022).
#[tokio::test]
async fn agent_queue_load_defaults_null_turn_id_to_row_id() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent = AgentId::new();
    store
        .insert_agent_session(&sample_agent_session(&agent, &ws))
        .await
        .expect("insert session");

    // Insert a legacy-shaped row directly (no turn_id column value), the way
    // a pre-0065 daemon would have left it.
    sqlx::query(
        "INSERT INTO agent_queue (id, agent_id, position, payload, created_at) \
         VALUES (?,?,?,?,?)",
    )
    .bind("legacy-row")
    .bind(&agent.0)
    .bind(0i64)
    .bind(r#"{"id":"legacy-row","content":"old","queuedAt":"2026-01-01T00:00:00Z"}"#)
    .bind(now_iso())
    .execute(store.write_pool())
    .await
    .expect("insert legacy row");

    let loaded = store.load_all_agent_queues().await.expect("load queues");
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].id, "legacy-row");
    assert_eq!(
        loaded[0].turn_id, "legacy-row",
        "NULL turn_id must default to the row id"
    );
}

/// A transient `SQLITE_BUSY` error as surfaced by the repositories
/// (monorepo#1139: "get note failed: ... (code: 5) database is locked").
fn busy_error() -> Error {
    Error::Internal(
        "get note failed: error returned from database: (code: 5) database is locked".to_string(),
    )
}

/// `with_read_retry` retries a closure that fails with a `code: 5` Internal
/// error N times before succeeding, and returns the eventual Ok
/// (monorepo#1139).
#[tokio::test]
async fn read_retry_retries_busy_then_succeeds() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let calls = AtomicU32::new(0);
    let result = crate::with_read_retry(|| async {
        let n = calls.fetch_add(1, Ordering::SeqCst);
        if n < 2 {
            Err(busy_error())
        } else {
            Ok(42u32)
        }
    })
    .await;
    assert_eq!(result.expect("busy failures should be retried"), 42);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

/// Non-busy errors are NOT retried: the closure runs exactly once and the
/// error is surfaced immediately.
#[tokio::test]
async fn read_retry_does_not_retry_non_busy_errors() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let calls = AtomicU32::new(0);
    let result: crate::Result<u32> = crate::with_read_retry(|| async {
        calls.fetch_add(1, Ordering::SeqCst);
        Err(Error::Internal("boom".to_string()))
    })
    .await;
    match result {
        Err(Error::Internal(msg)) => assert_eq!(msg, "boom"),
        other => panic!("expected Internal(boom), got {other:?}"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// Extended busy-family codes (261 `SQLITE_BUSY_RECOVERY`, 517
/// `SQLITE_BUSY_SNAPSHOT`, 773 `SQLITE_BUSY_TIMEOUT`) are retried like the base
/// `(code: 5)`, while unrelated 5xx codes (e.g. 516 `SQLITE_ABORT_ROLLBACK`)
/// are not.
#[tokio::test]
async fn read_retry_classifies_busy_family_codes() {
    use std::sync::atomic::{AtomicU32, Ordering};
    for code in [261u32, 517, 773] {
        let calls = AtomicU32::new(0);
        let result = crate::with_read_retry(|| async {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            if n < 1 {
                Err(Error::Internal(format!(
                    "error returned from database: (code: {code}) database is locked"
                )))
            } else {
                Ok(code)
            }
        })
        .await;
        assert_eq!(result.expect("busy-family code should be retried"), code);
        assert_eq!(calls.load(Ordering::SeqCst), 2, "code {code}");
    }

    let calls = AtomicU32::new(0);
    let result: crate::Result<u32> = crate::with_read_retry(|| async {
        calls.fetch_add(1, Ordering::SeqCst);
        Err(Error::Internal(
            "error returned from database: (code: 516) abort due to ROLLBACK".to_string(),
        ))
    })
    .await;
    assert!(matches!(result, Err(Error::Internal(_))));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "non-busy 5xx code must not be retried"
    );
}

/// `NotFound` is not a busy error: it passes through without retries.
#[tokio::test]
async fn read_retry_passes_through_not_found() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let calls = AtomicU32::new(0);
    let result: crate::Result<u32> = crate::with_read_retry(|| async {
        calls.fetch_add(1, Ordering::SeqCst);
        Err(Error::NotFound("note spec".to_string()))
    })
    .await;
    assert!(matches!(result, Err(Error::NotFound(_))));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// The shared loop returns the last error once the deadline is exhausted.
/// Uses a small injected deadline so the test stays fast (the production
/// wrappers use a ~30s window).
#[tokio::test]
async fn busy_retry_returns_last_error_after_deadline() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let calls = AtomicU32::new(0);
    let result: crate::Result<u32> = crate::with_busy_retry(
        || async {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(busy_error())
        },
        std::time::Duration::from_millis(150),
    )
    .await;
    match result {
        Err(Error::Internal(msg)) => assert!(msg.contains("code: 5"), "unexpected error: {msg}"),
        other => panic!("expected Internal busy error, got {other:?}"),
    }
    assert!(
        calls.load(Ordering::SeqCst) >= 2,
        "expected at least one retry before the deadline"
    );
}

/// `with_write_txn_retry` (STAB-7) shares the same loop: busy failures are
/// retried until success.
#[tokio::test]
async fn write_txn_retry_retries_busy_then_succeeds() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let calls = AtomicU32::new(0);
    let result = crate::with_write_txn_retry(|| async {
        let n = calls.fetch_add(1, Ordering::SeqCst);
        if n < 1 {
            Err(busy_error())
        } else {
            Ok("done")
        }
    })
    .await;
    assert_eq!(result.expect("busy failures should be retried"), "done");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

/// A write-pool acquire timeout as surfaced by the repositories
/// (intent-hq/intent#5511: "append agent message begin failed: pool timed
/// out while waiting for an open connection").
fn pool_timeout_error() -> Error {
    Error::Internal(format!(
        "append agent message begin failed: {}",
        crate::POOL_TIMED_OUT_MESSAGE
    ))
}

/// `with_write_txn_retry` treats a write-pool acquire timeout like
/// `SQLITE_BUSY`: it is transient saturation of the single write connection,
/// so the closure is retried until it succeeds (intent-hq/intent#5511).
#[tokio::test]
async fn write_txn_retry_retries_pool_timeout_then_succeeds() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let calls = AtomicU32::new(0);
    let result = crate::with_write_txn_retry(|| async {
        let n = calls.fetch_add(1, Ordering::SeqCst);
        if n < 2 {
            Err(pool_timeout_error())
        } else {
            Ok("done")
        }
    })
    .await;
    assert_eq!(
        result.expect("pool acquire timeouts should be retried"),
        "done"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

/// A closed pool is NOT transient: `PoolClosed` means the store is shutting
/// down, so the closure runs once and the error surfaces immediately.
#[tokio::test]
async fn write_txn_retry_does_not_retry_pool_closed() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let calls = AtomicU32::new(0);
    let result: crate::Result<u32> = crate::with_write_txn_retry(|| async {
        calls.fetch_add(1, Ordering::SeqCst);
        Err(Error::Internal(
            "append agent message begin failed: attempted to acquire a connection on a closed pool"
                .to_string(),
        ))
    })
    .await;
    assert!(result.is_err(), "pool-closed error must surface");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// End-to-end regression for intent-hq/intent#5511: a task holding the
/// single write connection past the pool's acquire timeout used to fail
/// `append_agent_message` terminally ("append agent message begin failed:
/// pool timed out while waiting for an open connection"), which in turn
/// failed the agent turn. The acquire timeout is a transient saturation
/// signal, so the append must wait it out and succeed once the connection is
/// released. The store is opened with a shrunk acquire timeout so the test
/// exercises the real sqlx `PoolTimedOut` path without the production 10s
/// window, and the held connection is released only once the append has
/// observed at least one real timeout (via the task-scoped
/// `POOL_TIMEOUT_OBSERVER`), so a slow pre-`begin()` read cannot consume the
/// hold window and turn the test into a false pass.
#[tokio::test]
async fn append_agent_message_survives_write_pool_acquire_timeout() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    // Short enough to keep the test fast; see the open loop below for why it
    // is not relied on for opening the pool itself.
    const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(1);
    // Upper bound on how long the holder keeps the connection if the append
    // never reports a timeout; the test then fails on the observer assertion
    // instead of hanging. Also bounds the pool-open retries below.
    fn watchdog() -> Duration {
        intentd_test_support::test_timeout(Duration::from_secs(15))
    }
    let tmp = TempDb::new();
    // Migrate with the ordinary store, then reopen with a short acquire
    // timeout on the write pool. sqlx opens the pool's first connection
    // eagerly under that same short timeout, and a fresh SQLite connection
    // plus its pragmas can exceed 1s on a loaded host, so retry the open
    // until the watchdog deadline; once it succeeds the connection stays idle
    // in the pool and the hold below reuses it without a fresh open.
    drop(Store::open(&tmp.path).await.expect("open store"));
    let open_deadline = tokio::time::Instant::now() + watchdog();
    let write_pool = loop {
        match crate::connect_write_with_acquire_timeout(&tmp.path, ACQUIRE_TIMEOUT).await {
            Ok(pool) => break pool,
            Err(Error::Internal(msg))
                if msg.contains("acquire timeout exceeded")
                    && tokio::time::Instant::now() < open_deadline =>
            {
                eprintln!("retrying short-timeout write pool open: {msg}");
            }
            Err(e) => panic!("open short-timeout write pool: {e}"),
        }
    };
    let store = Store::from_sqlite(crate::SqliteStore {
        task_event_baselines: std::sync::Arc::default(),
        process_flags: std::sync::Arc::default(),
        note_write_lanes: std::sync::Arc::default(),
        leases: crate::lease_repo::LocalLeases::default(),
        _daemon_owner: None,
        write_pool: write_pool.into(),
        read_pool: crate::connect_read(&tmp.path)
            .await
            .expect("open read pool")
            .into(),
        browser_tab_displayed: crate::browser_tab_repo::DisplayedOverlay::default(),
        desktop_writes: crate::desktop_repo::DesktopWrites::default(),
        desktop_delete_barrier: std::sync::Arc::default(),
        export_author_barrier: std::sync::Arc::default(),
        repository_lifecycle: crate::repository_lifecycle::domain_for(&tmp.path).unwrap(),
    });
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent_id = AgentId::from("agent-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
    store
        .insert_agent_session(&sample_agent_session(&agent_id, &ws))
        .await
        .expect("insert session");

    // Occupy the only write connection until the append's `begin()` has
    // observed at least one `PoolTimedOut`, then release it.
    let held = store
        .write_pool()
        .acquire()
        .await
        .expect("hold write connection");
    let observed = Arc::new(AtomicUsize::new(0));
    let holder = {
        let observed = Arc::clone(&observed);
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + watchdog();
            while observed.load(Ordering::SeqCst) == 0 && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            drop(held);
        })
    };

    let result = crate::POOL_TIMEOUT_OBSERVER
        .scope(
            Arc::clone(&observed),
            store.append_agent_message(
                &agent_id,
                "user",
                &json!([{ "type": "text", "text": "hi" }]),
                "t0",
            ),
        )
        .await;
    holder.await.expect("holder task");
    let timeouts = observed.load(Ordering::SeqCst);
    assert!(
        timeouts >= 1,
        "the append must have hit at least one real PoolTimedOut before the connection was released"
    );
    let msg = result.expect("append must retry through the write-pool acquire timeout");
    assert_eq!(msg.seq, 0);
    let rows = store
        .get_agent_messages(&agent_id, None)
        .await
        .expect("read messages");
    assert_eq!(rows.len(), 1, "exactly one row must be persisted");
}

/// Guard against duplicate migration version numbers: two files sharing a
/// version (e.g. two `0062_*.sql`) embed fine but make every `Store::open`
/// fail at runtime with a UNIQUE constraint violation on
/// `_sqlx_migrations.version`.
#[test]
#[expect(clippy::case_sensitive_file_extension_comparisons)] // extensions generated by our own code with fixed case
fn migrations_have_unique_versions() {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let mut versions: std::collections::HashMap<i64, Vec<String>> =
        std::collections::HashMap::new();
    for entry in std::fs::read_dir(&dir).expect("read migrations dir") {
        let name = entry.expect("dir entry").file_name();
        let name = name.to_string_lossy().to_string();
        if !name.ends_with(".sql") {
            continue;
        }
        let digits: String = name.chars().take_while(char::is_ascii_digit).collect();
        let version: i64 = digits
            .parse()
            .unwrap_or_else(|_| panic!("migration '{name}' has no numeric version prefix"));
        versions.entry(version).or_default().push(name);
    }
    assert!(!versions.is_empty(), "no migrations found in {dir:?}");
    let dupes: Vec<_> = versions.iter().filter(|(_, v)| v.len() > 1).collect();
    assert!(
        dupes.is_empty(),
        "duplicate migration version numbers found: {dupes:?}"
    );
}

fn sample_hook(id: &HookId, ws: &WorkspaceId, agent: &AgentId, name: &str) -> Hook {
    Hook {
        hook_id: id.clone(),
        workspace_id: ws.clone(),
        agent_id: agent.clone(),
        name: name.to_string(),
        code: "return { dispatch: false }".to_string(),
        delay_ms: 60_000,
        cron: None,
        run_at: None,
        state: HookState::Scheduled,
        created_at: now_iso(),
        last_run_at: None,
        next_run_at: Some(now_iso()),
        run_count: 0,
        last_error: None,
        last_logs: None,
        last_state: None,
        expires_at: Some(now_iso()),
        perpetual: false,
        dispatch_count: 0,
    }
}

/// Seed a workspace + agent session (hooks cascade with both) and return
/// their ids.
async fn seed_hook_owner(store: &Store) -> (WorkspaceId, AgentId) {
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "Hook WS", false))
        .await
        .expect("insert ws");
    let agent = AgentId(format!("agent-{}", uuid::Uuid::new_v4()));
    store
        .insert_agent_session(&sample_agent_session(&agent, &ws))
        .await
        .expect("insert agent");
    (ws, agent)
}

/// Insert → get round-trips every column, including optionals.
#[tokio::test]
async fn hook_insert_get_round_trip() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let (ws, agent) = seed_hook_owner(&store).await;

    let id = HookId(format!("hook-{}", uuid::Uuid::new_v4()));
    let hook = sample_hook(&id, &ws, &agent, "poll-ci");
    store.insert_hook(&hook).await.expect("insert hook");

    let got = store.get_hook(&id).await.expect("get hook");
    assert_eq!(got, hook);

    let missing = HookId("hook-missing".to_string());
    let err = store.get_hook(&missing).await.expect_err("missing hook");
    assert!(matches!(err, Error::NotFound(_)), "got {err:?}");
}

/// Schedule-kind columns: `cron` / `run_at` round-trip when set, and a
/// legacy row inserted without them (pre-0106 column list) reads back with
/// both `None`.
#[tokio::test]
async fn hook_schedule_kind_columns_round_trip_and_legacy_null() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let (ws, agent) = seed_hook_owner(&store).await;

    let cron_id = HookId(format!("hook-{}", uuid::Uuid::new_v4()));
    let mut cron_hook = sample_hook(&cron_id, &ws, &agent, "cron-kind");
    cron_hook.delay_ms = 0;
    cron_hook.cron = Some("*/5 * * * *".to_string());
    store.insert_hook(&cron_hook).await.expect("insert cron");
    assert_eq!(store.get_hook(&cron_id).await.expect("get"), cron_hook);

    let run_at_id = HookId(format!("hook-{}", uuid::Uuid::new_v4()));
    let mut run_at_hook = sample_hook(&run_at_id, &ws, &agent, "run-at-kind");
    run_at_hook.delay_ms = 0;
    run_at_hook.run_at = Some("2027-01-02T03:04:05Z".to_string());
    store.insert_hook(&run_at_hook).await.expect("insert runAt");
    assert_eq!(store.get_hook(&run_at_id).await.expect("get"), run_at_hook);

    // A legacy row (inserted without the 0106 columns) reads back null.
    let legacy_id = HookId(format!("hook-{}", uuid::Uuid::new_v4()));
    sqlx::query(
        "INSERT INTO hook (hook_id, workspace_id, agent_id, name, code, delay_ms, state, \
         created_at, run_count, perpetual, dispatch_count) \
         VALUES (?, ?, ?, ?, ?, ?, 'scheduled', ?, 0, 0, 0)",
    )
    .bind(&legacy_id.0)
    .bind(&ws.0)
    .bind(&agent.0)
    .bind("legacy")
    .bind("return { dispatch: false }")
    .bind(60_000_i64)
    .bind(now_iso())
    .execute(store.write_pool())
    .await
    .expect("insert legacy row");
    let legacy = store.get_hook(&legacy_id).await.expect("get legacy");
    assert_eq!(legacy.cron, None);
    assert_eq!(legacy.run_at, None);
    assert_eq!(legacy.delay_ms, 60_000);
}

/// A perpetual hook round-trips its `perpetual` / `dispatch_count` columns,
/// and the dispatch-count bump persists.
#[tokio::test]
async fn hook_perpetual_and_dispatch_count_round_trip() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let (ws, agent) = seed_hook_owner(&store).await;

    // Default (one-shot) row reads back as `false` / 0.
    let one_shot_id = HookId(format!("hook-{}", uuid::Uuid::new_v4()));
    store
        .insert_hook(&sample_hook(&one_shot_id, &ws, &agent, "one-shot"))
        .await
        .expect("insert one-shot");
    let one_shot = store.get_hook(&one_shot_id).await.expect("get one-shot");
    assert!(!one_shot.perpetual);
    assert_eq!(one_shot.dispatch_count, 0);

    let id = HookId(format!("hook-{}", uuid::Uuid::new_v4()));
    let mut hook = sample_hook(&id, &ws, &agent, "perpetual");
    hook.perpetual = true;
    hook.dispatch_count = 2;
    store.insert_hook(&hook).await.expect("insert perpetual");
    assert_eq!(store.get_hook(&id).await.expect("get hook"), hook);

    store
        .record_hook_dispatch(&id, 3)
        .await
        .expect("bump dispatch count");
    let bumped = store.get_hook(&id).await.expect("get bumped");
    assert!(bumped.perpetual);
    assert_eq!(bumped.dispatch_count, 3);

    // Idempotent per fire: repeating the same record (a retry after a store
    // error on an already-committed write) does not double-count, and a
    // stale lower value never lowers the count.
    store
        .record_hook_dispatch(&id, 3)
        .await
        .expect("repeat dispatch record");
    store
        .record_hook_dispatch(&id, 1)
        .await
        .expect("stale dispatch record");
    assert_eq!(store.get_hook(&id).await.unwrap().dispatch_count, 3);

    let err = store
        .record_hook_dispatch(&HookId("hook-missing".to_string()), 1)
        .await
        .expect_err("missing hook");
    assert!(matches!(err, Error::NotFound(_)), "got {err:?}");
}

/// Workspace/agent list filters return only the matching rows.
#[tokio::test]
async fn hook_list_filters_by_workspace_and_agent() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let (ws_a, agent_a) = seed_hook_owner(&store).await;
    let (ws_b, agent_b) = seed_hook_owner(&store).await;

    let id_a1 = HookId("hook-a1".to_string());
    let id_a2 = HookId("hook-a2".to_string());
    let id_b = HookId("hook-b".to_string());
    store
        .insert_hook(&sample_hook(&id_a1, &ws_a, &agent_a, "a1"))
        .await
        .expect("insert a1");
    store
        .insert_hook(&sample_hook(&id_a2, &ws_a, &agent_a, "a2"))
        .await
        .expect("insert a2");
    store
        .insert_hook(&sample_hook(&id_b, &ws_b, &agent_b, "b"))
        .await
        .expect("insert b");

    let ws_hooks = store.list_hooks_by_workspace(&ws_a).await.expect("list ws");
    let mut ws_ids: Vec<&str> = ws_hooks.iter().map(|h| h.hook_id.0.as_str()).collect();
    ws_ids.sort_unstable();
    assert_eq!(ws_ids, vec!["hook-a1", "hook-a2"]);

    let agent_hooks = store
        .list_hooks_by_agent(&agent_b)
        .await
        .expect("list agent");
    assert_eq!(agent_hooks.len(), 1);
    assert_eq!(agent_hooks[0].hook_id, id_b);

    let empty = store
        .list_hooks_by_agent(&AgentId("agent-none".to_string()))
        .await
        .expect("list none");
    assert!(empty.is_empty());
}

/// `list_hook_rows` (the `hook.list` read) filters by state in SQL — active
/// rows only by default — and hydrates the heavy `code` / `last_logs` /
/// `last_state` columns only for active rows: with `include_retired` the
/// terminal rows come back as the light `HookSummary`, oldest first among
/// the full rows, scoped to the workspace and optionally one agent.
#[tokio::test]
async fn hook_list_rows_filters_state_in_sql_and_lightens_retired() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let (ws, agent) = seed_hook_owner(&store).await;
    let (ws_other, agent_other) = seed_hook_owner(&store).await;

    let mut done = sample_hook(&HookId("hook-done".into()), &ws, &agent, "done");
    done.state = HookState::Dispatched;
    done.created_at = "2026-01-01T00:00:00Z".to_string();
    done.last_logs = Some("fired".to_string());
    done.last_state = Some("{\"n\":1}".to_string());
    done.last_error = Some("boom".to_string());
    done.run_count = 3;
    done.dispatch_count = 1;
    let mut sched = sample_hook(&HookId("hook-sched".into()), &ws, &agent, "sched");
    sched.created_at = "2026-01-01T00:00:01Z".to_string();
    sched.last_state = Some("{\"n\":2}".to_string());
    let mut other_agent = sample_hook(&HookId("hook-other".into()), &ws, &agent_other, "peer");
    other_agent.created_at = "2026-01-01T00:00:02Z".to_string();
    let other_ws = sample_hook(&HookId("hook-ws-b".into()), &ws_other, &agent_other, "b");
    for h in [&done, &sched, &other_agent, &other_ws] {
        store.insert_hook(h).await.expect("insert hook");
    }

    let active = store
        .list_hook_rows(&ws, None, false)
        .await
        .expect("active rows");
    assert_eq!(
        active,
        vec![
            HookListRow::Active(sched.clone()),
            HookListRow::Active(other_agent.clone())
        ]
    );

    let active_mine = store
        .list_hook_rows(&ws, Some(&agent), false)
        .await
        .expect("active rows for agent");
    assert_eq!(active_mine, vec![HookListRow::Active(sched.clone())]);

    let all_mine = store
        .list_hook_rows(&ws, Some(&agent), true)
        .await
        .expect("all rows for agent");
    assert_eq!(all_mine.len(), 2, "{all_mine:?}");
    match &all_mine[0] {
        HookListRow::Retired(light) => {
            assert_eq!(light.hook_id, done.hook_id);
            assert_eq!(light.state, HookState::Dispatched);
            assert_eq!(light.name, "done");
            assert_eq!(light.last_error.as_deref(), Some("boom"));
            assert_eq!(light.run_count, 3);
            assert_eq!(light.dispatch_count, 1);
            assert_eq!(light.created_at, done.created_at);
            let wire = json!(light);
            for heavy in ["code", "lastLogs", "lastState"] {
                assert!(
                    wire.get(heavy).is_none(),
                    "light row carries {heavy}: {wire}"
                );
            }
        }
        other @ HookListRow::Active(_) => panic!("retired row expected first, got {other:?}"),
    }
    assert_eq!(all_mine[1], HookListRow::Active(sched.clone()));

    let none = store
        .list_hook_rows(&ws, Some(&AgentId("agent-none".to_string())), true)
        .await
        .expect("no rows");
    assert!(none.is_empty());
}

/// `count_active_hooks_by_agent` counts only `scheduled`/`running` rows for
/// the given agent — terminal rows and other agents' hooks are excluded, and
/// an unknown agent counts zero.
#[tokio::test]
async fn hook_count_active_by_agent() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let (ws, agent) = seed_hook_owner(&store).await;
    let (ws_other, agent_other) = seed_hook_owner(&store).await;

    let scheduled = sample_hook(&HookId("hook-sched".into()), &ws, &agent, "sched");
    let mut running = sample_hook(&HookId("hook-run".into()), &ws, &agent, "run");
    running.state = HookState::Running;
    let mut done = sample_hook(&HookId("hook-done".into()), &ws, &agent, "done");
    done.state = HookState::Dispatched;
    let mut gone = sample_hook(&HookId("hook-gone".into()), &ws, &agent, "gone");
    gone.state = HookState::Expired;
    let foreign = sample_hook(
        &HookId("hook-foreign".into()),
        &ws_other,
        &agent_other,
        "foreign",
    );
    for h in [&scheduled, &running, &done, &gone, &foreign] {
        store.insert_hook(h).await.expect("insert hook");
    }

    assert_eq!(
        store
            .count_active_hooks_by_agent(&agent)
            .await
            .expect("count"),
        2,
        "scheduled + running only"
    );
    assert_eq!(
        store
            .count_active_hooks_by_agent(&AgentId("agent-none".into()))
            .await
            .expect("count none"),
        0
    );
}

/// State transitions, run bookkeeping, and last-error updates persist; every
/// updater maps an unknown id to `NotFound`.
#[tokio::test]
async fn hook_state_run_and_error_updates() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let (ws, agent) = seed_hook_owner(&store).await;

    let id = HookId("hook-upd".to_string());
    store
        .insert_hook(&sample_hook(&id, &ws, &agent, "upd"))
        .await
        .expect("insert");

    store
        .update_hook_state(&id, HookState::Running)
        .await
        .expect("scheduled -> running");
    assert_eq!(store.get_hook(&id).await.unwrap().state, HookState::Running);

    let ran_at = now_iso();
    let next_at = now_iso();
    store
        .update_hook_run(&id, &ran_at, Some(&next_at))
        .await
        .expect("record run");
    let got = store.get_hook(&id).await.unwrap();
    assert_eq!(got.run_count, 1);
    assert_eq!(got.last_run_at.as_deref(), Some(ran_at.as_str()));
    assert_eq!(got.next_run_at.as_deref(), Some(next_at.as_str()));

    // Idempotent per run: repeating the same `last_run_at` (a retry after a
    // store error on an already-committed write) keeps `run_count` at 1 and
    // still applies the other columns; a new run timestamp bumps it.
    store
        .update_hook_run(&id, &ran_at, None)
        .await
        .expect("repeat run record");
    let got = store.get_hook(&id).await.unwrap();
    assert_eq!(got.run_count, 1);
    assert_eq!(got.next_run_at, None);
    let later_at = format!("{ran_at}-2");
    store
        .update_hook_run(&id, &later_at, Some(&next_at))
        .await
        .expect("second run record");
    let got = store.get_hook(&id).await.unwrap();
    assert_eq!(got.run_count, 2);
    assert_eq!(got.last_run_at.as_deref(), Some(later_at.as_str()));

    // Atomic expiry: one call flips state AND clears next_run_at together.
    store.expire_hook(&id).await.expect("atomic expiry");
    let got = store.get_hook(&id).await.unwrap();
    assert_eq!(got.state, HookState::Expired);
    assert_eq!(got.next_run_at, None);

    store
        .update_hook_next_run(&id, None)
        .await
        .expect("clear next run");
    assert_eq!(store.get_hook(&id).await.unwrap().next_run_at, None);

    store
        .update_hook_last_error(&id, Some("timeout after 5000ms"))
        .await
        .expect("set last error");
    store
        .update_hook_last_logs(&id, Some("checked 3 PRs\nall green"))
        .await
        .expect("set last logs");
    store
        .update_hook_last_state(&id, Some("{\"seen\":3}"))
        .await
        .expect("set last state");
    store
        .update_hook_state(&id, HookState::Evicted)
        .await
        .expect("running -> evicted");
    let got = store.get_hook(&id).await.unwrap();
    assert_eq!(got.state, HookState::Evicted);
    assert_eq!(got.last_error.as_deref(), Some("timeout after 5000ms"));
    assert_eq!(got.last_logs.as_deref(), Some("checked 3 PRs\nall green"));
    assert_eq!(got.last_state.as_deref(), Some("{\"seen\":3}"));

    store
        .update_hook_last_logs(&id, None)
        .await
        .expect("clear last logs");
    assert_eq!(store.get_hook(&id).await.unwrap().last_logs, None);

    store
        .update_hook_last_state(&id, None)
        .await
        .expect("clear last state");
    assert_eq!(store.get_hook(&id).await.unwrap().last_state, None);

    let missing = HookId("hook-missing".to_string());
    for err in [
        store
            .update_hook_state(&missing, HookState::Cancelled)
            .await
            .expect_err("state"),
        store
            .update_hook_run(&missing, &ran_at, None)
            .await
            .expect_err("run"),
        store
            .update_hook_next_run(&missing, None)
            .await
            .expect_err("next run"),
        store.expire_hook(&missing).await.expect_err("expire"),
        store
            .update_hook_last_error(&missing, None)
            .await
            .expect_err("last error"),
        store
            .update_hook_last_logs(&missing, None)
            .await
            .expect_err("last logs"),
        store
            .update_hook_last_state(&missing, None)
            .await
            .expect_err("last state"),
        store
            .sqlite()
            .delete_hook(&missing)
            .await
            .expect_err("delete"),
    ] {
        assert!(matches!(err, Error::NotFound(_)), "got {err:?}");
    }
}

/// `load_active_hooks` returns only `scheduled`/`running` rows (the boot
/// rehydration read), and `delete_hook` removes a row.
#[tokio::test]
async fn hook_load_active_and_delete() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let (ws, agent) = seed_hook_owner(&store).await;

    let states = [
        ("hook-sched", HookState::Scheduled),
        ("hook-run", HookState::Running),
        ("hook-disp", HookState::Dispatched),
        ("hook-evic", HookState::Evicted),
        ("hook-canc", HookState::Cancelled),
    ];
    for (id, state) in &states {
        let hook_id = HookId(id.to_string());
        store
            .insert_hook(&sample_hook(&hook_id, &ws, &agent, id))
            .await
            .expect("insert");
        store
            .update_hook_state(&hook_id, *state)
            .await
            .expect("set state");
    }

    let active = store.load_active_hooks().await.expect("load active");
    let mut ids: Vec<&str> = active.iter().map(|h| h.hook_id.0.as_str()).collect();
    ids.sort_unstable();
    assert_eq!(ids, vec!["hook-run", "hook-sched"]);

    store
        .sqlite()
        .delete_hook(&HookId("hook-sched".to_string()))
        .await
        .expect("delete");
    let active = store.load_active_hooks().await.expect("reload active");
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].hook_id.0, "hook-run");
}

/// Agent-flipped completion rows: dedup by primary key, oldest-first eviction
/// at the per-agent cap, cross-agent removal by task, and survival across a
/// store reopen (daemon restart).
#[tokio::test]
async fn agent_flipped_completion_record_dedup_cap_remove_and_reopen() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let agent_a = AgentId::from("agent-flip-a");
    let agent_b = AgentId::from("agent-flip-b");
    for id in [&agent_a, &agent_b] {
        store
            .insert_agent_session(&sample_agent_session(id, &ws))
            .await
            .expect("insert session");
    }

    // Dedup: re-recording the same pair keeps one row.
    let first = NoteId::from("task-first");
    store
        .record_agent_flipped_completion(&agent_a, &ws, &first, "2026-01-01T00:00:00Z")
        .await
        .expect("record");
    store
        .record_agent_flipped_completion(&agent_a, &ws, &first, "2026-01-01T00:00:01Z")
        .await
        .expect("re-record");
    assert_eq!(
        store
            .list_agent_flipped_completions(&agent_a)
            .await
            .expect("list"),
        vec![(ws.clone(), first.clone())]
    );

    // Cap: recording CAP more pairs evicts the oldest (`first`), leaving
    // exactly CAP rows with the newest present.
    for i in 0..crate::AGENT_FLIPPED_COMPLETIONS_CAP {
        store
            .record_agent_flipped_completion(
                &agent_a,
                &ws,
                &NoteId::from(format!("task-{i:02}")),
                &format!("2026-01-01T00:01:{i:02}Z"),
            )
            .await
            .expect("record capped");
    }
    let listed = store
        .list_agent_flipped_completions(&agent_a)
        .await
        .expect("list capped");
    assert_eq!(
        listed.len(),
        usize::try_from(crate::AGENT_FLIPPED_COMPLETIONS_CAP).expect("value fits in usize")
    );
    assert!(
        !listed.iter().any(|(_, n)| n == &first),
        "oldest row evicted at the cap"
    );
    assert_eq!(listed.last().unwrap().1, NoteId::from("task-49"));

    // Removal by task deletes the pair for EVERY recording agent.
    let shared = NoteId::from("task-00");
    store
        .record_agent_flipped_completion(&agent_b, &ws, &shared, "2026-01-01T00:02:00Z")
        .await
        .expect("record b");
    store
        .remove_agent_flipped_completions_for_task(&ws, &shared)
        .await
        .expect("remove");
    assert!(!store
        .list_agent_flipped_completions(&agent_a)
        .await
        .expect("list a")
        .iter()
        .any(|(_, n)| n == &shared));
    assert!(store
        .list_agent_flipped_completions(&agent_b)
        .await
        .expect("list b")
        .is_empty());

    // Reopen the store from the same path: rows persist across a restart.
    drop(store);
    let reopened = Store::open(&tmp.path).await.expect("reopen store");
    let listed = reopened
        .list_agent_flipped_completions(&agent_a)
        .await
        .expect("list after reopen");
    assert_eq!(
        listed.len(),
        usize::try_from(crate::AGENT_FLIPPED_COMPLETIONS_CAP).expect("value fits in usize") - 1
    );

    // Take (consume-on-stamp read): returns the rows oldest-first and
    // clears them — a second take is empty. Empty take is a no-op.
    let taken = reopened
        .take_agent_flipped_completions(&agent_a)
        .await
        .expect("take");
    assert_eq!(taken, listed);
    assert!(reopened
        .list_agent_flipped_completions(&agent_a)
        .await
        .expect("list after take")
        .is_empty());
    assert!(reopened
        .take_agent_flipped_completions(&agent_a)
        .await
        .expect("second take")
        .is_empty());

    // Deleting the recording agent's session cascades its flip rows via the
    // FK; other agents' rows are untouched.
    for (agent, note) in [(&agent_a, "task-keep"), (&agent_b, "task-doomed")] {
        reopened
            .record_agent_flipped_completion(
                agent,
                &ws,
                &NoteId::from(note),
                "2026-01-01T00:03:00Z",
            )
            .await
            .expect("record for cascade");
    }
    assert!(reopened
        .delete_agent_session(&ws, &agent_b)
        .await
        .expect("delete session"));
    assert!(reopened
        .list_agent_flipped_completions(&agent_b)
        .await
        .expect("list b after cascade")
        .is_empty());
    assert_eq!(
        reopened
            .list_agent_flipped_completions(&agent_a)
            .await
            .expect("list a after cascade"),
        vec![(ws.clone(), NoteId::from("task-keep"))]
    );
}

/// Batched `clear_stop_redeliveries` (intent-hq/monorepo#4130): one
/// statement deletes exactly the listed agents' payloads, an unlisted
/// agent's row survives, and an empty list is a no-op.
#[tokio::test]
async fn clear_stop_redeliveries_deletes_only_listed_agents() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let ids: Vec<AgentId> = (0..3)
        .map(|i| AgentId::from(format!("agent-4130-stop-{i}")))
        .collect();
    for id in &ids {
        store
            .insert_agent_session(&sample_agent_session(id, &ws))
            .await
            .expect("insert session");
        store
            .set_stop_redelivery(id, &json!({ "content": id.0 }), "2026-01-01T00:00:00Z")
            .await
            .expect("arm payload");
    }
    let armed = |rows: Vec<crate::stop_redelivery_repo::StopRedeliveryRow>| {
        rows.into_iter().map(|r| r.agent_id).collect::<Vec<_>>()
    };

    store
        .clear_stop_redeliveries(&[])
        .await
        .expect("empty clear");
    assert_eq!(
        armed(store.load_all_stop_redeliveries().await.expect("load")),
        ids,
        "empty list is a no-op"
    );

    store
        .clear_stop_redeliveries(&ids[..2])
        .await
        .expect("batched clear");
    assert_eq!(
        armed(store.load_all_stop_redeliveries().await.expect("load")),
        vec![ids[2].clone()],
        "only the listed agents' payloads are deleted"
    );

    // Re-clearing an already-cleared id alongside the survivor is fine.
    store
        .clear_stop_redeliveries(&[ids[0].clone(), ids[2].clone()])
        .await
        .expect("mixed clear");
    assert!(store
        .load_all_stop_redeliveries()
        .await
        .expect("load")
        .is_empty());
}

/// Batched `clear_advisory_wake_deliveries_for_children`
/// (intent-hq/monorepo#4130): one statement clears every marker whose CHILD
/// is a listed agent — a marker where a listed agent appears only as the
/// PARENT survives (it belongs to that parent's watch on some other child),
/// as does any pair not touching the list, and an empty list is a no-op.
#[tokio::test]
async fn clear_advisory_wake_deliveries_for_children_matches_child_side_only() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "WS", false))
        .await
        .expect("insert ws");
    let parent = AgentId::from("agent-4130-adv-parent");
    let child_a = AgentId::from("agent-4130-adv-child-a");
    let child_b = AgentId::from("agent-4130-adv-child-b");
    let other = AgentId::from("agent-4130-adv-other");
    for id in [&parent, &child_a, &child_b, &other] {
        store
            .insert_agent_session(&sample_agent_session(id, &ws))
            .await
            .expect("insert session");
    }
    let pairs = [
        (&parent, &child_a),
        (&parent, &child_b),
        // child_a as PARENT of `other`: must survive a clear listing child_a.
        (&child_a, &other),
        // Untouched by the list.
        (&other, &parent),
    ];
    for (p, c) in pairs {
        store
            .record_advisory_wake_delivery(p, c, "2026-01-01T00:00:00Z", &[])
            .await
            .expect("record marker");
    }
    let has = |p: &AgentId, c: &AgentId| {
        let (p, c) = (p.clone(), c.clone());
        let store = &store;
        async move { store.has_advisory_wake_delivery(&p, &c).await.expect("has") }
    };

    store
        .clear_advisory_wake_deliveries_for_children(&[])
        .await
        .expect("empty clear");
    for (p, c) in pairs {
        assert!(has(p, c).await, "empty list is a no-op: ({p:?}, {c:?})");
    }

    store
        .clear_advisory_wake_deliveries_for_children(&[child_a.clone(), child_b.clone()])
        .await
        .expect("batched clear");
    assert!(!has(&parent, &child_a).await, "child_a marker cleared");
    assert!(!has(&parent, &child_b).await, "child_b marker cleared");
    assert!(
        has(&child_a, &other).await,
        "a marker where the listed id is only the parent survives"
    );
    assert!(has(&other, &parent).await, "unrelated pair survives");
}

// ─── principals / membership / credentials (migration 0125) ────────────────

/// A fresh database has exactly one primary principal (GitHub identity
/// unlinked), and reopening the store neither re-mints nor rotates it.
#[tokio::test]
async fn primary_principal_is_minted_once() {
    let tmp = TempDb::new();
    let first = {
        let store = Store::open(&tmp.path).await.expect("open store");
        let p = store.get_primary_principal().await.expect("primary");
        assert!(p.is_primary);
        assert_eq!(p.github_user_id, None);
        assert_eq!(p.login, None);
        assert_eq!(store.list_principals().await.expect("list").len(), 1);
        store.close().await;
        p
    };
    let store = Store::open(&tmp.path).await.expect("reopen store");
    let again = store.get_primary_principal().await.expect("primary");
    assert_eq!(again, first, "reopen keeps the same primary principal");
    assert_eq!(store.list_principals().await.expect("list").len(), 1);

    // A second primary is rejected by the partial unique index.
    let dup = Principal {
        id: PrincipalId::new(),
        identity: None,
        github_user_id: None,
        login: None,
        display_name: None,
        avatar_url: None,
        is_primary: true,
        created_at: now_iso(),
        updated_at: now_iso(),
    };
    assert!(store.upsert_principal(&dup).await.is_err());
    assert_eq!(store.list_principals().await.expect("list").len(), 1);
}

/// Remove only 0144 objects before historical fixtures drop source columns.
/// Reopening runs the ordinary migration against the seeded legacy rows.
async fn rewind_repository_authority(store: &Store) {
    for kind in [
        "workspace",
        "principal",
        "workspace_member",
        "host_member",
        "credential",
    ] {
        for suffix in ["ai", "ad", "au"] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP TRIGGER repository_authority_{kind}_{suffix}"
            )))
            .execute(store.write_pool())
            .await
            .expect("drop 0144 source trigger");
        }
    }
    for sql in [
        // 0227's role trigger writes the revision table too (its migration
        // stays applied: the column it added is kept).
        "DROP TRIGGER IF EXISTS repository_authority_host_member_role_au",
        "DROP TRIGGER repository_authority_revision_no_delete",
        "DROP TRIGGER repository_authority_revision_no_reset",
        "DROP TRIGGER repository_authority_revision_monotonic",
        "DROP TABLE repository_authority_revision",
        "DELETE FROM _sqlx_migrations WHERE version = 144",
    ] {
        sqlx::query(sql)
            .execute(store.write_pool())
            .await
            .expect("rewind 0144 object");
    }
}

/// Remove derived 0134 state before a fixture rewinds its source schema. The
/// real migration must replay after the legacy rows have been seeded.
async fn rewind_sharing_projection(store: &Store) {
    for sql in [
        "DROP TRIGGER sharing_workspace_ai",
        "DROP TRIGGER sharing_member_ai",
        "DROP TRIGGER sharing_member_ad",
        "DROP TRIGGER sharing_member_au",
        "DROP TRIGGER sharing_host_member_ai",
        "DROP TRIGGER sharing_host_member_ad",
        "DROP TRIGGER sharing_host_member_au",
        "DROP TRIGGER sharing_invite_ai",
        "DROP TRIGGER sharing_invite_au",
        "DROP TRIGGER sharing_invite_seat_ai",
        "DROP TRIGGER sharing_invite_seat_ad",
        "DROP TABLE workspace_invite_seat",
        "DROP TABLE workspace_sharing_summary",
        "DELETE FROM _sqlx_migrations WHERE version = 134",
    ] {
        sqlx::query(sql)
            .execute(store.write_pool())
            .await
            .unwrap_or_else(|e| panic!("rewind `{sql}`: {e}"));
    }
}

/// Migration 0125 applies cleanly on an existing, populated database: after
/// rewinding to the 0124 schema with two workspaces present, reopening the
/// store mints the primary principal and makes it owner (and legacy author)
/// of every existing workspace.
#[tokio::test]
async fn principals_migration_backfills_existing_workspaces() {
    let tmp = TempDb::new();
    let ws_a = WorkspaceId::from("ws-mig-a");
    let ws_b = WorkspaceId::from("ws-mig-b");
    {
        let store = Store::open(&tmp.path).await.expect("open store");
        rewind_repository_authority(&store).await;
        rewind_sharing_projection(&store).await;
        // 0130 re-widens the recreated principal/invite tables; 0133 adds
        // host tables and triggers referencing principal. Rewind both before
        // removing the principal table, then let the real migrations replay.
        for sql in [
            "DELETE FROM _sqlx_migrations WHERE version IN (125, 126, 130, 133)",
            "DROP TABLE host_invite",
            "DROP TABLE host_member",
            "DROP TABLE principal_revocation",
            "DROP TABLE host_membership_state",
            "DROP INDEX workspace_invite_issuer_idx",
            "ALTER TABLE workspace_invite DROP COLUMN pin_identity_provider",
            "ALTER TABLE workspace_invite DROP COLUMN pin_instance_host",
            "ALTER TABLE workspace_invite DROP COLUMN pin_external_user_id",
            "DROP TRIGGER workspace_owner_default_ai",
            "DROP TABLE principal_credential",
            "DROP TABLE workspace_member",
            "DROP TABLE principal",
            "ALTER TABLE workspace DROP COLUMN owner_principal_id",
            "ALTER TABLE workspace DROP COLUMN legacy_author_principal_id",
        ] {
            sqlx::query(sql)
                .execute(store.write_pool())
                .await
                .unwrap_or_else(|e| panic!("rewind `{sql}`: {e}"));
        }
        store
            .insert_workspace(&sample_workspace(&ws_a, "A", false))
            .await
            .expect("insert a");
        store
            .insert_workspace(&sample_workspace(&ws_b, "B", true))
            .await
            .expect("insert b");
        store.close().await;
    }

    let store = Store::open(&tmp.path).await.expect("reopen applies 0125");
    let status = store.migration_status().await.expect("status");
    assert!(status.is_current(), "all migrations applied: {status:?}");
    let primary = store.get_primary_principal().await.expect("primary");
    assert_eq!(primary.identity, None, "0130 re-applied on the fresh table");
    for ws in [&ws_a, &ws_b] {
        assert_eq!(
            store
                .get_workspace_owner_principal_id(ws)
                .await
                .expect("owner"),
            Some(primary.id.clone()),
            "{ws} owner column backfilled"
        );
        let legacy: Option<String> =
            sqlx::query("SELECT legacy_author_principal_id FROM workspace WHERE id = ?")
                .bind(&ws.0)
                .fetch_one(store.read_pool())
                .await
                .expect("legacy author")
                .get(0);
        assert_eq!(legacy.as_deref(), Some(primary.id.as_str()));
        let members = store.list_workspace_members(ws).await.expect("members");
        assert_eq!(members.len(), 1, "{ws} has exactly the owner membership");
        assert_eq!(members[0].principal_id, primary.id);
        assert_eq!(members[0].role, WorkspaceRole::Owner);
        let summaries = store
            .workspace_membership_summaries(Some(&primary.id), std::slice::from_ref(ws))
            .await
            .expect("sharing projection replayed");
        assert_eq!(summaries[ws].member_count, 1);
        assert_eq!(summaries[ws].open_invite_count, 0);
    }
}

/// A workspace created after the migration gets the primary principal as
/// owner via the insert trigger, but no legacy author; deleting the
/// workspace cascades its memberships away.
#[tokio::test]
async fn new_workspace_defaults_owner_to_primary_principal() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let primary = store.get_primary_principal().await.expect("primary");
    let ws_id = WorkspaceId::from("ws-owner-default");
    store
        .insert_workspace(&sample_workspace(&ws_id, "Owned", false))
        .await
        .expect("insert");

    assert_eq!(
        store
            .get_workspace_owner_principal_id(&ws_id)
            .await
            .expect("owner"),
        Some(primary.id.clone())
    );
    let legacy: Option<String> =
        sqlx::query("SELECT legacy_author_principal_id FROM workspace WHERE id = ?")
            .bind(&ws_id.0)
            .fetch_one(store.read_pool())
            .await
            .expect("legacy author")
            .get(0);
    assert_eq!(
        legacy, None,
        "post-migration workspaces have no legacy author"
    );
    let members = store.list_workspace_members(&ws_id).await.expect("members");
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].role, WorkspaceRole::Owner);
    assert_eq!(members[0].principal_id, primary.id);

    store.delete_workspace(&ws_id).await.expect("delete");
    assert!(store
        .list_workspace_members(&ws_id)
        .await
        .expect("members")
        .is_empty());
    assert_eq!(
        store
            .get_workspace_owner_principal_id(&ws_id)
            .await
            .expect("owner"),
        None
    );
}

/// Principal upsert links a GitHub identity and refreshes the cached profile
/// without touching `is_primary`; lookup by GitHub id and by unknown id.
#[tokio::test]
async fn principal_upsert_links_github_identity() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let mut primary = store.get_primary_principal().await.expect("primary");
    assert!(store
        .find_principal_by_github_user_id(42)
        .await
        .expect("find")
        .is_none());

    primary.set_github_user_id(Some(42));
    primary.login = Some("octocat".to_string());
    primary.display_name = Some("The Octocat".to_string());
    primary.avatar_url = Some("https://avatars.example/42".to_string());
    primary.updated_at = "2026-02-02T00:00:00Z".to_string();
    store.upsert_principal(&primary).await.expect("upsert");

    let linked = store.get_principal(&primary.id).await.expect("get");
    assert_eq!(linked, primary);
    assert!(linked.is_primary, "upsert never clears the primary flag");
    assert_eq!(
        store
            .find_principal_by_github_user_id(42)
            .await
            .expect("find")
            .map(|p| p.id),
        Some(primary.id.clone())
    );

    let guest = Principal {
        id: PrincipalId::new(),
        identity: None,
        github_user_id: Some(7),
        login: Some("guest".to_string()),
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: now_iso(),
        updated_at: now_iso(),
    };
    store.upsert_principal(&guest).await.expect("insert guest");
    let listed = store.list_principals().await.expect("list");
    assert_eq!(listed.len(), 2);
    assert!(listed[0].is_primary, "primary sorts first");

    // A GitHub id already linked to another principal is rejected.
    let clash = Principal {
        github_user_id: Some(42),
        ..guest.clone()
    };
    assert!(store.upsert_principal(&clash).await.is_err());

    assert!(matches!(
        store.get_principal(&PrincipalId::from("missing")).await,
        Err(Error::NotFound(_))
    ));
}

/// Membership add is idempotent, role changes are scoped to the pair,
/// removal reports whether a row went away, unknown pairs surface as
/// `NotFound` on role change, and a workspace has exactly one owner
/// (migration `0126`): promoting a second member or adding a second owner
/// is `InvalidInput` while the primary remains owner.
#[tokio::test]
async fn workspace_membership_add_set_role_remove() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let primary = store.get_primary_principal().await.expect("primary");
    let ws_id = WorkspaceId::from("ws-members");
    let other_ws = WorkspaceId::from("ws-members-other");
    for ws in [&ws_id, &other_ws] {
        store
            .insert_workspace(&sample_workspace(ws, "M", false))
            .await
            .expect("insert ws");
    }
    let guest = Principal {
        id: PrincipalId::new(),
        identity: None,
        github_user_id: Some(7),
        login: Some("guest".to_string()),
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: now_iso(),
        updated_at: now_iso(),
    };
    store.upsert_principal(&guest).await.expect("insert guest");

    assert!(store
        .add_workspace_member(&ws_id, &guest.id, WorkspaceRole::Collaborator)
        .await
        .expect("add"));
    assert!(
        !store
            .add_workspace_member(&ws_id, &guest.id, WorkspaceRole::Owner)
            .await
            .expect("re-add"),
        "re-adding an existing member is a no-op"
    );
    let members = store.list_workspace_members(&ws_id).await.expect("members");
    assert_eq!(
        members
            .iter()
            .map(|m| (m.principal_id.clone(), m.role))
            .collect::<Vec<_>>(),
        vec![
            (primary.id.clone(), WorkspaceRole::Owner),
            (guest.id.clone(), WorkspaceRole::Collaborator),
        ],
        "owner first; re-add did not change the role"
    );
    assert_eq!(
        store
            .list_principal_memberships(&guest.id)
            .await
            .expect("memberships")
            .iter()
            .map(|m| m.workspace_id.clone())
            .collect::<Vec<_>>(),
        vec![ws_id.clone()]
    );

    assert_eq!(
        store
            .get_workspace_member_role(&ws_id, &guest.id)
            .await
            .expect("role"),
        Some(WorkspaceRole::Collaborator)
    );
    assert_eq!(
        store
            .get_workspace_member_role(&other_ws, &guest.id)
            .await
            .expect("role"),
        None
    );

    // Exactly one owner per workspace: the primary already owns it.
    assert!(matches!(
        store
            .set_workspace_member_role(&ws_id, &guest.id, WorkspaceRole::Owner)
            .await,
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        store
            .add_workspace_member(&other_ws, &guest.id, WorkspaceRole::Owner)
            .await,
        Err(Error::InvalidInput(_))
    ));
    let members = store.list_workspace_members(&ws_id).await.expect("members");
    assert_eq!(
        members
            .iter()
            .map(|m| (m.principal_id.clone(), m.role))
            .collect::<Vec<_>>(),
        vec![
            (primary.id.clone(), WorkspaceRole::Owner),
            (guest.id.clone(), WorkspaceRole::Collaborator),
        ],
        "rejected promotion left the roles untouched"
    );
    // A same-role update (collaborator → collaborator) is scoped to the pair.
    store
        .set_workspace_member_role(&ws_id, &guest.id, WorkspaceRole::Collaborator)
        .await
        .expect("no-op role update");
    assert_eq!(
        store
            .get_workspace_owner_principal_id(&ws_id)
            .await
            .expect("owner"),
        Some(primary.id.clone()),
        "the current owner stays mirrored while it still holds the owner role"
    );
    store
        .set_workspace_member_role(&ws_id, &primary.id, WorkspaceRole::Collaborator)
        .await
        .expect("demote primary");
    assert_eq!(
        store
            .get_workspace_owner_principal_id(&ws_id)
            .await
            .expect("owner"),
        None,
        "demoting the only owner clears the mirrored column"
    );
    // With the owner seat free the earlier refusal no longer applies.
    store
        .set_workspace_member_role(&ws_id, &guest.id, WorkspaceRole::Owner)
        .await
        .expect("promote guest");
    assert_eq!(
        store
            .get_workspace_owner_principal_id(&ws_id)
            .await
            .expect("owner"),
        Some(guest.id.clone()),
        "promoting a member into the free owner seat re-derives the column"
    );
    assert_eq!(
        store
            .list_workspace_members(&other_ws)
            .await
            .expect("other")
            .len(),
        1,
        "role change is scoped to the workspace"
    );
    assert_eq!(
        store
            .get_workspace_owner_principal_id(&other_ws)
            .await
            .expect("other owner"),
        Some(primary.id.clone()),
        "owner mirror is scoped to the workspace"
    );
    assert!(matches!(
        store
            .set_workspace_member_role(&other_ws, &guest.id, WorkspaceRole::Collaborator)
            .await,
        Err(Error::NotFound(_))
    ));

    // Unknown principal / workspace are rejected by the FKs.
    assert!(store
        .add_workspace_member(
            &ws_id,
            &PrincipalId::from("nobody"),
            WorkspaceRole::Collaborator
        )
        .await
        .is_err());
    assert!(store
        .add_workspace_member(
            &WorkspaceId::from("nowhere"),
            &guest.id,
            WorkspaceRole::Collaborator
        )
        .await
        .is_err());

    assert!(store
        .remove_workspace_member(&ws_id, &guest.id)
        .await
        .expect("remove"));
    assert!(!store
        .remove_workspace_member(&ws_id, &guest.id)
        .await
        .expect("remove again"));
    let members = store.list_workspace_members(&ws_id).await.expect("members");
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].principal_id, primary.id);
    assert_eq!(
        store
            .get_workspace_owner_principal_id(&ws_id)
            .await
            .expect("owner"),
        None,
        "removing the only owner clears the mirrored column"
    );
    store
        .set_workspace_member_role(&ws_id, &primary.id, WorkspaceRole::Owner)
        .await
        .expect("re-promote primary");
    assert_eq!(
        store
            .get_workspace_owner_principal_id(&ws_id)
            .await
            .expect("owner"),
        Some(primary.id.clone()),
        "promoting a member sets the mirrored column"
    );
    let outsider = Principal {
        id: PrincipalId::new(),
        identity: None,
        github_user_id: Some(8),
        login: Some("outsider".to_string()),
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: now_iso(),
        updated_at: now_iso(),
    };
    store
        .upsert_principal(&outsider)
        .await
        .expect("insert outsider");
    store
        .remove_workspace_member(&ws_id, &primary.id)
        .await
        .expect("remove primary");
    assert!(store
        .add_workspace_member(&ws_id, &outsider.id, WorkspaceRole::Owner)
        .await
        .expect("add owner"));
    assert_eq!(
        store
            .get_workspace_owner_principal_id(&ws_id)
            .await
            .expect("owner"),
        Some(outsider.id.clone()),
        "adding an owner member sets the mirrored column"
    );
}

/// Promoting a second member to `owner` never flips the mirrored
/// `workspace.owner_principal_id` away from the current owner, even when the
/// newcomer's `added_at` sorts before the current owner's. `added_at` mixes
/// the migration trigger's millisecond stamps with `now_iso()`'s nanosecond
/// ones, so two rows written in the same millisecond order arbitrarily; the
/// mirror must therefore prefer the current owner and only fall back to the
/// earliest-added row once the current owner loses the role
/// (intent-hq/intentd#1868). Under the one-owner index (migration `0126`)
/// the second promotion is refused outright, so the mirror stays on the
/// current owner and only moves once the seat is vacated and re-filled.
#[tokio::test]
async fn workspace_owner_mirror_keeps_current_owner_on_promotion() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let primary = store.get_primary_principal().await.expect("primary");
    let ws_id = WorkspaceId::from("ws-owner-tie");
    store
        .insert_workspace(&sample_workspace(&ws_id, "T", false))
        .await
        .expect("insert ws");
    let guest = Principal {
        id: PrincipalId::new(),
        identity: None,
        github_user_id: Some(9),
        login: Some("guest".to_string()),
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: now_iso(),
        updated_at: now_iso(),
    };
    store.upsert_principal(&guest).await.expect("insert guest");
    assert!(store
        .add_workspace_member(&ws_id, &guest.id, WorkspaceRole::Collaborator)
        .await
        .expect("add"));
    // Force the tie the wrong way: the guest's row now sorts before the
    // primary's regardless of how the two timestamps were formatted.
    sqlx::query(
        "UPDATE workspace_member SET added_at = '2000-01-01T00:00:00Z' \
         WHERE workspace_id = ? AND principal_id = ?",
    )
    .bind(&ws_id.0)
    .bind(&guest.id.0)
    .execute(store.write_pool())
    .await
    .expect("backdate guest");

    assert!(matches!(
        store
            .set_workspace_member_role(&ws_id, &guest.id, WorkspaceRole::Owner)
            .await,
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(
        store
            .get_workspace_owner_principal_id(&ws_id)
            .await
            .expect("owner"),
        Some(primary.id.clone()),
        "a refused second-owner promotion keeps the current owner mirrored"
    );

    store
        .set_workspace_member_role(&ws_id, &primary.id, WorkspaceRole::Collaborator)
        .await
        .expect("demote primary");
    assert_eq!(
        store
            .get_workspace_owner_principal_id(&ws_id)
            .await
            .expect("owner"),
        None,
        "once the current owner loses the role nothing is mirrored"
    );
    store
        .set_workspace_member_role(&ws_id, &guest.id, WorkspaceRole::Owner)
        .await
        .expect("promote guest");
    assert_eq!(
        store
            .get_workspace_owner_principal_id(&ws_id)
            .await
            .expect("owner"),
        Some(guest.id.clone()),
        "the backdated row is mirrored once it is the only owner"
    );
}

/// Migration `0126` applies on a database that already holds several owner
/// rows per workspace (the pre-index membership APIs allowed it): instead of
/// aborting on the unique index it keeps one owner — the primary principal
/// when present, else the earliest-added — demotes the rest to collaborator
/// (nobody loses membership), and then installs the index.
#[tokio::test]
async fn one_owner_migration_repairs_duplicate_owners_before_indexing() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let primary = store.get_primary_principal().await.expect("primary");
    let with_primary = WorkspaceId::from("ws-dup-primary");
    let without_primary = WorkspaceId::from("ws-dup-guests");
    for ws in [&with_primary, &without_primary] {
        store
            .insert_workspace(&sample_workspace(ws, "D", false))
            .await
            .expect("insert ws");
    }
    let guest = |login: &str| Principal {
        id: PrincipalId::from(format!("p-{login}")),
        identity: None,
        github_user_id: None,
        login: Some(login.to_string()),
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: now_iso(),
        updated_at: now_iso(),
    };
    let (early, late) = (guest("early"), guest("late"));
    for p in [&early, &late] {
        store.upsert_principal(p).await.expect("principal");
    }

    // Rewind to the pre-0126 shape and seed the duplicates the index forbids.
    sqlx::query("DROP INDEX workspace_member_owner_uq")
        .execute(store.write_pool())
        .await
        .expect("drop index");
    for (ws, principal, added_at) in [
        (&with_primary, &early.id, "2026-01-01T00:00:00Z"),
        (&with_primary, &late.id, "2026-01-03T00:00:00Z"),
        (&without_primary, &late.id, "2026-01-02T00:00:00Z"),
        (&without_primary, &early.id, "2026-01-01T00:00:00Z"),
    ] {
        sqlx::query(
            "INSERT INTO workspace_member (workspace_id, principal_id, role, added_at) \
             VALUES (?, ?, 'owner', ?)",
        )
        .bind(&ws.0)
        .bind(&principal.0)
        .bind(added_at)
        .execute(store.write_pool())
        .await
        .expect("seed duplicate owner");
    }
    // The trigger made the primary owner of `without_primary` too; take that
    // row away so the workspace has only guest owners.
    sqlx::query("DELETE FROM workspace_member WHERE workspace_id = ? AND principal_id = ?")
        .bind(&without_primary.0)
        .bind(&primary.id.0)
        .execute(store.write_pool())
        .await
        .expect("remove primary membership");

    sqlx::raw_sql(include_str!(
        "../migrations/0126_one_owner_per_workspace.sql"
    ))
    .execute(store.write_pool())
    .await
    .expect("0126 repairs the duplicates instead of aborting");

    let roles = |ws: &WorkspaceId| {
        let store = store.clone();
        let ws = ws.clone();
        async move {
            let mut members = store
                .list_workspace_members(&ws)
                .await
                .expect("members")
                .into_iter()
                .map(|m| (m.principal_id.0, m.role))
                .collect::<Vec<_>>();
            members.sort_by(|a, b| a.0.cmp(&b.0));
            members
        }
    };
    let mut expected = vec![
        ("p-early".to_string(), WorkspaceRole::Collaborator),
        ("p-late".to_string(), WorkspaceRole::Collaborator),
        (primary.id.0.clone(), WorkspaceRole::Owner),
    ];
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        roles(&with_primary).await,
        expected,
        "the primary principal keeps ownership; the others are demoted"
    );
    assert_eq!(
        roles(&without_primary).await,
        vec![
            ("p-early".to_string(), WorkspaceRole::Owner),
            ("p-late".to_string(), WorkspaceRole::Collaborator),
        ],
        "without the primary, the earliest-added owner is kept"
    );
    // The index is in place again: a second owner is refused.
    assert!(matches!(
        store
            .set_workspace_member_role(&without_primary, &late.id, WorkspaceRole::Owner)
            .await,
        Err(Error::InvalidInput(_))
    ));
}

/// `workspace_membership_summaries` is scoped to exactly the requested ids:
/// workspaces outside the selection (e.g. archived rows `workspace.list`
/// filters out) never appear, an empty selection issues no query, and the
/// viewer's role / member count are computed per selected row
/// (intent-hq/intentd#1868).
#[tokio::test]
async fn workspace_membership_summaries_scoped_to_requested_ids() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let primary = store.get_primary_principal().await.expect("primary");
    let selected = WorkspaceId::from("ws-summary-selected");
    let shared = WorkspaceId::from("ws-summary-shared");
    let archived = WorkspaceId::from("ws-summary-archived");
    for (ws, is_archived) in [(&selected, false), (&shared, false), (&archived, true)] {
        store
            .insert_workspace(&sample_workspace(ws, "S", is_archived))
            .await
            .expect("insert ws");
    }
    let guest = Principal {
        id: PrincipalId::new(),
        identity: None,
        github_user_id: Some(9),
        login: Some("guest".to_string()),
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: now_iso(),
        updated_at: now_iso(),
    };
    store.upsert_principal(&guest).await.expect("insert guest");
    assert!(store
        .add_workspace_member(&shared, &guest.id, WorkspaceRole::Collaborator)
        .await
        .expect("add"));

    assert!(
        store
            .workspace_membership_summaries(Some(&primary.id), &[])
            .await
            .expect("empty selection")
            .is_empty(),
        "an empty selection yields no summaries"
    );

    let map = store
        .workspace_membership_summaries(Some(&guest.id), &[selected.clone(), shared.clone()])
        .await
        .expect("summaries");
    let mut keys: Vec<&str> = map.keys().map(|id| id.0.as_str()).collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        vec![selected.0.as_str(), shared.0.as_str()],
        "only the requested workspaces are summarised; the archived row is absent"
    );
    let selected_summary = &map[&selected];
    assert_eq!(
        selected_summary.owner_principal_id,
        Some(primary.id.clone())
    );
    assert_eq!(selected_summary.member_count, 1);
    assert_eq!(selected_summary.my_role, None, "guest is not a member");
    let shared_summary = &map[&shared];
    assert_eq!(shared_summary.member_count, 2);
    assert_eq!(shared_summary.my_role, Some(WorkspaceRole::Collaborator));

    let one = store
        .workspace_membership_summaries(None, std::slice::from_ref(&archived))
        .await
        .expect("single");
    assert_eq!(
        one.len(),
        1,
        "an explicitly selected archived row is summarised"
    );
    assert_eq!(one[&archived].my_role, None, "no viewer, no role");
    assert!(
        store
            .workspace_membership_summaries(None, &[WorkspaceId::from("nowhere")])
            .await
            .expect("unknown")
            .is_empty(),
        "unknown ids produce no rows"
    );
}

/// Credentials are found by hash only, `touch` bumps `last_used_at` on
/// active rows, and revoke flips exactly once while keeping the row so a
/// replayed token reads as revoked rather than unknown.
#[tokio::test]
async fn principal_credential_insert_lookup_touch_revoke() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let primary = store.get_primary_principal().await.expect("primary");
    let hash = "a".repeat(64);
    let other_hash = "b".repeat(64);

    assert!(store
        .lookup_principal_credential(&hash)
        .await
        .expect("lookup")
        .is_none());
    let created = store
        .insert_principal_credential(&primary.id, &hash)
        .await
        .expect("insert");
    assert_eq!(created.principal_id, primary.id);
    assert!(created.is_active());
    assert!(
        store
            .insert_principal_credential(&primary.id, &hash)
            .await
            .is_err(),
        "duplicate hash rejected"
    );
    store
        .insert_principal_credential(&primary.id, &other_hash)
        .await
        .expect("insert second");

    let found = store
        .lookup_principal_credential(&hash)
        .await
        .expect("lookup")
        .expect("present");
    assert_eq!(found, created);
    assert!(store
        .lookup_principal_credential("not-a-hash")
        .await
        .expect("lookup")
        .is_none());

    assert!(store
        .touch_principal_credential(&hash)
        .await
        .expect("touch"));
    let touched = store
        .lookup_principal_credential(&hash)
        .await
        .expect("lookup")
        .expect("present");
    assert!(touched.last_used_at.is_some());

    assert!(store
        .revoke_principal_credential(&hash)
        .await
        .expect("revoke"));
    assert!(
        !store
            .revoke_principal_credential(&hash)
            .await
            .expect("revoke again"),
        "revoke is idempotent"
    );
    assert!(!store
        .revoke_principal_credential("unknown")
        .await
        .expect("revoke unknown"));
    let revoked = store
        .lookup_principal_credential(&hash)
        .await
        .expect("lookup")
        .expect("row kept after revoke");
    assert!(!revoked.is_active());
    assert!(revoked.revoked_at.is_some());
    assert!(
        !store
            .touch_principal_credential(&hash)
            .await
            .expect("touch revoked"),
        "revoked credentials are not touched"
    );

    let listed = store
        .list_principal_credentials(&primary.id)
        .await
        .expect("list");
    assert_eq!(listed.len(), 2);
    assert_eq!(listed.iter().filter(|c| c.is_active()).count(), 1);
    assert_eq!(
        listed
            .iter()
            .find(|c| c.is_active())
            .map(|c| c.token_hash.as_str()),
        Some(other_hash.as_str())
    );
}

/// `list_credentialed_guest_principals` (`principal.list`): a non-primary
/// principal is listed while at least one of its credentials is active and
/// exactly once regardless of how many it holds; the primary principal is
/// never listed even when credentialed; a principal with no credential, or
/// only revoked ones, is omitted — and reappears once a fresh credential is
/// minted. Rows come back oldest first.
#[tokio::test]
async fn list_credentialed_guest_principals_filters_primary_and_revoked() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let primary = store.get_primary_principal().await.expect("primary");
    store
        .insert_principal_credential(&primary.id, &"0".repeat(64))
        .await
        .expect("primary credential");
    assert!(
        store
            .list_credentialed_guest_principals()
            .await
            .expect("list")
            .is_empty(),
        "the primary principal is never a guest"
    );

    let guest = |login: &str, github_user_id: i64, created_at: &str| Principal {
        id: PrincipalId::new(),
        identity: Some(PrincipalIdentity::github(github_user_id)),
        github_user_id: Some(github_user_id),
        login: Some(login.to_string()),
        display_name: Some(format!("{login} name")),
        avatar_url: Some(format!("https://example.test/{login}.png")),
        is_primary: false,
        created_at: created_at.to_string(),
        updated_at: created_at.to_string(),
    };
    let older = guest("older", 1, "2026-01-01T00:00:00Z");
    let newer = guest("newer", 2, "2026-01-02T00:00:00Z");
    let uncredentialed = guest("never", 3, "2026-01-03T00:00:00Z");
    let revoked = guest("revoked", 4, "2026-01-04T00:00:00Z");
    for p in [&older, &newer, &uncredentialed, &revoked] {
        store.upsert_principal(p).await.expect("upsert");
    }
    // `older` holds two active credentials: still one row.
    for hash in [&"1".repeat(64), &"2".repeat(64)] {
        store
            .insert_principal_credential(&older.id, hash)
            .await
            .expect("older credential");
    }
    store
        .insert_principal_credential(&newer.id, &"3".repeat(64))
        .await
        .expect("newer credential");
    store
        .insert_principal_credential(&revoked.id, &"4".repeat(64))
        .await
        .expect("revoked credential");
    assert_eq!(
        store
            .revoke_all_principal_credentials(&revoked.id)
            .await
            .expect("revoke"),
        1
    );

    let listed = store
        .list_credentialed_guest_principals()
        .await
        .expect("list");
    assert_eq!(
        listed.iter().map(|p| p.id.clone()).collect::<Vec<_>>(),
        vec![older.id.clone(), newer.id.clone()],
        "{listed:?}"
    );
    assert_eq!(listed[0], older, "the full principal row is returned");

    // A fresh credential brings a revoked guest back.
    store
        .insert_principal_credential(&revoked.id, &"5".repeat(64))
        .await
        .expect("re-mint");
    let listed = store
        .list_credentialed_guest_principals()
        .await
        .expect("list");
    assert_eq!(
        listed.iter().map(|p| p.id.clone()).collect::<Vec<_>>(),
        vec![older.id, newer.id, revoked.id]
    );
}

/// `resolve_active_principal_credential` is the single-statement
/// resolve+touch behind the WSS bearer seam: an active hash resolves to its
/// principal and records the use; an unknown or revoked hash resolves to
/// `None` and leaves `last_used_at` untouched (intent-hq/intentd#1868).
#[tokio::test]
async fn resolve_active_principal_credential_touches_active_and_rejects_revoked() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let primary = store.get_primary_principal().await.expect("primary");
    let hash = "d".repeat(64);
    store
        .insert_principal_credential(&primary.id, &hash)
        .await
        .expect("insert");

    assert_eq!(
        store
            .resolve_active_principal_credential("unknown")
            .await
            .expect("resolve unknown"),
        None
    );
    assert_eq!(
        store
            .resolve_active_principal_credential(&hash)
            .await
            .expect("resolve active"),
        Some(primary.id.clone())
    );
    let touched = store
        .lookup_principal_credential(&hash)
        .await
        .expect("lookup")
        .expect("present");
    assert!(touched.last_used_at.is_some(), "resolve records the use");

    assert!(store
        .revoke_principal_credential(&hash)
        .await
        .expect("revoke"));
    assert_eq!(
        store
            .resolve_active_principal_credential(&hash)
            .await
            .expect("resolve revoked"),
        None,
        "a revoked credential never resolves"
    );
    let after = store
        .lookup_principal_credential(&hash)
        .await
        .expect("lookup")
        .expect("row kept after revoke");
    assert_eq!(
        after.last_used_at, touched.last_used_at,
        "a rejected resolve does not touch the row"
    );
}

/// Migration 0128 keeps the invite link secret next to its hash: a minted
/// row round-trips `secret` through insert / get / list, while a row shaped
/// like one minted before the column existed (no `secret`, as the `ALTER
/// TABLE … ADD COLUMN` leaves every pre-existing row) reads back `None` and
/// still lists as open — the plaintext is never required for the row to be
/// valid.
#[tokio::test]
async fn workspace_invite_secret_round_trips_and_legacy_rows_read_none() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "Invites", false))
        .await
        .expect("insert ws");
    let primary = store.get_primary_principal().await.expect("primary");
    let far = "2999-01-01T00:00:00.000Z".to_string();

    let minted = WorkspaceInvite {
        id: "inv-minted".to_string(),
        workspace_id: ws.clone(),
        secret_hash: "a".repeat(64),
        secret: Some("b".repeat(64)),
        created_by_principal_id: primary.id.clone(),
        pin_identity: None,
        pin_github_user_id: None,
        pin_login: None,
        created_at: "2020-01-01T00:00:00.000Z".to_string(),
        expires_at: far.clone(),
        redeemed_at: None,
        redeemed_by_principal_id: None,
        revoked_at: None,
        redemption_count: 0,
    };
    store
        .insert_workspace_invite(&minted)
        .await
        .expect("insert minted");
    let read = store
        .get_workspace_invite(&minted.id)
        .await
        .expect("get")
        .expect("present");
    assert_eq!(read, minted, "secret round-trips through the store");

    // A pre-0128 row: inserted without the `secret` column, exactly the shape
    // every row minted before the migration has afterwards.
    sqlx::query(
        "INSERT INTO workspace_invite (id, workspace_id, secret_hash, \
         created_by_principal_id, created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind("inv-legacy")
    .bind(&ws.0)
    .bind("c".repeat(64))
    .bind(&primary.id.0)
    .bind("2020-01-02T00:00:00.000Z")
    .bind(&far)
    .execute(store.write_pool())
    .await
    .expect("insert legacy-shaped row");
    let legacy = store
        .get_workspace_invite("inv-legacy")
        .await
        .expect("get legacy")
        .expect("present");
    assert_eq!(legacy.secret, None, "a pre-0128 row has no stored secret");
    assert_eq!(legacy.secret_hash, "c".repeat(64));

    let open = store.list_open_workspace_invites(&ws).await.expect("list");
    let ids: Vec<&str> = open.iter().map(|i| i.id.as_str()).collect();
    assert_eq!(
        ids,
        vec!["inv-minted", "inv-legacy"],
        "both rows list as open"
    );
    assert_eq!(open[0].secret.as_deref(), Some("b".repeat(64).as_str()));
    assert_eq!(open[1].secret, None);
}

fn guest_invite(id: &str, ws: &WorkspaceId, by: &PrincipalId) -> WorkspaceInvite {
    WorkspaceInvite {
        id: id.to_string(),
        workspace_id: ws.clone(),
        secret_hash: format!("{id:0>64}"),
        secret: None,
        created_by_principal_id: by.clone(),
        pin_identity: None,
        pin_github_user_id: None,
        pin_login: None,
        created_at: now_iso(),
        expires_at: "2999-01-01T00:00:00.000Z".to_string(),
        redeemed_at: None,
        redeemed_by_principal_id: None,
        revoked_at: None,
        redemption_count: 0,
    }
}

fn guest_identity(github_user_id: i64) -> Principal {
    Principal {
        id: PrincipalId::new(),
        identity: None,
        github_user_id: Some(github_user_id),
        login: Some(format!("guest-{github_user_id}")),
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: now_iso(),
        updated_at: now_iso(),
    }
}

/// `count_workspace_guests` counts collaborators (never the owner) and open
/// invites (never revoked / expired ones, nor a redeemed pinned one; a
/// redeemed unpinned invite is reusable and still open), per workspace.
#[tokio::test]
async fn count_workspace_guests_counts_collaborators_and_open_invites() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    let other = WorkspaceId::new();
    for id in [&ws, &other] {
        store
            .insert_workspace(&sample_workspace(id, "Guests", false))
            .await
            .expect("insert ws");
    }
    let primary = store.get_primary_principal().await.expect("primary").id;
    assert_eq!(
        store.count_workspace_guests(&ws).await.expect("count"),
        crate::WorkspaceGuestCount::default(),
        "the owner is not a guest"
    );

    let guest = guest_identity(77);
    store.upsert_principal(&guest).await.expect("principal");
    store
        .add_workspace_member(&ws, &guest.id, WorkspaceRole::Collaborator)
        .await
        .expect("member");
    for id in [
        "open-1", "open-2", "revoked", "redeemed", "reused", "expired",
    ] {
        let mut invite = guest_invite(id, &ws, &primary);
        if id == "redeemed" {
            invite.pin_github_user_id = Some(77);
            invite.pin_login = Some("guest-77".to_string());
        }
        store
            .insert_workspace_invite(&invite)
            .await
            .expect("insert invite");
    }
    store
        .insert_workspace_invite(&guest_invite("elsewhere", &other, &primary))
        .await
        .expect("insert invite");
    assert!(store
        .revoke_workspace_invite("revoked")
        .await
        .expect("revoke"));
    assert!(store
        .redeem_workspace_invite("redeemed", &guest.id)
        .await
        .expect("redeem"));
    assert!(
        !store
            .redeem_workspace_invite("redeemed", &guest.id)
            .await
            .expect("redeem again"),
        "a pinned invite is single-use"
    );
    assert!(store
        .redeem_workspace_invite("reused", &guest.id)
        .await
        .expect("redeem reusable"));
    assert!(
        store
            .redeem_workspace_invite("reused", &guest.id)
            .await
            .expect("redeem reusable again"),
        "an unpinned invite stays open across redemptions"
    );
    let reused = store
        .get_workspace_invite("reused")
        .await
        .expect("get")
        .expect("row");
    assert!(reused.is_reusable());
    assert_eq!(reused.redemption_count, 2);
    assert!(reused.is_open_at(&now_iso()));
    let redeemed = store
        .get_workspace_invite("redeemed")
        .await
        .expect("get")
        .expect("row");
    assert!(!redeemed.is_reusable());
    assert_eq!(redeemed.redemption_count, 1);
    assert!(!redeemed.is_open_at(&now_iso()));
    sqlx::query("UPDATE workspace_invite SET expires_at = '2000-01-01T00:00:00.000Z' WHERE id = ?")
        .bind("expired")
        .execute(store.write_pool())
        .await
        .expect("expire");

    let counted = store.count_workspace_guests(&ws).await.expect("count");
    assert_eq!(
        counted,
        crate::WorkspaceGuestCount {
            collaborators: 1,
            open_invites: 3,
        }
    );
    assert_eq!(counted.committed(), 4);
    let open_ids: Vec<String> = store
        .list_open_workspace_invites(&ws)
        .await
        .expect("list")
        .into_iter()
        .map(|i| i.id)
        .collect();
    assert_eq!(open_ids, ["open-1", "open-2", "reused"]);
    assert_eq!(
        store.count_workspace_guests(&other).await.expect("count"),
        crate::WorkspaceGuestCount {
            collaborators: 0,
            open_invites: 1,
        }
    );
}

/// An unpinned invite redeemed BEFORE migration 0129 was single-use when its
/// owner shared it and must stay exhausted after the upgrade: the migration
/// closes it (revoked at its redemption instant) so it neither lists as open
/// nor admits another join, while a pinned redeemed row and a never-redeemed
/// unpinned row are left alone. Fresh DBs run the migration against an empty
/// table, so seed the pre-0129 shapes and re-execute the migration's embedded
/// UPDATEs (ALTER skipped) — twice, since a second pass over the same
/// pre-upgrade state must change nothing more.
#[tokio::test]
async fn invite_reusable_migration_keeps_pre_upgrade_redeemed_links_exhausted() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "Invites", false))
        .await
        .expect("insert ws");
    let primary = store.get_primary_principal().await.expect("primary").id;
    let guest = guest_identity(77);
    store.upsert_principal(&guest).await.expect("principal");
    let redeemed_at = "2026-01-01T00:00:00.000Z";

    for id in ["pre-unpinned", "pre-pinned", "pre-open"] {
        let mut invite = guest_invite(id, &ws, &primary);
        if id == "pre-pinned" {
            invite.pin_github_user_id = Some(77);
            invite.pin_login = Some("guest-77".to_string());
        }
        if id != "pre-open" {
            invite.redeemed_at = Some(redeemed_at.to_string());
            invite.redeemed_by_principal_id = Some(guest.id.clone());
        }
        store
            .insert_workspace_invite(&invite)
            .await
            .expect("insert invite");
    }

    let migration = crate::MIGRATOR
        .migrations
        .iter()
        .find(|m| m.version == 129)
        .expect("migration 0129 present");
    let sql: String = migration
        .sql
        .as_str()
        .lines()
        .filter(|l| !l.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    let replay = || async {
        for statement in sql.split(';') {
            let body = statement.trim();
            if body.is_empty() || body.starts_with("ALTER TABLE") {
                continue;
            }
            sqlx::query(sqlx::AssertSqlSafe(body))
                .execute(store.write_pool())
                .await
                .expect("run migration statement");
        }
    };
    replay().await;
    replay().await;

    let store_ref = &store;
    let read = |id: &'static str| async move {
        store_ref
            .get_workspace_invite(id)
            .await
            .expect("get")
            .expect("row")
    };
    let pre_unpinned = read("pre-unpinned").await;
    assert_eq!(
        pre_unpinned.revoked_at.as_deref(),
        Some(redeemed_at),
        "a pre-upgrade redeemed unpinned link is closed at its redemption instant"
    );
    assert_eq!(pre_unpinned.redemption_count, 1);
    assert!(!pre_unpinned.is_open_at(&now_iso()));
    let pre_pinned = read("pre-pinned").await;
    assert_eq!(pre_pinned.revoked_at, None, "a pinned row is left alone");
    assert_eq!(pre_pinned.redemption_count, 1);
    assert!(!pre_pinned.is_open_at(&now_iso()));
    let pre_open = read("pre-open").await;
    assert_eq!(pre_open.revoked_at, None);
    assert_eq!(pre_open.redemption_count, 0);
    assert!(pre_open.is_open_at(&now_iso()));

    let open_ids: Vec<String> = store
        .list_open_workspace_invites(&ws)
        .await
        .expect("list")
        .into_iter()
        .map(|i| i.id)
        .collect();
    assert_eq!(open_ids, ["pre-open"]);
    assert_eq!(
        store
            .join_workspace_by_invite(
                "pre-unpinned",
                &ws,
                &guest_identity(78),
                crate::HostJoinCredential::Proof {
                    token_hash: "cred-78",
                    authorization_generation: 0
                },
                8
            )
            .await
            .expect("join"),
        crate::InviteJoinOutcome::Closed,
        "a pre-upgrade redeemed unpinned link admits nobody"
    );
    assert!(matches!(
        store
            .join_workspace_by_invite(
                "pre-open",
                &ws,
                &guest_identity(78),
                crate::HostJoinCredential::Proof {
                    token_hash: "cred-78",
                    authorization_generation: 0
                },
                8
            )
            .await
            .expect("join"),
        crate::InviteJoinOutcome::Joined(_)
    ));
    // Redeemed under the reusable rule (after the upgrade): stays open.
    let pre_open = read("pre-open").await;
    assert_eq!(pre_open.revoked_at, None);
    assert_eq!(pre_open.redemption_count, 1);
    assert!(pre_open.is_open_at(&now_iso()));
}

/// Migration 0130 backfills the identity triple on a populated database
/// without loss: after rewinding to the 0129 schema and seeding principals
/// and a pinned invite with `github_user_id` only, reopening the store
/// applies the migration and every row resolves to the same principal id by
/// the triple and by `github_user_id` (which stays populated), an unlinked
/// row stays unlinked, the pin gains its triple, the partial unique index
/// rejects a duplicate triple, and a gitlab triple carrying the same numeric
/// id as a github one is a distinct, coexisting principal.
#[tokio::test]
async fn principal_identity_migration_backfills_github_rows() {
    let tmp = TempDb::new();
    let ws = WorkspaceId::from("ws-identity-mig");
    let seeded: [(&str, i64); 3] = [("p-octo", 583_231), ("p-hub", 42), ("p-mona", 7)];
    {
        let store = Store::open(&tmp.path).await.expect("open store");
        let primary = store.get_primary_principal().await.expect("primary").id;
        rewind_repository_authority(&store).await;
        rewind_sharing_projection(&store).await;
        for sql in [
            "DELETE FROM _sqlx_migrations WHERE version = 130",
            "DROP INDEX principal_identity_uq",
            "ALTER TABLE principal DROP COLUMN identity_provider",
            "ALTER TABLE principal DROP COLUMN instance_host",
            "ALTER TABLE principal DROP COLUMN external_user_id",
            "ALTER TABLE workspace_invite DROP COLUMN pin_identity_provider",
            "ALTER TABLE workspace_invite DROP COLUMN pin_instance_host",
            "ALTER TABLE workspace_invite DROP COLUMN pin_external_user_id",
        ] {
            sqlx::query(sql)
                .execute(store.write_pool())
                .await
                .unwrap_or_else(|e| panic!("rewind `{sql}`: {e}"));
        }
        store
            .insert_workspace(&sample_workspace(&ws, "Identity", false))
            .await
            .expect("insert ws");
        for (id, github_user_id) in seeded {
            sqlx::query(
                "INSERT INTO principal (id, github_user_id, login, is_primary, created_at, \
                 updated_at) VALUES (?, ?, ?, 0, ?, ?)",
            )
            .bind(id)
            .bind(github_user_id)
            .bind(format!("login-{github_user_id}"))
            .bind(now_iso())
            .bind(now_iso())
            .execute(store.write_pool())
            .await
            .expect("seed pre-0130 principal");
        }
        for (id, pin) in [("inv-pinned", Some(42_i64)), ("inv-open", None)] {
            sqlx::query(
                "INSERT INTO workspace_invite (id, workspace_id, secret_hash, \
                 created_by_principal_id, pin_github_user_id, pin_login, created_at, \
                 expires_at, redemption_count) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0)",
            )
            .bind(id)
            .bind(&ws.0)
            .bind(format!("{id:0>64}"))
            .bind(&primary.0)
            .bind(pin)
            .bind(pin.map(|_| "login-42"))
            .bind(now_iso())
            .bind("2999-01-01T00:00:00.000Z")
            .execute(store.write_pool())
            .await
            .expect("seed pre-0130 invite");
        }
        store.close().await;
    }

    let store = Store::open(&tmp.path).await.expect("reopen applies 0130");
    let status = store.migration_status().await.expect("status");
    assert!(status.is_current(), "all migrations applied: {status:?}");

    for (id, github_user_id) in seeded {
        let expected = PrincipalIdentity::github(github_user_id);
        let row = store
            .get_principal(&PrincipalId::from(id))
            .await
            .expect("get");
        assert_eq!(
            row.identity,
            Some(expected.clone()),
            "{id} triple backfilled"
        );
        assert_eq!(
            row.github_user_id,
            Some(github_user_id),
            "{id} keeps github_user_id"
        );
        let by_identity = store
            .find_principal_by_identity(&expected)
            .await
            .expect("find by identity")
            .map(|p| p.id);
        let by_github = store
            .find_principal_by_github_user_id(github_user_id)
            .await
            .expect("find by github id")
            .map(|p| p.id);
        assert_eq!(
            by_identity,
            Some(PrincipalId::from(id)),
            "{id} resolves by triple"
        );
        assert_eq!(by_identity, by_github, "{id}: both lookups agree");
    }
    let primary = store.get_primary_principal().await.expect("primary");
    assert_eq!(primary.identity, None, "an unlinked row gains no triple");
    assert_eq!(primary.github_user_id, None);

    let pinned = store
        .get_workspace_invite("inv-pinned")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(pinned.pin_identity, Some(PrincipalIdentity::github(42)));
    assert_eq!(pinned.pin_github_user_id, Some(42));
    assert!(!pinned.is_reusable());
    let open = store
        .get_workspace_invite("inv-open")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(open.pin_identity, None);
    assert!(open.is_reusable());
    assert_eq!(
        store
            .count_workspace_guests(&ws)
            .await
            .expect("sharing projection replayed"),
        crate::WorkspaceGuestCount {
            collaborators: 0,
            open_invites: 2
        }
    );

    // The partial unique index rejects a second row with the same triple,
    // whether it is given as the triple or as the bare github id.
    let mut dup = guest_identity(42);
    assert!(
        store.upsert_principal(&dup).await.is_err(),
        "duplicate github_user_id 42 refused"
    );
    dup.github_user_id = None;
    dup.identity = Some(PrincipalIdentity::github(42));
    assert!(
        store.upsert_principal(&dup).await.is_err(),
        "duplicate github triple refused"
    );

    // A gitlab account with the same numeric id is a different principal.
    let gitlab_identity = PrincipalIdentity {
        provider: "gitlab".to_string(),
        host: "gitlab.com".to_string(),
        external_user_id: "42".to_string(),
    };
    let gitlab = Principal {
        id: PrincipalId::from("p-gitlab-42"),
        identity: Some(gitlab_identity.clone()),
        github_user_id: None,
        login: Some("lab".to_string()),
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: now_iso(),
        updated_at: now_iso(),
    };
    store
        .upsert_principal(&gitlab)
        .await
        .expect("gitlab coexists");
    let stored = store.get_principal(&gitlab.id).await.expect("get gitlab");
    assert_eq!(stored, gitlab, "a non-github triple gets no github_user_id");
    assert_eq!(
        store
            .find_principal_by_identity(&gitlab_identity)
            .await
            .expect("find")
            .map(|p| p.id),
        Some(gitlab.id.clone())
    );
    assert_eq!(
        store
            .find_principal_by_github_user_id(42)
            .await
            .expect("find")
            .map(|p| p.id),
        Some(PrincipalId::from("p-hub")),
        "the github lookup still names the github principal"
    );

    // The join transaction resolves by the triple too: a gitlab identity
    // with numeric id 42 mints its own principal rather than reusing p-hub.
    let mut invite = guest_invite("inv-join", &ws, &primary.id);
    invite.pin_identity = Some(gitlab_identity.clone());
    store
        .insert_workspace_invite(&invite)
        .await
        .expect("insert invite");
    let joined = store
        .join_workspace_by_invite(
            "inv-join",
            &ws,
            &gitlab,
            crate::HostJoinCredential::Proof {
                token_hash: "cred-lab",
                authorization_generation: 0,
            },
            8,
        )
        .await
        .expect("join");
    assert!(
        matches!(joined, crate::InviteJoinOutcome::Joined(_)),
        "gitlab join refused: {joined:?}"
    );
    let members: Vec<PrincipalId> = store
        .list_workspace_members(&ws)
        .await
        .expect("members")
        .into_iter()
        .map(|m| m.principal_id)
        .collect();
    assert!(members.contains(&gitlab.id), "{members:?}");
    assert!(
        !members.contains(&PrincipalId::from("p-hub")),
        "{members:?}"
    );
}

/// The join transaction refuses a new collaborator once the workspace holds
/// `max_guests` of them, writes nothing (the invite stays open, no principal
/// or credential row lands), still admits an account that is already a
/// member (a re-join takes no seat), and — under `BEGIN IMMEDIATE` — never
/// lets two concurrent joins for the last seat both commit.
#[tokio::test]
async fn join_workspace_by_invite_enforces_the_guest_cap_in_transaction() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "Capped", false))
        .await
        .expect("insert ws");
    let primary = store.get_primary_principal().await.expect("primary").id;
    let join = |store: Store, invite: &str, ws: WorkspaceId, github_user_id: i64, cap: u32| {
        let invite = invite.to_string();
        async move {
            store
                .join_workspace_by_invite(
                    &invite,
                    &ws,
                    &guest_identity(github_user_id),
                    crate::HostJoinCredential::Proof {
                        token_hash: &format!("cred-{invite}-{github_user_id}"),
                        authorization_generation: 0,
                    },
                    cap,
                )
                .await
                .expect("join")
        }
    };

    // Cap 0: nothing joins, the invite stays open, no rows land.
    store
        .insert_workspace_invite(&guest_invite("closed-door", &ws, &primary))
        .await
        .expect("insert invite");
    let before = store.count_principals().await.expect("count");
    assert_eq!(
        join(store.clone(), "closed-door", ws.clone(), 1, 0).await,
        crate::InviteJoinOutcome::WorkspaceFull
    );
    assert_eq!(store.count_principals().await.expect("count"), before);
    assert!(
        store
            .get_workspace_invite("closed-door")
            .await
            .expect("get")
            .expect("row")
            .redeemed_at
            .is_none(),
        "a refused join leaves the invite open"
    );
    assert_eq!(
        store
            .lookup_principal_credential("cred-closed-door-1")
            .await
            .expect("lookup"),
        None
    );

    // Cap 1: the first seat is taken, the second refused, a re-join of the
    // seated account (fresh credential) is not a new guest.
    let first = join(store.clone(), "closed-door", ws.clone(), 1, 1).await;
    let crate::InviteJoinOutcome::Joined(seated) = first else {
        panic!("expected a join, got {first:?}");
    };
    store
        .insert_workspace_invite(&guest_invite("second", &ws, &primary))
        .await
        .expect("insert invite");
    assert_eq!(
        join(store.clone(), "second", ws.clone(), 2, 1).await,
        crate::InviteJoinOutcome::WorkspaceFull
    );
    assert_eq!(
        join(store.clone(), "second", ws.clone(), 1, 1).await,
        crate::InviteJoinOutcome::Rejoined(
            store.get_principal(&seated.id).await.expect("principal")
        ),
        "an already-seated account re-joins without a new seat, reported as a re-join"
    );
    let second = store
        .get_workspace_invite("second")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(
        second.redeemed_by_principal_id.as_ref(),
        Some(&seated.id),
        "the re-join is stamped as the last redemption"
    );
    assert_eq!(
        second.redemption_count, 0,
        "a member's re-join creates no membership and is not counted"
    );
    assert!(
        second.is_open_at(&now_iso()),
        "an unpinned invite stays open after a redemption"
    );
    assert_eq!(
        store
            .get_workspace_invite("closed-door")
            .await
            .expect("get")
            .expect("row")
            .redemption_count,
        1,
        "the first seat's join is one counted redemption"
    );
    // A pinned invite is single-use: the same re-join closes it.
    let mut pinned = guest_invite("pinned", &ws, &primary);
    pinned.pin_github_user_id = Some(1);
    pinned.pin_login = Some("guest-1".to_string());
    store
        .insert_workspace_invite(&pinned)
        .await
        .expect("insert invite");
    assert_eq!(
        join(store.clone(), "pinned", ws.clone(), 1, 1).await,
        crate::InviteJoinOutcome::Rejoined(
            store.get_principal(&seated.id).await.expect("principal")
        ),
    );
    assert_eq!(
        join(store.clone(), "pinned", ws.clone(), 1, 1).await,
        crate::InviteJoinOutcome::Closed,
        "the re-join consumed the pinned invite"
    );

    // Race for the last seat: cap 2 with one seated collaborator and many
    // concurrent joins on distinct invites — exactly one more commits.
    let mut handles = Vec::new();
    for n in 0..8 {
        let id = format!("race-{n}");
        store
            .insert_workspace_invite(&guest_invite(&id, &ws, &primary))
            .await
            .expect("insert invite");
        handles.push(tokio::spawn(join(
            store.clone(),
            &id,
            ws.clone(),
            100 + n,
            2,
        )));
    }
    let mut joined = 0;
    let mut full = 0;
    for h in handles {
        match h.await.expect("task") {
            crate::InviteJoinOutcome::Joined(_) => joined += 1,
            crate::InviteJoinOutcome::Rejoined(_) => {
                panic!("a first join was reported as a re-join")
            }
            crate::InviteJoinOutcome::WorkspaceFull => full += 1,
            crate::InviteJoinOutcome::Closed => panic!("an open invite was reported closed"),
            crate::InviteJoinOutcome::CredentialInvalid => {
                panic!("a join without a presented credential refused one")
            }
            crate::InviteJoinOutcome::OwnerSelfJoin => {
                panic!("a guest account was taken for the primary principal")
            }
            crate::InviteJoinOutcome::WorkspaceArchived => {
                panic!("an active workspace was reported archived")
            }
            crate::InviteJoinOutcome::AccessRevoked | crate::InviteJoinOutcome::PinMismatch => {
                panic!("unexpected admission refusal")
            }
        }
    }
    assert_eq!((joined, full), (1, 7));
    assert_eq!(
        store.count_workspace_guests(&ws).await.expect("count"),
        crate::WorkspaceGuestCount {
            collaborators: 2,
            open_invites: 10,
        },
        "refused joins leave their invites open, and unpinned redeemed ones stay open too"
    );
}

/// `add_workspace_collaborator_within_cap` spends the committed seats
/// (collaborators plus open invites) inside its own `BEGIN IMMEDIATE`
/// transaction: a full workspace is refused with nothing written, a seated
/// principal is `AlreadyMember` past the cap, an open invite reserves a
/// seat against a direct add, and a race of concurrent adds for the last
/// seat — interleaved with joins for it — never overshoots the cap.
#[tokio::test]
async fn add_workspace_collaborator_within_cap_is_atomic() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "Capped", false))
        .await
        .expect("insert ws");
    let primary = store.get_primary_principal().await.expect("primary").id;
    let guests: Vec<Principal> = (1..=12).map(guest_identity).collect();
    for g in &guests {
        store.upsert_principal(g).await.expect("guest");
        store
            .insert_principal_credential(&g.id, &format!("cred-{}", g.id.0))
            .await
            .expect("guest credential");
    }

    // Cap 0: refused, no row.
    assert_eq!(
        store
            .add_workspace_collaborator_within_cap(&ws, &guests[0].id, 0)
            .await
            .expect("add"),
        crate::CollaboratorAddOutcome::WorkspaceFull
    );
    assert_eq!(
        store
            .get_workspace_member_role(&ws, &guests[0].id)
            .await
            .expect("role"),
        None
    );
    // Cap 1: seated; a second add of the same principal is idempotent even
    // past the cap; a different guest is refused.
    assert_eq!(
        store
            .add_workspace_collaborator_within_cap(&ws, &guests[0].id, 1)
            .await
            .expect("add"),
        crate::CollaboratorAddOutcome::Added
    );
    assert_eq!(
        store
            .get_workspace_member_role(&ws, &guests[0].id)
            .await
            .expect("role"),
        Some(WorkspaceRole::Collaborator)
    );
    assert_eq!(
        store
            .add_workspace_collaborator_within_cap(&ws, &guests[0].id, 1)
            .await
            .expect("add"),
        crate::CollaboratorAddOutcome::AlreadyMember
    );
    assert_eq!(
        store
            .add_workspace_collaborator_within_cap(&ws, &guests[1].id, 1)
            .await
            .expect("add"),
        crate::CollaboratorAddOutcome::WorkspaceFull
    );
    // The owner is a member too, but holds no per-principal credential: the
    // credential predicate is evaluated first, so it is `NoActiveCredential`
    // (the service refuses the primary principal before reaching the store);
    // never a second row either way.
    assert_eq!(
        store
            .add_workspace_collaborator_within_cap(&ws, &primary, 5)
            .await
            .expect("add"),
        crate::CollaboratorAddOutcome::NoActiveCredential
    );
    assert_eq!(
        store
            .get_workspace_member_role(&ws, &primary)
            .await
            .expect("role"),
        Some(WorkspaceRole::Owner)
    );
    // An open invite reserves a seat against a direct add (cap 2 with one
    // collaborator and one open invite is full); revoking it frees the seat.
    store
        .insert_workspace_invite(&guest_invite("reserved", &ws, &primary))
        .await
        .expect("insert invite");
    assert_eq!(
        store
            .add_workspace_collaborator_within_cap(&ws, &guests[1].id, 2)
            .await
            .expect("add"),
        crate::CollaboratorAddOutcome::WorkspaceFull
    );
    store
        .revoke_workspace_invite("reserved")
        .await
        .expect("revoke");
    assert_eq!(
        store
            .add_workspace_collaborator_within_cap(&ws, &guests[1].id, 2)
            .await
            .expect("add"),
        crate::CollaboratorAddOutcome::Added
    );

    // Race for the last seat: cap 3 with two seated collaborators, eight
    // concurrent direct adds of distinct guests — exactly one more commits.
    let mut handles = Vec::new();
    for g in &guests[2..10] {
        let store = store.clone();
        let ws = ws.clone();
        let id = g.id.clone();
        handles.push(tokio::spawn(async move {
            store
                .add_workspace_collaborator_within_cap(&ws, &id, 3)
                .await
                .expect("add")
        }));
    }
    let mut added = 0;
    let mut full = 0;
    for h in handles {
        match h.await.expect("task") {
            crate::CollaboratorAddOutcome::Added => added += 1,
            crate::CollaboratorAddOutcome::WorkspaceFull => full += 1,
            crate::CollaboratorAddOutcome::AlreadyMember => {
                panic!("a first add was reported as already seated")
            }
            crate::CollaboratorAddOutcome::NoActiveCredential => {
                panic!("a credentialed guest was refused for its credential")
            }
            crate::CollaboratorAddOutcome::WorkspaceArchived => {
                panic!("an active workspace was reported archived")
            }
        }
    }
    assert_eq!((added, full), (1, 7));
    assert_eq!(
        store.count_workspace_guests(&ws).await.expect("count"),
        crate::WorkspaceGuestCount {
            collaborators: 3,
            open_invites: 0,
        }
    );

    // Adds racing joins for one seat (cap 4 with three seated): the open
    // invite reserves the seat against every add, and the joins' own
    // transaction admits exactly one of them.
    store
        .insert_workspace_invite(&guest_invite("race", &ws, &primary))
        .await
        .expect("insert invite");
    let mut handles = Vec::new();
    for n in 0..3i64 {
        let store = store.clone();
        let ws = ws.clone();
        handles.push(tokio::spawn(async move {
            store
                .join_workspace_by_invite(
                    "race",
                    &ws,
                    &guest_identity(500 + n),
                    crate::HostJoinCredential::Proof {
                        token_hash: &format!("cred-race-{n}"),
                        authorization_generation: 0,
                    },
                    4,
                )
                .await
                .expect("join")
                == crate::InviteJoinOutcome::WorkspaceFull
        }));
    }
    for g in &guests[10..] {
        let store = store.clone();
        let ws = ws.clone();
        let id = g.id.clone();
        handles.push(tokio::spawn(async move {
            store
                .add_workspace_collaborator_within_cap(&ws, &id, 4)
                .await
                .expect("add")
                == crate::CollaboratorAddOutcome::WorkspaceFull
        }));
    }
    let mut full = 0;
    for h in handles {
        if h.await.expect("task") {
            full += 1;
        }
    }
    assert_eq!(
        full, 4,
        "one of the three joins won the seat; every add saw it reserved"
    );
    assert_eq!(
        store.count_workspace_guests(&ws).await.expect("count"),
        crate::WorkspaceGuestCount {
            collaborators: 4,
            open_invites: 1,
        },
        "the reusable invite stays open after its winner joined"
    );
}

/// Every access-granting write transaction checks the archived flag on its
/// own connection: after `archive_workspace_detaching_guests` committed, a
/// capped member add, an invite mint and an invite join are each refused as
/// `WorkspaceArchived` with nothing written — the guard behind the sweep,
/// so no seat or open link can land on an archived workspace. Unarchiving
/// lifts all three.
#[tokio::test]
async fn archived_workspace_refuses_member_add_invite_mint_and_join() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "Archived", false))
        .await
        .expect("insert ws");
    let primary = store.get_primary_principal().await.expect("primary").id;
    let guest = guest_identity(501);
    store.upsert_principal(&guest).await.expect("guest");
    store
        .insert_principal_credential(&guest.id, "cred-501")
        .await
        .expect("guest credential");
    // An open invite that survives the sweep only because it is inserted
    // behind the store's back: the join guard must refuse it regardless.
    let sweep = store
        .archive_workspace_detaching_guests(&ws, &now_iso())
        .await
        .expect("archive");
    assert_eq!(sweep.revoked_invites, 0);
    assert!(store.get_workspace(&ws).await.expect("ws").archived);

    assert_eq!(
        store
            .add_workspace_collaborator_within_cap(&ws, &guest.id, 8)
            .await
            .expect("add"),
        crate::CollaboratorAddOutcome::WorkspaceArchived
    );
    assert_eq!(
        store
            .get_workspace_member_role(&ws, &guest.id)
            .await
            .expect("role"),
        None,
        "a refused add leaves no row"
    );
    assert_eq!(
        store
            .insert_workspace_invite(&guest_invite("late-link", &ws, &primary))
            .await
            .expect("insert invite"),
        crate::InviteInsertOutcome::WorkspaceArchived
    );
    assert_eq!(
        store.get_workspace_invite("late-link").await.expect("get"),
        None,
        "a refused mint leaves no row"
    );
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO workspace_invite ({}) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        crate::principal_repo::INVITE_COLUMNS
    )))
    .bind("smuggled")
    .bind(&ws.0)
    .bind("hash-smuggled")
    .bind(Option::<String>::None)
    .bind(&primary.0)
    .bind(Option::<i64>::None)
    .bind(Option::<String>::None)
    .bind(now_iso())
    .bind("2999-01-01T00:00:00Z")
    .bind(Option::<String>::None)
    .bind(Option::<String>::None)
    .bind(Option::<String>::None)
    .bind(0_i64)
    .bind(Option::<String>::None)
    .bind(Option::<String>::None)
    .bind(Option::<String>::None)
    .execute(store.write_pool())
    .await
    .expect("smuggle an open invite");
    let before = store.count_principals().await.expect("count");
    assert_eq!(
        store
            .join_workspace_by_invite(
                "smuggled",
                &ws,
                &guest_identity(502),
                crate::HostJoinCredential::Proof {
                    token_hash: "cred-502",
                    authorization_generation: 0
                },
                8
            )
            .await
            .expect("join"),
        crate::InviteJoinOutcome::WorkspaceArchived
    );
    assert_eq!(store.count_principals().await.expect("count"), before);
    assert_eq!(
        store
            .lookup_principal_credential("cred-502")
            .await
            .expect("lookup"),
        None,
        "a refused join mints nothing"
    );

    assert!(store
        .unarchive_workspace_if_archived(&ws, &now_iso())
        .await
        .expect("unarchive"));
    assert_eq!(
        store
            .add_workspace_collaborator_within_cap(&ws, &guest.id, 8)
            .await
            .expect("add"),
        crate::CollaboratorAddOutcome::Added
    );
    assert_eq!(
        store
            .insert_workspace_invite(&guest_invite("late-link", &ws, &primary))
            .await
            .expect("insert invite"),
        crate::InviteInsertOutcome::Inserted
    );
    assert!(matches!(
        store
            .join_workspace_by_invite(
                "smuggled",
                &ws,
                &guest_identity(502),
                crate::HostJoinCredential::Proof {
                    token_hash: "cred-502",
                    authorization_generation: 0
                },
                8
            )
            .await
            .expect("join"),
        crate::InviteJoinOutcome::Joined(_)
    ));
}

/// The active-credential predicate is evaluated inside the same write
/// transaction as the insert (the `principal.revokeSelf` race, intentd#2025):
/// a principal without a credential, or whose credentials were all revoked
/// before the transaction began, is `NoActiveCredential` with no row
/// written; the predicate runs before the membership short-circuit, so a
/// seated principal whose credentials were revoked is `NoActiveCredential`
/// too (never `AlreadyMember`), with its row left untouched.
#[tokio::test]
async fn add_workspace_collaborator_within_cap_requires_an_active_credential() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "Credentialed", false))
        .await
        .expect("insert ws");
    let uncredentialed = guest_identity(21);
    let revoked = guest_identity(22);
    let seated = guest_identity(23);
    for g in [&uncredentialed, &revoked, &seated] {
        store.upsert_principal(g).await.expect("guest");
    }
    for (g, hash) in [(&revoked, "cred-revoked"), (&seated, "cred-seated")] {
        store
            .insert_principal_credential(&g.id, hash)
            .await
            .expect("credential");
    }

    assert_eq!(
        store
            .add_workspace_collaborator_within_cap(&ws, &uncredentialed.id, 10)
            .await
            .expect("add"),
        crate::CollaboratorAddOutcome::NoActiveCredential
    );
    assert_eq!(
        store
            .add_workspace_collaborator_within_cap(&ws, &seated.id, 10)
            .await
            .expect("add"),
        crate::CollaboratorAddOutcome::Added
    );

    // The revocation commits before the add's transaction begins — the
    // ordering `principal.revokeSelf` guarantees by revoking credentials
    // before it snapshots memberships — so the add is refused, not seated.
    assert_eq!(
        store
            .revoke_all_principal_credentials(&revoked.id)
            .await
            .expect("revoke"),
        1
    );
    assert_eq!(
        store
            .add_workspace_collaborator_within_cap(&ws, &revoked.id, 10)
            .await
            .expect("add"),
        crate::CollaboratorAddOutcome::NoActiveCredential
    );
    for g in [&uncredentialed, &revoked] {
        assert_eq!(
            store
                .get_workspace_member_role(&ws, &g.id)
                .await
                .expect("role"),
            None,
            "a refused add leaves no row"
        );
    }
    assert_eq!(
        store.count_workspace_guests(&ws).await.expect("count"),
        crate::WorkspaceGuestCount {
            collaborators: 1,
            open_invites: 0,
        }
    );

    // A seated principal whose credentials are revoked afterwards is
    // `NoActiveCredential`, not `AlreadyMember`: the contract has no
    // already-member exception. Nothing is written — the seat is left for
    // the revocation path to tear down.
    store
        .revoke_all_principal_credentials(&seated.id)
        .await
        .expect("revoke seated");
    assert_eq!(
        store
            .add_workspace_collaborator_within_cap(&ws, &seated.id, 10)
            .await
            .expect("add"),
        crate::CollaboratorAddOutcome::NoActiveCredential
    );
    assert_eq!(
        store
            .get_workspace_member_role(&ws, &seated.id)
            .await
            .expect("role"),
        Some(WorkspaceRole::Collaborator),
        "the refusal writes nothing"
    );
}

/// The owner's own GitHub account resolves to the primary principal: the
/// join is refused `OwnerSelfJoin` inside the transaction, so the primary
/// row gains no per-principal credential, no collaborator membership, and
/// the invite stays open — a guest window bound to the owner's account can
/// never exist.
#[tokio::test]
async fn join_workspace_by_invite_refuses_the_primary_principals_account() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "Own", false))
        .await
        .expect("insert ws");
    let mut primary = store.get_primary_principal().await.expect("primary");
    primary.github_user_id = Some(7);
    primary.login = Some("host-owner".into());
    store
        .upsert_principal(&primary)
        .await
        .expect("seed identity");
    store
        .insert_workspace_invite(&guest_invite("self", &ws, &primary.id))
        .await
        .expect("insert invite");
    let before = store.count_principals().await.expect("count");

    let outcome = store
        .join_workspace_by_invite(
            "self",
            &ws,
            &guest_identity(7),
            crate::HostJoinCredential::Proof {
                token_hash: "cred-self",
                authorization_generation: 0,
            },
            8,
        )
        .await
        .expect("join");
    assert_eq!(outcome, crate::InviteJoinOutcome::OwnerSelfJoin);

    assert_eq!(store.count_principals().await.expect("count"), before);
    assert!(
        store
            .list_principal_credentials(&primary.id)
            .await
            .expect("credentials")
            .is_empty(),
        "the primary principal never holds a per-principal credential"
    );
    assert_eq!(
        store
            .lookup_principal_credential("cred-self")
            .await
            .expect("lookup"),
        None
    );
    assert_eq!(
        store
            .get_workspace_member_role(&ws, &primary.id)
            .await
            .expect("role"),
        Some(WorkspaceRole::Owner),
        "the owner seat is untouched"
    );
    assert!(
        store
            .get_workspace_invite("self")
            .await
            .expect("get")
            .expect("row")
            .redeemed_at
            .is_none(),
        "a refused join leaves the invite open"
    );
    let refreshed = store.get_primary_principal().await.expect("primary");
    assert_eq!(
        refreshed.login.as_deref(),
        Some("host-owner"),
        "profile not rewritten"
    );
}

/// Returning admission reuses its active credential; a revoked bearer grants
/// no new workspace access and leaves the next invitation open.
#[tokio::test]
async fn join_workspace_by_invite_reuses_and_rechecks_the_presented_credential() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.unwrap();
    let primary = store.get_primary_principal().await.unwrap();
    let person = guest_identity(42);
    store.upsert_principal(&person).await.unwrap();
    store
        .insert_principal_credential(&person.id, "kept")
        .await
        .unwrap();
    for n in 0..2 {
        let ws = WorkspaceId::new();
        store
            .insert_workspace(&sample_workspace(&ws, "Shared", false))
            .await
            .unwrap();
        let id = format!("join-{n}");
        store
            .insert_workspace_invite(&guest_invite(&id, &ws, &primary.id))
            .await
            .unwrap();
        let result = store
            .join_workspace_by_invite(
                &id,
                &ws,
                &person,
                crate::HostJoinCredential::Existing { token_hash: "kept" },
                8,
            )
            .await
            .unwrap();
        assert!(matches!(result, crate::InviteJoinOutcome::Joined(_)));
    }
    let rows = store.list_principal_credentials(&person.id).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].is_active());
    assert_eq!(rows[0].token_hash, "kept");
}

/// The presented credential is validated inside the join transaction, not
/// before it: a credential revoked after the caller resolved it (the
/// revoke-between-lookup-and-join race) refuses the join as
/// `CredentialInvalid` — no new credential is minted, no membership is
/// added and the invite stays open. A hash no principal ever held, and a
/// hash presented for an account that has no principal yet, are refused the
/// same way.
#[tokio::test]
async fn join_workspace_by_invite_refuses_a_credential_revoked_before_the_join() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let (ws, other) = (WorkspaceId::new(), WorkspaceId::new());
    for id in [&ws, &other] {
        store
            .insert_workspace(&sample_workspace(id, "Racing", false))
            .await
            .expect("insert ws");
    }
    let primary = store.get_primary_principal().await.expect("primary").id;
    store
        .insert_workspace_invite(&guest_invite("first", &ws, &primary))
        .await
        .expect("insert invite");
    for id in ["returning", "unknown", "fresh-account"] {
        store
            .insert_workspace_invite(&guest_invite(id, &other, &primary))
            .await
            .expect("insert invite");
    }
    let crate::InviteJoinOutcome::Joined(guest) = store
        .join_workspace_by_invite(
            "first",
            &ws,
            &guest_identity(1),
            crate::HostJoinCredential::Proof {
                token_hash: "cred-a",
                authorization_generation: 0,
            },
            8,
        )
        .await
        .expect("first join")
    else {
        panic!("first join");
    };

    // The caller resolved `cred-a` as active…
    assert_eq!(
        store
            .resolve_active_principal_credential("cred-a")
            .await
            .expect("resolve"),
        Some(guest.id.clone())
    );
    // …and it was revoked before the join transaction ran.
    assert!(store
        .revoke_principal_credential("cred-a")
        .await
        .expect("revoke"));
    assert_eq!(
        store
            .join_workspace_by_invite(
                "returning",
                &other,
                &guest_identity(1),
                crate::HostJoinCredential::Existing {
                    token_hash: "cred-a"
                },
                8
            )
            .await
            .expect("join"),
        crate::InviteJoinOutcome::CredentialInvalid
    );
    assert_eq!(
        store
            .lookup_principal_credential("cred-b")
            .await
            .expect("lookup"),
        None,
        "no credential minted"
    );
    assert_eq!(
        store
            .get_workspace_member_role(&other, &guest.id)
            .await
            .expect("role"),
        None,
        "no membership added"
    );
    assert!(store
        .get_workspace_invite("returning")
        .await
        .expect("get")
        .expect("row")
        .redeemed_at
        .is_none());
    assert_eq!(
        store
            .list_principal_credentials(&guest.id)
            .await
            .expect("list")
            .iter()
            .filter(|c| c.is_active())
            .count(),
        0
    );

    // A hash nobody ever held.
    assert_eq!(
        store
            .join_workspace_by_invite(
                "unknown",
                &other,
                &guest_identity(1),
                crate::HostJoinCredential::Existing {
                    token_hash: "cred-never"
                },
                8
            )
            .await
            .expect("join"),
        crate::InviteJoinOutcome::CredentialInvalid
    );
    // An account with no principal yet cannot be presenting a credential.
    assert_eq!(
        store
            .join_workspace_by_invite(
                "fresh-account",
                &other,
                &guest_identity(2),
                crate::HostJoinCredential::Existing {
                    token_hash: "cred-a"
                },
                8
            )
            .await
            .expect("join"),
        crate::InviteJoinOutcome::CredentialInvalid
    );
    assert_eq!(store.count_principals().await.expect("count"), 2);
}

/// Two joins on distinct open invites presenting the SAME credential,
/// started together: `BEGIN IMMEDIATE` serializes them and the in-transaction
/// consume admits exactly one — the loser is `CredentialInvalid`, exactly one
/// credential is minted, exactly one active credential remains and the
/// loser's invite stays open. Repeated to cover both orderings.
#[tokio::test]
async fn join_workspace_by_invite_concurrent_accepts_keep_the_shared_bearer() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.unwrap();
    let primary = store.get_primary_principal().await.unwrap();
    let person = guest_identity(42);
    store.upsert_principal(&person).await.unwrap();
    store
        .insert_principal_credential(&person.id, "kept")
        .await
        .unwrap();
    let mut joins = Vec::new();
    for n in 0..8 {
        let ws = WorkspaceId::new();
        store
            .insert_workspace(&sample_workspace(&ws, "Concurrent", false))
            .await
            .unwrap();
        let id = format!("join-{n}");
        store
            .insert_workspace_invite(&guest_invite(&id, &ws, &primary.id))
            .await
            .unwrap();
        let (store, person) = (store.clone(), person.clone());
        joins.push(tokio::spawn(async move {
            store
                .join_workspace_by_invite(
                    &id,
                    &ws,
                    &person,
                    crate::HostJoinCredential::Existing { token_hash: "kept" },
                    8,
                )
                .await
                .unwrap()
        }));
    }
    for join in joins {
        assert!(matches!(
            join.await.unwrap(),
            crate::InviteJoinOutcome::Joined(_)
        ));
    }
    let rows = store.list_principal_credentials(&person.id).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].is_active());
}

#[tokio::test]
async fn script_lifecycle_legacy_defaults_and_durable_scope() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.unwrap();
    sqlx::query("INSERT INTO script (id,workspace_id,name,command,mode,source,created_at) VALUES ('legacy','ws','Legacy','true','command','user','t0')")
        .execute(store.write_pool()).await.unwrap();
    let mut def = store.list_all_scripts().await.unwrap().remove(0);
    assert_eq!(def.purpose, intent_core::ScriptPurpose::Saved);
    assert!(def.archived_at.is_none() && def.last_run.is_none());
    let ws = WorkspaceId::from("ws");
    assert!(matches!(
        store
            .set_script_archived_at(&WorkspaceId::from("foreign"), "legacy", Some("t1"))
            .await,
        Err(intent_core::Error::NotFound(_))
    ));
    def.purpose = intent_core::ScriptPurpose::OneOff;
    def.last_run = Some(intent_core::ScriptLastRun {
        run_id: None,
        outcome: intent_core::ScriptRunOutcome::Failed,
        exit_code: Some(2),
        started_at: Some("t1".into()),
        stopped_at: "t2".into(),
        error: Some("failed".into()),
        started_by: None,
        exit_reason: None,
    });
    store.upsert_script(&def).await.unwrap();
    store
        .set_script_archived_at(&ws, "legacy", Some("t3"))
        .await
        .unwrap();
    def.archived_at = Some("t3".into());
    let reopened = Store::open(&tmp.path).await.unwrap();
    assert_eq!(
        reopened
            .get_script_in_workspace(&ws, "legacy")
            .await
            .unwrap(),
        Some(def.clone())
    );
    reopened
        .set_script_archived_at(&ws, "legacy", None)
        .await
        .unwrap();
    def.archived_at = None;
    assert_eq!(
        reopened
            .get_script_in_workspace(&ws, "legacy")
            .await
            .unwrap(),
        Some(def)
    );
}

#[tokio::test]
async fn script_lifecycle_migration_preserves_legacy_definitions() {
    use sqlx::Row as _;
    let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
    sqlx::raw_sql(include_str!("../migrations/0025_scripts.sql"))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql(include_str!("../migrations/0079_script_was_running.sql"))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO script (id,workspace_id,name,command,mode,source,created_at,was_running) VALUES ('old','ws','Test','true','command','user','t0',1)").execute(&pool).await.unwrap();
    sqlx::raw_sql(include_str!("../migrations/0139_script_lifecycle.sql"))
        .execute(&pool)
        .await
        .unwrap();
    let row = sqlx::query("SELECT * FROM script WHERE id='old'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(row.get::<String, _>("purpose"), "saved");
    assert!(row.get::<Option<String>, _>("archived_at").is_none());
    assert!(row.get::<Option<String>, _>("last_run").is_none());
    assert_eq!(row.get::<i64, _>("was_running"), 1);
    assert_eq!(row.get::<String, _>("command"), "true");
}

#[tokio::test]
async fn script_lifecycle_run_identity_migration_marks_only_unfinished_commands() {
    use sqlx::Row as _;
    let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
    for migration in [
        include_str!("../migrations/0025_scripts.sql"),
        include_str!("../migrations/0079_script_was_running.sql"),
        include_str!("../migrations/0139_script_lifecycle.sql"),
    ] {
        sqlx::raw_sql(migration).execute(&pool).await.unwrap();
    }
    for (id, mode, running) in [
        ("live-command", "command", 1),
        ("idle-command", "command", 0),
        ("live-service", "service", 1),
    ] {
        sqlx::query("INSERT INTO script (id,workspace_id,name,command,mode,source,created_at,was_running) VALUES (?, 'ws', 'legacy', 'true', ?, 'user', 't0', ?)").bind(id).bind(mode).bind(running).execute(&pool).await.unwrap();
    }
    sqlx::raw_sql(include_str!("../migrations/0140_script_run_identity.sql"))
        .execute(&pool)
        .await
        .unwrap();
    for row in sqlx::query("SELECT * FROM script")
        .fetch_all(&pool)
        .await
        .unwrap()
    {
        let id: String = row.get("id");
        assert_eq!(
            row.get::<Option<String>, _>("pending_run_id").is_some(),
            id == "live-command"
        );
        assert!(row.get::<Option<String>, _>("pending_started_at").is_none());
        assert!(row.get::<Option<String>, _>("last_run").is_none());
        assert_eq!(row.get::<String, _>("purpose"), "saved");
    }
}

/// Filtered-out task summaries must not be decoded; their statuses still
/// resolve dependencies and contribute to the unfiltered progress rollup.
#[tokio::test]
async fn task_list_projects_only_matching_summaries() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.unwrap();
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&ws, "Tasks", false))
        .await
        .unwrap();
    for (id, status) in [
        ("waiting", TaskStatus::Waiting),
        ("done", TaskStatus::Complete),
    ] {
        let mut n = stray_note(&ws, id, id);
        n.parent_id = Some(NoteId::from("spec"));
        n.metadata.task = Some(TaskMetadata {
            status,
            depends_on: if id == "waiting" {
                vec![NoteId::from("done")]
            } else {
                vec![]
            },
            ..Default::default()
        });
        store.insert_note(&n).await.unwrap();
    }
    sqlx::query("ALTER TABLE note RENAME TO task_summary_probe")
        .execute(store.write_pool())
        .await
        .unwrap();
    // Evaluating the title of the filtered-out row throws. This proves SQL
    // applies the filter before summary projection, without timing assertions.
    sqlx::query("CREATE VIEW note AS SELECT id, workspace_id, CASE WHEN id = 'done' THEN json_extract('forbidden summary', '$') ELSE title END AS title, content, parent_id, task_json, created_at, updated_at FROM task_summary_probe")
        .execute(store.write_pool()).await.unwrap();
    let result = store
        .list_workspace_tasks(&ws, Some(TaskStatus::Waiting))
        .await
        .unwrap();
    assert_eq!(result.tasks.len(), 1);
    assert_eq!(result.tasks[0].id.as_str(), "waiting");
    assert!(result.tasks[0].unmet_depends_on.is_empty());
    assert_eq!(result.stats.total, 2);
    assert_eq!(result.stats.completed, 1);
    assert!(store.list_workspace_tasks(&ws, None).await.is_err());
}

/// Upgrade the actual shipped prefix, including node and script lifecycle data.
/// The additive repository migrations must not rewrite that data or `SQLx` history.
#[tokio::test]
async fn gitlab_upgrade_from_populated_main_preserves_shipped_data_and_checksums() {
    let tmp = TempDb::new();
    let pool = crate::connect_write(&tmp.path).await.unwrap();
    let prefix = sqlx::migrate::Migrator {
        migrations: std::borrow::Cow::Owned(
            crate::MIGRATOR
                .iter()
                .filter(|m| m.version <= 143)
                .cloned()
                .collect(),
        ),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    assert_eq!(prefix.iter().count(), 143);
    prefix.run(&pool).await.unwrap();
    sqlx::raw_sql(r#"
        INSERT INTO principal(id,created_at,updated_at) VALUES('upgrade-person','original','original');
        INSERT INTO workspace(id,title,branch,created_at,updated_at,repository_path,repository_owner,repository_name)
          VALUES('upgrade-workspace','Preserve','main','original','original','/owned/repository','Original','Project');
        INSERT INTO agent_session(id,workspace_id,name,status,created_at,updated_at)
          VALUES('upgrade-agent','upgrade-workspace','Preserve','idle','original','original');
        INSERT INTO workspace_member VALUES('upgrade-workspace','upgrade-person','collaborator','original');
        INSERT INTO principal_credential(token_hash,principal_id,created_at) VALUES('upgrade-credential','upgrade-person','original');
        INSERT INTO execution_node VALUES('upgrade-node','head','node-key','{"original":true}');
        INSERT INTO node_lease(id,node_id,record_json) VALUES('upgrade-lease','upgrade-node','{"original":true}');
        INSERT INTO node_assignment(agent_id,workspace_id,lease_id,record_json)
          VALUES('upgrade-agent','upgrade-workspace','upgrade-lease','{"active":true}');
        INSERT INTO script(id,workspace_id,name,command,mode,source,created_at,purpose,latest_run_id,latest_run_result)
          VALUES('upgrade-script','upgrade-workspace','Preserve','true','command','user','original','saved','original-run','{"original":true}');
        INSERT INTO script_monitor(id,workspace_id,agent_id,script_id,run_id,state,row_json,created_at)
          VALUES('upgrade-monitor','upgrade-workspace','upgrade-agent','upgrade-script','original-run','active','{"original":true}','original');
        INSERT INTO pr_monitor(monitor_id,workspace_id,agent_id,repo_owner,repo_name,pr_number,state,created_at,updated_at)
          VALUES('upgrade-pr','upgrade-workspace','upgrade-agent','Original','Project',7,'active','original','original');
    "#).execute(&pool).await.unwrap();
    let old_history: Vec<(i64, Vec<u8>)> =
        sqlx::query_as("SELECT version, checksum FROM _sqlx_migrations ORDER BY version")
            .fetch_all(&pool)
            .await
            .unwrap();
    let queries = [
        "SELECT record_json FROM execution_node WHERE id='upgrade-node'",
        "SELECT record_json FROM node_lease WHERE id='upgrade-lease'",
        "SELECT record_json FROM node_assignment WHERE agent_id='upgrade-agent'",
        "SELECT json_array(purpose,latest_run_id,latest_run_result,command) FROM script WHERE id='upgrade-script'",
        "SELECT json_array(state,row_json,run_id) FROM script_monitor WHERE id='upgrade-monitor'",
        "SELECT json_array(title,branch,repository_path,repository_owner,repository_name,created_at,updated_at) FROM workspace WHERE id='upgrade-workspace'",
        "SELECT json_array(repo_owner,repo_name,pr_number,state,created_at,updated_at) FROM pr_monitor WHERE monitor_id='upgrade-pr'",
        "SELECT json_array(principal_id,revoked_at,created_at) FROM principal_credential WHERE token_hash='upgrade-credential'",
    ];
    let mut original = Vec::new();
    for query in queries {
        original.push(
            sqlx::query_scalar::<_, String>(query)
                .fetch_one(&pool)
                .await
                .unwrap(),
        );
    }
    pool.close().await;
    for _ in 0..2 {
        let store = Store::open(&tmp.path).await.unwrap();
        assert!(store.migration_status().await.unwrap().is_current());
        let history: Vec<(i64, Vec<u8>)> = sqlx::query_as(
            "SELECT version, checksum FROM _sqlx_migrations WHERE version<=143 ORDER BY version",
        )
        .fetch_all(store.read_pool())
        .await
        .unwrap();
        assert_eq!(history, old_history);
        for (query, expected) in queries.into_iter().zip(&original) {
            assert_eq!(
                &sqlx::query_scalar::<_, String>(query)
                    .fetch_one(store.read_pool())
                    .await
                    .unwrap(),
                expected
            );
        }
        let provenance: (String, Option<String>) = sqlx::query_as("SELECT target_provenance,target_provider FROM pr_monitor WHERE monitor_id='upgrade-pr'").fetch_one(store.read_pool()).await.unwrap();
        assert_eq!(provenance, ("unresolved".into(), None));
        let selection: (String, Option<String>, Option<String>) = sqlx::query_as("SELECT choice_mode,remote_name,historical_source FROM repository_selection_state WHERE workspace_id='upgrade-workspace' AND root_kind='primary'").fetch_one(store.read_pool()).await.unwrap();
        // 0146 backfilled metadata history; 0163 repairs it to never-saved.
        assert_eq!(selection, ("never".into(), None, None));
        let revision: i64 = sqlx::query_scalar("SELECT revision FROM repository_authority_revision WHERE kind='credential' AND subject_id='upgrade-credential'").fetch_one(store.read_pool()).await.unwrap();
        assert_eq!(revision, 1);
        store.read_pool().close().await;
        store.write_pool().close().await;
    }
}

#[path = "discussion_tests.rs"]
mod discussion;

/// 0162 backfills legacy rows' NULL / blank provider, model and reasoning
/// effort from the identity their last turn ran under — fill-only, skipping
/// rows without evidence, legacy provider aliases, malformed JSON, the
/// `"default"` alias and any model/effort from a provider the session has
/// since left — and replaying it changes nothing.
#[tokio::test]
async fn backfill_agent_session_identity_fills_legacy_rows_from_last_turn() {
    // (id, provider, model, effort, last_turn_provider, last_turn_model, last_turn_effort)
    type Seed = (
        &'static str,
        Option<&'static str>,
        Option<&'static str>,
        Option<&'static str>,
        Option<&'static str>,
        Option<&'static str>,
        Option<&'static str>,
    );
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::from("ws-0162");
    store
        .insert_workspace(&sample_workspace(&ws, "0162", false))
        .await
        .expect("insert workspace");
    let seeds: [Seed; 10] = [
        (
            "agent-legacy",
            None,
            None,
            None,
            Some("codex"),
            Some("gpt-6-astra"),
            Some(
                r#"{"effort":null,"default_value":"max","provider":"codex","model":"gpt-6-astra"}"#,
            ),
        ),
        (
            "agent-blank",
            Some(""),
            Some(" "),
            Some(""),
            Some("claude-code"),
            Some("opus"),
            Some(
                r#"{"effort":"high","default_value":"medium","provider":"claude-code","model":"opus"}"#,
            ),
        ),
        (
            "agent-effort-only-evidence",
            None,
            Some("m"),
            None,
            None,
            None,
            Some(r#"{"effort":null,"default_value":"low","provider":"grok","model":null}"#),
        ),
        ("agent-no-evidence", None, None, None, None, None, None),
        (
            "agent-alias",
            None,
            Some("m"),
            None,
            Some("default"),
            None,
            Some(r#"{"effort":null,"default_value":"default","provider":"default","model":null}"#),
        ),
        (
            "agent-set",
            Some("auggie"),
            Some("sonnet"),
            Some("low"),
            Some("codex"),
            Some("gpt-6-astra"),
            Some(
                r#"{"effort":"max","default_value":"max","provider":"codex","model":"gpt-6-astra"}"#,
            ),
        ),
        (
            "agent-bad-json",
            None,
            Some("m"),
            None,
            None,
            None,
            Some("not json"),
        ),
        (
            "agent-moved",
            Some("claude-code"),
            None,
            None,
            Some("codex"),
            Some("gpt-6-astra"),
            Some(
                r#"{"effort":"xhigh","default_value":"max","provider":"codex","model":"gpt-6-astra"}"#,
            ),
        ),
        (
            "agent-compound",
            None,
            None,
            None,
            Some("codex"),
            Some("codex:gpt-5"),
            None,
        ),
        (
            "agent-default-model",
            None,
            None,
            None,
            Some("claude-code"),
            Some("default"),
            None,
        ),
    ];
    for (id, provider, model, effort, ltp, ltm, lte) in seeds {
        let mut s = sample_agent_session(&AgentId::from(id), &ws);
        s.provider = provider.map(str::to_string);
        s.model = model.map(str::to_string);
        s.reasoning_effort = effort.map(str::to_string);
        store
            .insert_agent_session(&s)
            .await
            .expect("insert session");
        sqlx::query(
            "UPDATE agent_session SET last_turn_provider=?, last_turn_model=?, \
             last_turn_effort=? WHERE id=?",
        )
        .bind(ltp)
        .bind(ltm)
        .bind(lte)
        .bind(id)
        .execute(store.write_pool())
        .await
        .expect("seed last turn");
    }

    let migration = crate::MIGRATOR
        .migrations
        .iter()
        .find(|m| m.version == 162)
        .expect("migration 0162 present");
    let sql: String = migration
        .sql
        .as_str()
        .lines()
        .filter(|l| !l.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    let replay = || async {
        for statement in sql.split(';') {
            let body = statement.trim();
            // The column ALTER already ran at open; replay the data backfill.
            if !body.is_empty() && !body.starts_with("ALTER TABLE") {
                sqlx::query(sqlx::AssertSqlSafe(body))
                    .execute(store.write_pool())
                    .await
                    .expect("run migration statement");
            }
        }
    };
    replay().await;
    let read = || async {
        let mut rows = Vec::new();
        for (id, ..) in seeds {
            let row = sqlx::query(
                "SELECT provider, model, reasoning_effort, reasoning_effort_auto \
                 FROM agent_session WHERE id=?",
            )
            .bind(id)
            .fetch_one(store.read_pool())
            .await
            .expect("read");
            rows.push((
                id,
                row.get::<Option<String>, _>("provider"),
                row.get::<Option<String>, _>("model"),
                row.get::<Option<String>, _>("reasoning_effort"),
                row.get::<i64, _>("reasoning_effort_auto"),
            ));
        }
        rows
    };
    let first = read().await;
    let s = |v: &str| Some(v.to_string());
    assert_eq!(
        first,
        vec![
            // An Auto turn's default is flagged as Auto-pinned (1); an
            // explicit selection is not (0).
            ("agent-legacy", s("codex"), s("gpt-6-astra"), s("max"), 1),
            ("agent-blank", s("claude-code"), s("opus"), s("high"), 0),
            ("agent-effort-only-evidence", s("grok"), s("m"), s("low"), 1),
            ("agent-no-evidence", None, None, None, 0),
            ("agent-alias", None, s("m"), None, 0),
            ("agent-set", s("auggie"), s("sonnet"), s("low"), 0),
            ("agent-bad-json", None, s("m"), None, 0),
            // Provider since moved: the old provider's model/effort never
            // carries over.
            ("agent-moved", s("claude-code"), None, None, 0),
            ("agent-compound", s("codex"), s("gpt-5"), None, 0),
            ("agent-default-model", s("claude-code"), None, None, 0),
        ]
    );
    replay().await;
    assert_eq!(read().await, first, "idempotent");
}

/// intent-hq/intent#7449: 0163 stops the lifecycle triggers from turning
/// owner/name metadata into unresolved history and repairs the rows they (and
/// the 0146 backfill) wrote, without touching saved choices, resets or imports.
#[tokio::test]
async fn never_saved_default_upgrade_repairs_only_metadata_history() {
    let tmp = TempDb::new();
    let pool = crate::connect_write(&tmp.path).await.unwrap();
    let prefix = sqlx::migrate::Migrator {
        migrations: std::borrow::Cow::Owned(
            crate::MIGRATOR
                .iter()
                .filter(|m| m.version <= 162)
                .cloned()
                .collect(),
        ),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    prefix.run(&pool).await.unwrap();
    sqlx::raw_sql(r"
        INSERT INTO workspace(id,title,branch,created_at,updated_at,repository_path,repository_owner,repository_name) VALUES
          ('meta','t','main','c','u','/meta','octo','project'),
          ('remote','t','main','c','u','/remote','octo','project'),
          ('auto','t','main','c','u','/auto','octo','project'),
          ('reset','t','main','c','u','/reset','octo','project'),
          ('import','t','main','c','u','/import','octo','project'),
          ('plain','t','main','c','u','/plain',NULL,NULL),
          ('recreated','t','main','c','u','/recreated','octo','project'),
          ('saved-recreated','t','main','c','u','/saved','octo','project');
        INSERT INTO workspace_git_root(id,workspace_id,path,source,repo_owner,repo_name,registered_commit_sha,created_at,updated_at) VALUES
          ('meta-root','plain','/plain/sub','agent','octo','sub',NULL,'c','u'),
          ('sha-root','plain','/plain/sha','agent',NULL,NULL,'abc123','c','u'),
          ('remote-root','plain','/plain/remote','agent','octo','sub',NULL,'c','u');
        UPDATE repository_selection_state SET selection_revision=selection_revision+1,choice_incarnation=root_incarnation,
          choice_mode='remote',remote_name='upstream',historical_source=NULL,historical_record_id=NULL
          WHERE workspace_id IN ('remote','saved-recreated') AND root_kind='primary' OR root_id='remote-root';
        UPDATE repository_selection_state SET selection_revision=selection_revision+1,choice_incarnation=root_incarnation,
          choice_mode='automatic',historical_source=NULL,historical_record_id=NULL WHERE workspace_id='auto';
        UPDATE repository_selection_state SET selection_revision=selection_revision+1,choice_incarnation=root_incarnation,
          choice_mode='reset',historical_source=NULL,historical_record_id=NULL WHERE workspace_id='reset';
        UPDATE repository_selection_state SET selection_revision=selection_revision+1,choice_incarnation=root_incarnation,
          choice_mode='unresolved',historical_source=NULL,historical_record_id=NULL WHERE workspace_id='import';
        DELETE FROM workspace WHERE id IN ('recreated','saved-recreated');
        INSERT INTO workspace(id,title,branch,created_at,updated_at,repository_path,repository_owner,repository_name) VALUES
          ('recreated','t','main','c','u','/recreated','octo','project'),
          ('saved-recreated','t','main','c','u','/saved','octo','project');
    ").execute(&pool).await.unwrap();
    let state = "SELECT workspace_id||'/'||root_id, json_array(root_incarnation,selection_revision,choice_incarnation,choice_mode,remote_name,historical_source,historical_record_id) FROM repository_selection_state ORDER BY 1";
    let before: BTreeMap<String, String> = sqlx::query_as(state)
        .fetch_all(&pool)
        .await
        .unwrap()
        .into_iter()
        .collect();
    let modes = |rows: &BTreeMap<String, String>| {
        rows.iter()
            .map(|(k, v)| {
                let v: serde_json::Value = serde_json::from_str(v).unwrap();
                (k.clone(), v[3].as_str().unwrap().to_string())
            })
            .collect::<BTreeMap<_, _>>()
    };
    let unresolved_before: Vec<_> = modes(&before)
        .into_iter()
        .filter(|(_, m)| m == "unresolved")
        .map(|(k, _)| k)
        .collect();
    assert_eq!(
        unresolved_before,
        [
            "import/",
            "meta/",
            "plain/meta-root",
            "plain/sha-root",
            "recreated/"
        ],
        "0162 triggers mark metadata roots unresolved: {before:?}"
    );
    pool.close().await;

    let repaired = ["meta/", "plain/meta-root", "plain/sha-root", "recreated/"];
    let store = Store::open(&tmp.path).await.unwrap();
    let after: BTreeMap<String, String> = sqlx::query_as(state)
        .fetch_all(store.read_pool())
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        before.keys().collect::<Vec<_>>(),
        after.keys().collect::<Vec<_>>()
    );
    for (key, old) in &before {
        let new = &after[key];
        if repaired.contains(&key.as_str()) {
            let old: serde_json::Value = serde_json::from_str(old).unwrap();
            let new: serde_json::Value = serde_json::from_str(new).unwrap();
            assert_eq!(new[0], old[0], "{key}: incarnation unchanged");
            assert_eq!(
                new[1],
                old[1].as_i64().unwrap() + 1,
                "{key}: revision advances"
            );
            assert_eq!(
                new[2], new[0],
                "{key}: choice belongs to the current incarnation"
            );
            assert_eq!(
                new.as_array().unwrap()[3..],
                [
                    serde_json::json!("never"),
                    serde_json::Value::Null,
                    serde_json::Value::Null,
                    serde_json::Value::Null
                ],
                "{key}"
            );
        } else {
            assert_eq!(new, old, "{key}: untouched");
        }
    }
    for (workspace, expected) in [
        ("meta", "never"),
        ("recreated", "never"),
        ("auto", "automatic"),
        ("reset", "reset"),
        ("import", "unresolved-historical"),
        ("saved-recreated", "unresolved-historical"),
        ("remote", "explicit-remote"),
    ] {
        let root = intent_core::RepositoryRootId {
            workspace_id: WorkspaceId::from(workspace),
            kind: intent_core::RepositoryRootKind::Primary,
        };
        let got = match store
            .repository_selection_snapshot(&root)
            .await
            .unwrap()
            .selection()
            .unwrap()
        {
            crate::RepositoryStoredSelection::NeverSaved => "never".to_string(),
            crate::RepositoryStoredSelection::Reset => "reset".to_string(),
            crate::RepositoryStoredSelection::Saved(saved) => serde_json::to_value(saved).unwrap()
                ["mode"]
                .as_str()
                .unwrap()
                .to_string(),
        };
        assert_eq!(got, expected, "{workspace}");
    }

    // The repair is the only top-level (unindented) statement updating the
    // table; trigger bodies are indented.
    let sql = &crate::MIGRATOR
        .iter()
        .find(|m| m.version == 163)
        .expect("migration 0163 present")
        .sql
        .as_str();
    let top_level: Vec<&str> = sql
        .match_indices("\nUPDATE repository_selection_state")
        .map(|(at, _)| {
            let rest = &sql[at + 1..];
            &rest[..=rest.find(';').expect("terminated repair statement")]
        })
        .collect();
    assert_eq!(top_level.len(), 1, "{top_level:?}");
    let repair = top_level[0];
    assert!(
        repair.contains("WHERE choice_mode='unresolved' AND historical_source IS NOT NULL;"),
        "{repair}"
    );
    let replay = sqlx::raw_sql(repair)
        .execute(store.write_pool())
        .await
        .unwrap();
    assert_eq!(replay.rows_affected(), 0, "replaying the repair is a no-op");
    store.read_pool().close().await;
    store.write_pool().close().await;
}

#[tokio::test]
async fn guest_roles_upgrade_preserves_grants_counts_and_authority_triggers() {
    let tmp = TempDb::new();
    let pool = crate::connect_write(&tmp.path).await.unwrap();
    let prefix = sqlx::migrate::Migrator {
        migrations: std::borrow::Cow::Owned(
            crate::MIGRATOR
                .iter()
                .filter(|m| m.version < 171)
                .cloned()
                .collect(),
        ),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    prefix.run(&pool).await.unwrap();
    sqlx::raw_sql("INSERT INTO principal(id,created_at,updated_at) VALUES('role-guest','original','original');
        INSERT INTO workspace(id,title,branch,created_at,updated_at,repository_path,repository_owner,repository_name)
        VALUES('role-workspace','Roles','main','original','original','/owned/repository','Owner','Project');
        INSERT INTO workspace_member VALUES('role-workspace','role-guest','collaborator','original');")
        .execute(&pool).await.unwrap();
    let revision: i64 = sqlx::query_scalar("SELECT revision FROM repository_authority_revision WHERE kind='workspace_member' AND subject_id='role-workspace' AND member_id='role-guest'").fetch_one(&pool).await.unwrap();
    pool.close().await;
    let store = Store::open(&tmp.path).await.unwrap();
    let ws = WorkspaceId::from("role-workspace");
    let guest = PrincipalId::from("role-guest");
    let owner = store.get_primary_principal().await.unwrap();
    assert_eq!(
        store.get_workspace_member_role(&ws, &guest).await.unwrap(),
        Some(WorkspaceRole::Collaborator)
    );
    assert_eq!(
        store.count_workspace_guests(&ws).await.unwrap().committed(),
        1
    );
    assert!(store
        .set_workspace_guest_role(&ws, &guest, WorkspaceRole::Manager, Some(&owner.id))
        .await
        .unwrap());
    assert!(!store
        .set_workspace_guest_role(&ws, &guest, WorkspaceRole::Manager, Some(&owner.id))
        .await
        .unwrap());
    assert_eq!(
        store.count_workspace_guests(&ws).await.unwrap().committed(),
        1
    );
    let now: i64 = sqlx::query_scalar("SELECT revision FROM repository_authority_revision WHERE kind='workspace_member' AND subject_id='role-workspace' AND member_id='role-guest'").fetch_one(store.read_pool()).await.unwrap();
    assert_eq!(
        now,
        revision + 1,
        "only the meaningful role change advances authority"
    );
    assert!(matches!(
        store
            .set_workspace_guest_role(&ws, &owner.id, WorkspaceRole::Manager, Some(&owner.id))
            .await,
        Err(Error::InvalidParams(_))
    ));
    assert!(matches!(
        store
            .set_workspace_guest_role(&ws, &guest, WorkspaceRole::Collaborator, Some(&guest))
            .await,
        Err(Error::Forbidden(_))
    ));
    sqlx::query("INSERT INTO host_member(principal_id,added_at) VALUES(?,?)")
        .bind(guest.as_str())
        .bind(now_iso())
        .execute(store.write_pool())
        .await
        .unwrap();
    assert_eq!(
        store.count_workspace_guests(&ws).await.unwrap().committed(),
        0
    );
    assert!(matches!(
        store
            .set_workspace_guest_role(&ws, &guest, WorkspaceRole::Collaborator, Some(&owner.id))
            .await,
        Err(Error::HostMembershipRequired)
    ));
    sqlx::query("DELETE FROM host_member WHERE principal_id=?")
        .bind(guest.as_str())
        .execute(store.write_pool())
        .await
        .unwrap();
    assert_eq!(
        store.count_workspace_guests(&ws).await.unwrap().committed(),
        1
    );
    store.close().await;
    let store = Store::open(&tmp.path).await.unwrap();
    let row = store
        .list_workspace_members(&ws)
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.principal_id == guest)
        .unwrap();
    assert_eq!(row.role, WorkspaceRole::Manager);
    assert_eq!(row.added_at, "original");
    let revoked = store.revoke_principal_access(&guest).await.unwrap();
    assert_eq!(revoked.workspaces, vec![ws.clone()]);
    assert_eq!(
        store.get_workspace_member_role(&ws, &guest).await.unwrap(),
        None
    );
    assert_eq!(
        store.count_workspace_guests(&ws).await.unwrap().committed(),
        0
    );
    let next = WorkspaceId::new();
    store
        .insert_workspace(&sample_workspace(&next, "owner trigger", false))
        .await
        .unwrap();
    assert_eq!(
        store
            .get_workspace_member_role(&next, &owner.id)
            .await
            .unwrap(),
        Some(WorkspaceRole::Owner)
    );
}

/// A machine's hidden home record (`__home__:` ids) reads by id but never
/// lists, and the prefix the SQL spells is the core constant.
#[tokio::test]
async fn home_records_are_never_listed() {
    assert_eq!(intent_core::HOME_RECORD_PREFIX, "__home__:");
    assert_eq!(intent_core::HOME_RECORD_PREFIX.len(), 9);
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let shown = WorkspaceId::from("ws-shown");
    let hidden = WorkspaceId::new_home_record();
    assert!(hidden.is_home_record());
    store
        .insert_workspace(&sample_workspace(&shown, "shown", false))
        .await
        .unwrap();
    store
        .insert_workspace(&sample_workspace(&hidden, "home", false))
        .await
        .unwrap();
    assert_eq!(store.get_workspace(&hidden).await.unwrap().id, hidden);
    let listed: Vec<_> = store
        .list_workspaces(intent_core::WorkspaceListFilter {
            include_archived: true,
            include_retired: true,
        })
        .await
        .unwrap()
        .into_iter()
        .map(|ws| ws.id)
        .collect();
    assert_eq!(listed, std::slice::from_ref(&shown));
    let paged: Vec<_> = store
        .list_workspaces_page(intent_core::WorkspaceListFilter::default(), None, 10)
        .await
        .unwrap()
        .into_iter()
        .map(|ws| ws.id)
        .collect();
    assert_eq!(paged, std::slice::from_ref(&shown));
    assert!(!store
        .ordinary_workspace_ids()
        .await
        .unwrap()
        .contains(&hidden));
    assert_eq!(
        store.home_record_ids().await.unwrap(),
        std::slice::from_ref(&hidden)
    );
    assert!(store.delete_home_record(&shown).await.is_err());
    store.delete_home_record(&hidden).await.unwrap();
    assert!(store.home_record_ids().await.unwrap().is_empty());
    let marked: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM deleted_workspace_id WHERE id = ?")
        .bind(hidden.as_str())
        .fetch_one(store.read_pool())
        .await
        .unwrap();
    assert_eq!(marked, 0, "no deletion marker");
}

#[tokio::test]
async fn list_stale_in_flight_agent_sessions_matches_exact_status_casing() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::from("ws-stale-scan");
    store
        .insert_workspace(&sample_workspace(&ws, "Stale Scan", false))
        .await
        .unwrap();

    for (idx, status) in AgentStatus::ALL.iter().copied().enumerate() {
        let id = AgentId::from(format!("agent-status-{idx:02}"));
        let mut session = sample_agent_session(&id, &ws);
        session.status = status;
        session.created_at = format!("2026-01-01T00:00:{idx:02}Z");
        store.insert_agent_session(&session).await.unwrap();
    }

    // Confirm raw DB casing of the three in-flight statuses.
    let db_statuses: Vec<String> = sqlx::query_scalar(
        "SELECT status FROM agent_session WHERE status IN ('active', 'Processing', 'Waiting') ORDER BY created_at",
    )
    .fetch_all(store.read_pool())
    .await
    .unwrap();
    assert_eq!(db_statuses.len(), 3, "raw statuses: {db_statuses:?}");

    // Narrow scan must return only Active, Processing, Waiting without needing
    // agent_session_prompt rows.
    sqlx::query("DELETE FROM agent_session_prompt")
        .execute(store.write_pool())
        .await
        .unwrap();
    let stale = store.list_stale_in_flight_agent_sessions().await.unwrap();
    let statuses: Vec<AgentStatus> = stale.iter().map(|s| s.status).collect();
    assert_eq!(
        statuses,
        vec![
            AgentStatus::Active,
            AgentStatus::Waiting,
            AgentStatus::Processing,
        ]
    );
    assert!(stale.iter().all(|s| s.workspace_id == ws));
}

#[tokio::test]
async fn startup_orphan_payload_sweep_uses_covering_pk_index_and_reaps_orphans() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::from("ws-orphan-sweep");
    store
        .insert_workspace(&sample_workspace(&ws, "Orphan Sweep", false))
        .await
        .unwrap();
    let agent = AgentId::from("agent-orphan-sweep");
    store
        .insert_agent_session(&sample_agent_session(&agent, &ws))
        .await
        .unwrap();

    // Verify EXPLAIN QUERY PLAN uses the compact covering PK autoindex on
    // agent_message_payload instead of scanning the bloated table B-tree.
    let plan_rows: Vec<String> = sqlx::query(sqlx::AssertSqlSafe(format!(
        "EXPLAIN QUERY PLAN {}",
        crate::ORPHANED_PAYLOAD_SWEEP_SQL
    )))
    .fetch_all(store.read_pool())
    .await
    .unwrap()
    .iter()
    .map(|row| row.get::<String, _>("detail"))
    .collect();
    let joined = plan_rows.join("\n");
    assert!(
        joined.contains("COVERING INDEX sqlite_autoindex_agent_message_payload_1"),
        "expected covering PK index scan on agent_message_payload, got:\n{joined}"
    );

    // Seed one live message + payload and one orphaned pre-staged payload row.
    let live_msg = store
        .append_agent_message(
            &agent,
            "assistant",
            &serde_json::json!([{"type": "text", "text": "live"}]),
            &now_iso(),
        )
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO agent_message_payload (message_id, block_ordinal, kind, agent_id, encoding, body) \
         VALUES (?, 0, 'tool_result_output', ?, 'none', X'7B7D'), \
                ('msg-orphan', 0, 'tool_result_output', ?, 'none', X'7B7D')",
    )
    .bind(&live_msg.id)
    .bind(&agent.0)
    .bind(&agent.0)
    .execute(store.write_pool())
    .await
    .unwrap();
    store.close().await;
    drop(store);

    // Reopening via open_for_daemon must reap the orphan and keep the live row.
    let owned = Store::open_for_daemon(&tmp.path)
        .await
        .expect("open_for_daemon");
    let remaining: Vec<String> =
        sqlx::query_scalar("SELECT message_id FROM agent_message_payload ORDER BY message_id")
            .fetch_all(owned.read_pool())
            .await
            .unwrap();
    assert_eq!(remaining, vec![live_msg.id]);
    owned.close().await;
}

#[tokio::test]
async fn sqlite_pool_pragmas_apply_to_owned_and_unowned_pools_without_mmap() {
    for owned in [false, true] {
        let tmp = TempDb::new();
        let store = if owned {
            Store::open_for_daemon(&tmp.path).await.unwrap()
        } else {
            Store::open(&tmp.path).await.unwrap()
        };

        let write_cache: i64 = sqlx::query_scalar("PRAGMA cache_size")
            .fetch_one(store.write_pool())
            .await
            .unwrap();
        let write_temp: i64 = sqlx::query_scalar("PRAGMA temp_store")
            .fetch_one(store.write_pool())
            .await
            .unwrap();
        let write_mmap: i64 = sqlx::query_scalar("PRAGMA mmap_size")
            .fetch_one(store.write_pool())
            .await
            .unwrap();
        assert_eq!(write_cache, -16_000, "owned={owned}");
        assert_eq!(write_temp, 2, "temp_store=MEMORY (2), owned={owned}");
        assert_eq!(
            write_mmap, 0,
            "mmap_size must remain disabled, owned={owned}"
        );

        let read_cache: i64 = sqlx::query_scalar("PRAGMA cache_size")
            .fetch_one(store.read_pool())
            .await
            .unwrap();
        let read_temp: i64 = sqlx::query_scalar("PRAGMA temp_store")
            .fetch_one(store.read_pool())
            .await
            .unwrap();
        let read_mmap: i64 = sqlx::query_scalar("PRAGMA mmap_size")
            .fetch_one(store.read_pool())
            .await
            .unwrap();
        assert_eq!(read_cache, -4_000, "owned={owned}");
        assert_eq!(read_temp, 2, "temp_store=MEMORY (2), owned={owned}");
        assert_eq!(
            read_mmap, 0,
            "mmap_size must remain disabled, owned={owned}"
        );

        store.close().await;
    }
}

#[tokio::test]
async fn list_note_versions_full_matches_summary_plus_get_in_order() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws1 = WorkspaceId::from("ws-nv-1");
    let ws2 = WorkspaceId::from("ws-nv-2");
    store
        .insert_workspace(&sample_workspace(&ws1, "NV1", false))
        .await
        .unwrap();
    store
        .insert_workspace(&sample_workspace(&ws2, "NV2", false))
        .await
        .unwrap();

    let note_id = NoteId::from("spec");
    let mut note1 = task_note(&ws1, "Spec 1", None);
    note1.id = note_id.clone();
    note1.content = "line 1".to_string();
    let author = version_author();
    store
        .insert_note_with_version(&note1, &author, "2026-01-01T00:00:01Z")
        .await
        .unwrap();
    for v in 2..=5 {
        note1.content = format!("line 1\nline {v}");
        store
            .append_note_version(&note1, &author, &format!("2026-01-01T00:00:0{v}Z"), v)
            .await
            .unwrap();
    }

    // Same note_id in another workspace must not leak into ws1's full list.
    let mut note2 = task_note(&ws2, "Spec 2", None);
    note2.id = note_id.clone();
    note2.content = "other workspace".to_string();
    store
        .insert_note_with_version(&note2, &author, "2026-01-01T00:00:10Z")
        .await
        .unwrap();

    let full = store.list_note_versions_full(&ws1, &note_id).await.unwrap();
    let summaries = store.list_note_versions(&ws1, &note_id).await.unwrap();
    assert_eq!(full.len(), 5);
    assert_eq!(full.len(), summaries.len());
    for (got, summary) in full.iter().zip(&summaries) {
        let single = store
            .get_note_version(&ws1, &note_id, summary.v)
            .await
            .unwrap();
        assert_eq!(got, &single);
    }
}

#[tokio::test]
async fn payload_hydration_parity_across_offload_threshold() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::from("ws-hydrate-parity");
    store
        .insert_workspace(&sample_workspace(&ws, "Hydrate", false))
        .await
        .unwrap();
    let agent = AgentId::from("agent-hydrate-parity");
    store
        .insert_agent_session(&sample_agent_session(&agent, &ws))
        .await
        .unwrap();

    // Small externalized payload (below 32 KiB compressed threshold: inline decode).
    let small_output = "a".repeat(8_192);
    // High-entropy payload whose compressed size exceeds 32 KiB (hits spawn_blocking offload).
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut large_output = String::with_capacity(64 * 1024);
    for _ in 0..(64 * 1024) {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let ch = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
            [((state >> 58) & 63) as usize];
        large_output.push(ch as char);
    }

    let small_content = serde_json::json!([
        {"type": "tool_result", "toolCallId": "tc-small", "output": small_output},
    ]);
    let large_content = serde_json::json!([
        {"type": "tool_result", "toolCallId": "tc-large", "output": large_output},
    ]);

    let _m1 = store
        .append_agent_message(&agent, "assistant", &small_content, &now_iso())
        .await
        .unwrap();
    let m2 = store
        .append_agent_message(&agent, "assistant", &large_content, &now_iso())
        .await
        .unwrap();

    // Confirm the large payload's compressed bytes genuinely exceed the 32 KiB
    // offload threshold so this test exercises the spawn_blocking path.
    let large_stored_bytes: i64 =
        sqlx::query_scalar("SELECT LENGTH(body) FROM agent_message_payload WHERE message_id = ?")
            .bind(&m2.id)
            .fetch_one(store.read_pool())
            .await
            .unwrap();
    assert!(
        usize::try_from(large_stored_bytes).unwrap()
            > crate::message_payload::DECODE_OFFLOAD_THRESHOLD_BYTES,
        "expected compressed body > 32 KiB, got {large_stored_bytes}"
    );

    let all = store.get_agent_messages(&agent, None).await.unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].content, small_content);
    assert_eq!(all[1].content, large_content);

    let page = store.get_agent_messages_page(&agent, 0, 10).await.unwrap();
    assert_eq!(page[0].content, small_content);
    assert_eq!(page[1].content, large_content);

    let last = store
        .get_last_non_system_message(&agent)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(last.content, large_content);

    let (by_id, pruned) = store
        .get_agent_message_by_id_with_pruned(&agent, &m2.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(by_id.content, large_content);
    assert!(pruned.is_empty());

    let (by_block, block_pruned) = store
        .get_agent_message_for_block_with_pruned(&agent, &m2.id, |_| Some(0))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(by_block.content, large_content);
    assert!(block_pruned.is_empty());

    let replay = store
        .get_agent_messages_for_replay(&agent, 256)
        .await
        .unwrap();
    assert_eq!(replay.len(), 2);
    let replay_output = replay[1].content[0]["output"].as_str().unwrap();
    assert!(
        replay_output.starts_with(&large_output[..64]),
        "replay preview must carry prefix of decoded large payload"
    );
    assert!(replay_output.len() < large_output.len());
}

#[tokio::test]
async fn script_readiness_contract_round_trips_single_and_bulk() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let script = intent_core::Script {
        purpose: intent_core::ScriptPurpose::Saved,
        archived_at: None,
        last_run: None,
        id: "s-health".to_string(),
        workspace_id: "ws-1".to_string(),
        name: "dev".to_string(),
        command: "npm run dev".to_string(),
        cwd: None,
        env: None,
        mode: intent_core::ScriptMode::Service,
        category: None,
        source: "user".to_string(),
        auto_start: None,
        created_at: now_iso(),
        updated_at: None,
        remote_author: None,
        health_url: Some("/health?x=1".to_string()),
        ready_pattern: None,
    };
    store.upsert_script(&script).await.expect("insert");
    store
        .upsert_scripts(&[
            intent_core::Script {
                id: "s-pattern".to_string(),
                health_url: None,
                ready_pattern: Some("Listening on".to_string()),
                ..script.clone()
            },
            intent_core::Script {
                id: "s-plain".to_string(),
                health_url: None,
                ready_pattern: None,
                ..script.clone()
            },
        ])
        .await
        .expect("bulk insert");
    let ws = WorkspaceId::from("ws-1");
    let get = |id: &'static str| {
        let store = store.clone();
        let ws = ws.clone();
        async move {
            store
                .get_script_in_workspace(&ws, id)
                .await
                .expect("get")
                .expect("present")
        }
    };
    let health = get("s-health").await;
    assert_eq!(health.health_url.as_deref(), Some("/health?x=1"));
    assert_eq!(health.ready_pattern, None);
    let pattern = get("s-pattern").await;
    assert_eq!(pattern.ready_pattern.as_deref(), Some("Listening on"));
    let plain = serde_json::to_value(get("s-plain").await).unwrap();
    assert!(plain.get("healthUrl").is_none() && plain.get("readyPattern").is_none());
}
