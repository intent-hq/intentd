//! Tests for the LNI-1 auto-commit-on-idle subscriber.

use std::path::PathBuf;

use git2::{Repository, Signature};
use intent_core::events::AGENT_IDLE;
use intent_core::{
    now_iso, AgentId, AgentSession, AgentStatus, ContentType, Error, Event, EventActor, Note,
    NoteId, NoteMetadata, NoteVisibility, Workspace, WorkspaceId,
};
use intent_store::{NewTrackedChange, Store};
use serde_json::json;

use crate::auto_commit::{
    is_generation_timeout, is_meaningful_agent_name, is_normal_finish_reason, normalize_subject,
    parse_commit_message_json, AutoCommitJob, AUTO_COMMIT_JOB,
};
use crate::Services;

/// RAII temp `SQLite` store: the db (and its `-wal`/`-shm` sidecars) live in a
/// guarded temp dir removed on drop — including on panic — unless
/// `INTENTD_TEST_KEEP_TMP` (non-empty) is set.
struct TempDb {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

impl TempDb {
    fn new() -> Self {
        let dir = crate::tests::test_tempdir("intentd-acommit-");
        let path = dir.path().join("store.db");
        Self { _dir: dir, path }
    }
}

/// RAII git repo in a guarded temp dir (removed on drop, including on panic,
/// unless `INTENTD_TEST_KEEP_TMP` is set). `dir` mirrors the guard's path so
/// call sites keep reading `repo.dir`.
struct GitRepo {
    _guard: tempfile::TempDir,
    dir: PathBuf,
}

fn init_git_repo() -> GitRepo {
    let guard = crate::tests::test_tempdir("intentd-ac-");
    let dir = guard.path().to_path_buf();
    let repo = Repository::init(&dir).unwrap();
    let mut cfg = repo.config().unwrap();
    cfg.set_str("user.name", "Test").unwrap();
    cfg.set_str("user.email", "test@example.com").unwrap();
    // Seed commit so HEAD exists.
    std::fs::write(dir.join("seed.txt"), "seed\n").unwrap();
    let mut index = repo.index().unwrap();
    index.add_path(std::path::Path::new("seed.txt")).unwrap();
    index.write().unwrap();
    let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
    let sig = Signature::now("Test", "test@example.com").unwrap();
    repo.commit(Some("HEAD"), &sig, &sig, "seed", &tree, &[])
        .unwrap();
    GitRepo { _guard: guard, dir }
}

fn workspace_with_repo(id: &WorkspaceId, repo: &GitRepo) -> Workspace {
    let ts = now_iso();
    Workspace {
        id: id.clone(),
        title: "WS".to_string(),
        branch: "main".to_string(),
        created_at: ts.clone(),
        updated_at: ts,
        worktree_path: Some(repo.dir.to_string_lossy().to_string()),
        ..Default::default()
    }
}

fn task_note(ws: &WorkspaceId, id: &str, title: &str) -> Note {
    let ts = now_iso();
    Note {
        id: NoteId::from(id),
        workspace_id: ws.clone(),
        title: title.to_string(),
        content: format!("# {title}\n"),
        content_type: ContentType::Markdown,
        tags: vec![],
        is_pinned: false,
        is_archived: false,
        is_default: false,
        parent_id: None,
        visibility: NoteVisibility::Workspace,
        metadata: NoteMetadata::default(),
        created_at: ts.clone(),
        updated_at: ts,
        rev: 0,
    }
}

fn session(
    id: &str,
    ws: &WorkspaceId,
    task_note_id: Option<&str>,
    skip_auto_commit: bool,
    name: &str,
    name_explicitly_set: bool,
) -> AgentSession {
    let ts = now_iso();
    AgentSession {
        id: AgentId::from(id),
        workspace_id: ws.clone(),
        name: name.to_string(),
        name_explicitly_set,
        status: AgentStatus::Active,
        is_active: true,
        task_note_id: task_note_id.map(NoteId::from),
        skip_auto_commit,
        created_at: ts.clone(),
        updated_at: ts,
        ..Default::default()
    }
}

fn idle_event(ws: &WorkspaceId, agent: &str, finish_reason: &str) -> Event {
    Event {
        id: uuid::Uuid::new_v4().to_string(),
        workspace_id: ws.clone(),
        timestamp: now_iso(),
        event_type: AGENT_IDLE.to_string(),
        actor: EventActor {
            actor_type: intent_core::ActorType::System,
            id: Some("test".to_string()),
            name: None,
            email: None,
            model: None,
            metadata: None,
        },
        session_id: Some(agent.to_string()),
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: json!({
            "agentId": agent,
            "reason": "stream_complete",
            "finishReason": finish_reason,
            "status": "idle",
        }),
    }
}

async fn setup_dirty_workspace(repo: &GitRepo) -> (TempDb, Services, WorkspaceId) {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    let ws = workspace_with_repo(&ws_id, repo);
    store.insert_workspace(&ws).await.expect("insert ws");
    // Make the worktree dirty so git_agent_commit has something to stage.
    std::fs::write(repo.dir.join("change.txt"), "agent edit\n").unwrap();
    // Inject a missing auggie path so generation falls back to the deterministic
    // subject, preserving pre-LLM test semantics.
    let services = Services::new_with_file_secrets(
        store,
        intent_core::FileSecretStore::with_path(tmp.path.with_extension("secrets.json")),
    )
    .with_auggie_bin(PathBuf::from("/nonexistent/intentd-test/auggie"));
    (tmp, services, ws_id)
}

/// Attribute `change.txt` (the dirty file from `setup_dirty_workspace`) to
/// `agent`: `git_agent_commit`'s no-files fallback commits only the paths the
/// tracked-changes pipeline attributes to the committing agent (monorepo#939),
/// so idle auto-commit tests that expect a commit must record attribution.
async fn attribute_dirty_change(svc: &Services, ws: &WorkspaceId, agent: &str) {
    let change = NewTrackedChange {
        workspace_id: ws.clone(),
        path: "change.txt".to_string(),
        stage: "unstaged".to_string(),
        status: "added".to_string(),
        agent_id: Some(agent.to_string()),
        session_id: None,
        turn: None,
        commit_hash: None,
        old_blob_sha: None,
        new_blob_sha: None,
        additions: 1,
        deletions: 0,
    };
    svc.store().upsert_tracked_change(&change).await.unwrap();
}

#[test]
fn normalize_subject_collapses_whitespace_and_clamps() {
    let raw = "  Fix\n the\tthing  ";
    assert_eq!(normalize_subject(raw), "Fix the thing");
    let long = "x".repeat(100);
    assert_eq!(normalize_subject(&long).chars().count(), 72);
}

#[test]
fn finish_reason_allowlist() {
    assert!(is_normal_finish_reason(Some("end_turn")));
    assert!(is_normal_finish_reason(Some("max_tokens")));
    assert!(is_normal_finish_reason(Some("max_turn_requests")));
    assert!(is_normal_finish_reason(Some("stream_complete")));
    assert!(!is_normal_finish_reason(Some("cancelled")));
    assert!(!is_normal_finish_reason(Some("refusal")));
    assert!(!is_normal_finish_reason(Some("error")));
    assert!(!is_normal_finish_reason(Some("provider_stopped")));
    assert!(!is_normal_finish_reason(None));
}

#[test]
fn meaningful_name_requires_explicit_set_and_nonempty() {
    let ws = WorkspaceId::from("ws-1");
    let auto = session("agent-a", &ws, None, false, "Agent abc123", false);
    assert!(!is_meaningful_agent_name(&auto));
    let named = session("agent-b", &ws, None, false, "Implementor", true);
    assert!(is_meaningful_agent_name(&named));
    let blank = session("agent-c", &ws, None, false, "   ", true);
    assert!(!is_meaningful_agent_name(&blank));
}

fn last_commit_trailers(dir: &std::path::Path) -> (Option<String>, Option<String>, String) {
    let commits = intent_git::history::history(dir, 1).unwrap();
    let head = commits.into_iter().next().expect("at least one commit");
    (head.agent_id, head.linked_note_id, head.message)
}

/// Registry with `model.defaultProvider = "auggie"` so the completeOnce
/// provider gate is open: unset settings resolve the gate CLOSED, so
/// generation tests that expect the CLI to be reached must opt in explicitly.
#[cfg(unix)]
fn auggie_active_registry() -> (tempfile::TempDir, std::sync::Arc<crate::SettingsRegistry>) {
    let config_dir = tempfile::tempdir().expect("temp config dir");
    let registry = std::sync::Arc::new(
        crate::SettingsRegistry::load(config_dir.path().join("config.toml"))
            .expect("load registry"),
    );
    registry
        .apply(&[("model.defaultProvider".to_string(), json!("auggie"))])
        .expect("set model.defaultProvider");
    (config_dir, registry)
}

/// Fake auggie CLI inside an RAII temp dir; keep the returned guard alive for
/// the duration of the test (dropping it removes the dir).
#[cfg(unix)]
fn fake_auggie(tag: &str, body: &str) -> (tempfile::TempDir, PathBuf) {
    use std::os::unix::fs::PermissionsExt;
    let dir = crate::tests::test_tempdir(&format!("intentd-acommit-{tag}-"));
    let bin = dir.path().join("auggie");
    std::fs::write(&bin, format!("#!/bin/sh\ncat > /dev/null\n{body}\n")).unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    (dir, bin)
}

#[intent_test_macros::daemon_test]
async fn task_linked_idle_commits_with_both_trailers() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let note = task_note(&ws_id, "task-1", "Port auto-commit");
    svc.store().insert_note(&note).await.unwrap();
    let agent = session("agent-a1", &ws_id, Some("task-1"), false, "Builder", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-a1").await;
    let event = idle_event(&ws_id, "agent-a1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;

    let (agent_id, linked_note_id, message) = last_commit_trailers(&repo.dir);
    assert_eq!(agent_id.as_deref(), Some("agent-a1"));
    assert_eq!(linked_note_id.as_deref(), Some("task-1"));
    // Subject falls back to the task note title.
    assert!(
        message.starts_with("Port auto-commit"),
        "subject: {message}"
    );
}

/// A direct-checkout workspace persisting only `repositoryPath`
/// (monorepo#3778) must still auto-commit on idle: the path resolution falls
/// back to `repositoryPath` instead of silently skipping on the missing
/// `worktreePath`.
#[intent_test_macros::daemon_test]
async fn repository_only_workspace_auto_commits_via_repository_path() {
    let repo = init_git_repo();
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    let mut ws = workspace_with_repo(&ws_id, &repo);
    ws.worktree_path = None;
    ws.repository_path = Some(repo.dir.to_string_lossy().to_string());
    store.insert_workspace(&ws).await.expect("insert ws");
    std::fs::write(repo.dir.join("change.txt"), "agent edit\n").unwrap();
    let svc = Services::new_isolated(store)
        .with_auggie_bin(PathBuf::from("/nonexistent/intentd-test/auggie"));

    let agent = session("agent-r1", &ws_id, None, false, "Builder", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-r1").await;
    let event = idle_event(&ws_id, "agent-r1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;

    let (agent_id, _linked, _message) = last_commit_trailers(&repo.dir);
    assert_eq!(
        agent_id.as_deref(),
        Some("agent-r1"),
        "repository-only workspace must auto-commit via repositoryPath fallback"
    );
}

#[intent_test_macros::daemon_test]
async fn auto_commit_disabled_setting_is_silent_skip() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let config_dir = tempfile::tempdir().expect("temp config dir");
    let registry = std::sync::Arc::new(
        crate::SettingsRegistry::load(config_dir.path().join("config.toml"))
            .expect("load registry"),
    );
    registry
        .apply(&[("git.autoCommit".to_string(), serde_json::json!(false))])
        .unwrap();
    let svc = svc.with_settings_registry(registry);
    let agent = session("agent-d1", &ws_id, None, false, "X", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    let event = idle_event(&ws_id, "agent-d1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;
    // No commit beyond the seed.
    let commits = intent_git::history::history(&repo.dir, 5).unwrap();
    assert_eq!(commits.len(), 1, "no new commit when auto-commit disabled");
}

#[intent_test_macros::daemon_test]
async fn workspace_override_disabled_is_silent_skip() {
    // Global git.autoCommit stays at its default (true); the persisted
    // per-workspace override (false) must win at the idle-commit gate.
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    svc.store()
        .set_workspace_auto_commit(&ws_id, false)
        .await
        .unwrap();
    let agent = session("agent-w1", &ws_id, None, false, "X", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-w1").await;
    let event = idle_event(&ws_id, "agent-w1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;
    let commits = intent_git::history::history(&repo.dir, 5).unwrap();
    assert_eq!(
        commits.len(),
        1,
        "workspace override=false blocks the commit"
    );
}

#[intent_test_macros::daemon_test]
async fn workspace_override_enabled_beats_global_disabled() {
    // Global git.autoCommit=false, workspace override=true → commit proceeds.
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let config_dir = tempfile::tempdir().expect("temp config dir");
    let registry = std::sync::Arc::new(
        crate::SettingsRegistry::load(config_dir.path().join("config.toml"))
            .expect("load registry"),
    );
    registry
        .apply(&[("git.autoCommit".to_string(), serde_json::json!(false))])
        .unwrap();
    let svc = svc.with_settings_registry(registry);
    svc.store()
        .set_workspace_auto_commit(&ws_id, true)
        .await
        .unwrap();
    let agent = session("agent-w2", &ws_id, None, false, "Override Agent", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-w2").await;
    let event = idle_event(&ws_id, "agent-w2", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;
    let (agent_id, _, _) = last_commit_trailers(&repo.dir);
    assert_eq!(
        agent_id.as_deref(),
        Some("agent-w2"),
        "workspace override=true must beat global=false"
    );
}

#[tokio::test]
async fn session_skip_auto_commit_is_silent_skip() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let agent = session("agent-s1", &ws_id, Some("task-1"), true, "X", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    let event = idle_event(&ws_id, "agent-s1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;
    let commits = intent_git::history::history(&repo.dir, 5).unwrap();
    assert_eq!(commits.len(), 1);
}

#[intent_test_macros::daemon_test]
async fn clean_tree_is_silent_skip() {
    let repo = init_git_repo();
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    let ws = workspace_with_repo(&ws_id, &repo);
    store.insert_workspace(&ws).await.unwrap();
    let svc = Services::new_isolated(store);
    let agent = session("agent-c1", &ws_id, None, false, "X", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    let event = idle_event(&ws_id, "agent-c1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;
    let commits = intent_git::history::history(&repo.dir, 5).unwrap();
    assert_eq!(commits.len(), 1);
}

#[intent_test_macros::daemon_test]
async fn index_refresh_failure_does_not_repeat_auto_commit() {
    let repo = init_git_repo();
    let (_tmp, svc, ws) = setup_dirty_workspace(&repo).await;
    let agent = session("agent-refresh", &ws, None, false, "Builder", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws, "agent-refresh").await;
    std::fs::write(repo.dir.join("unrelated.txt"), "other actor\n").unwrap();
    intent_git::stage::stage(&repo.dir, &["unrelated.txt".to_string()]).unwrap();
    let git = Repository::open(&repo.dir).unwrap();
    let parent = git.head().unwrap().target().unwrap();
    let index_before = std::fs::read(git.path().join("index")).unwrap();
    let lock = git.path().join("index.lock");
    std::fs::write(&lock, "held by test\n").unwrap();
    let event = idle_event(&ws, "agent-refresh", "end_turn");

    svc.handle_agent_idle_auto_commit(&event).await;
    let committed = git.head().unwrap().peel_to_commit().unwrap();
    assert_ne!(committed.id(), parent);
    assert_eq!(committed.parent_id(0).unwrap(), parent);
    assert!(committed
        .tree()
        .unwrap()
        .get_name("unrelated.txt")
        .is_none());
    assert_eq!(
        std::fs::read(git.path().join("index")).unwrap(),
        index_before
    );
    assert_eq!(
        svc.store()
            .list_tracked_changes(&ws)
            .await
            .unwrap()
            .iter()
            .find(|r| r.path == "change.txt")
            .unwrap()
            .stage,
        "committed"
    );

    // Both with the lock held and after it is released, a later idle event
    // cannot recommit the stale index or sweep in another actor's staged work.
    svc.handle_agent_idle_auto_commit(&event).await;
    std::fs::remove_file(lock).unwrap();
    svc.handle_agent_idle_auto_commit(&event).await;
    assert_eq!(git.head().unwrap().target(), Some(committed.id()));
    assert_eq!(
        std::fs::read(git.path().join("index")).unwrap(),
        index_before
    );
    assert_eq!(intent_git::history::history(&repo.dir, 5).unwrap().len(), 2);
}

#[intent_test_macros::daemon_test]
async fn non_task_agent_commits_with_agent_id_only() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let agent = session("agent-n1", &ws_id, None, false, "Custom Builder", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-n1").await;
    let event = idle_event(&ws_id, "agent-n1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;
    let (agent_id, linked, message) = last_commit_trailers(&repo.dir);
    assert_eq!(agent_id.as_deref(), Some("agent-n1"));
    assert!(
        linked.is_none(),
        "non-task agent must not write Linked-Note-Id"
    );
    assert!(message.starts_with("Custom Builder"), "subject: {message}");
}

#[tokio::test]
async fn non_normal_finish_reason_skips() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let agent = session("agent-x1", &ws_id, None, false, "X", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    let event = idle_event(&ws_id, "agent-x1", "cancelled");
    svc.handle_agent_idle_auto_commit(&event).await;
    let commits = intent_git::history::history(&repo.dir, 5).unwrap();
    assert_eq!(commits.len(), 1);
}

#[tokio::test]
async fn missing_agent_id_event_is_a_no_op() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let mut event = idle_event(&ws_id, "agent-x", "end_turn");
    event.data = json!({ "finishReason": "end_turn" });
    svc.handle_agent_idle_auto_commit(&event).await;
    let commits = intent_git::history::history(&repo.dir, 5).unwrap();
    assert_eq!(commits.len(), 1);
}

#[intent_test_macros::daemon_test]
async fn fallback_subject_uses_default_for_auto_named_non_task_agent() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    // Auto-generated name pattern → name_explicitly_set = false.
    let agent = session("agent-f1", &ws_id, None, false, "Agent abc123", false);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-f1").await;
    let event = idle_event(&ws_id, "agent-f1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;
    let (_a, _l, message) = last_commit_trailers(&repo.dir);
    assert!(message.starts_with("Agent changes"), "subject: {message}");
}

#[intent_test_macros::daemon_test]
async fn idle_auto_commit_does_not_sweep_unattributed_changes() {
    // monorepo#939 regression: the idle auto-commit path must only commit the
    // paths attributed to the idle agent — another actor's dirty file stays
    // in the worktree.
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    std::fs::write(repo.dir.join("unattributed.txt"), "someone else\n").unwrap();
    let agent = session("agent-u1", &ws_id, None, false, "Scoped Agent", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-u1").await;
    let event = idle_event(&ws_id, "agent-u1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;

    let commits = intent_git::history::history(&repo.dir, 5).unwrap();
    assert_eq!(commits.len(), 2, "exactly one auto-commit landed");
    let head = &commits[0];
    assert_eq!(
        head.files.as_deref(),
        Some(&["change.txt".to_string()][..]),
        "only the attributed path was committed"
    );
    assert!(
        repo.dir.join("unattributed.txt").exists(),
        "unattributed file still on disk"
    );
    let status = intent_git::status::status(&repo.dir).unwrap();
    let status = serde_json::to_value(&status).unwrap();
    let files = status["files"].as_array().unwrap();
    assert!(
        files.iter().any(|f| f["path"] == json!("unattributed.txt")),
        "unattributed file still dirty after auto-commit: {files:?}"
    );
}

#[intent_test_macros::daemon_test]
async fn idle_auto_commit_with_no_attributed_paths_is_silent_skip() {
    // Dirty worktree but zero tracked-change rows for the idle agent: the
    // attribution-filtered fallback yields an empty commit set, which the
    // subscriber treats as a silent skip (no commit, no sweep).
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let agent = session("agent-e1", &ws_id, None, false, "Empty Agent", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    // No attribute_dirty_change() call — nothing is attributed to agent-e1.
    let event = idle_event(&ws_id, "agent-e1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;
    let commits = intent_git::history::history(&repo.dir, 5).unwrap();
    assert_eq!(commits.len(), 1, "no commit beyond the seed");
    let status = intent_git::status::status(&repo.dir).unwrap();
    let status = serde_json::to_value(&status).unwrap();
    let files = status["files"].as_array().unwrap();
    assert!(
        files.iter().any(|f| f["path"] == json!("change.txt")),
        "dirty file untouched by the skip: {files:?}"
    );
}

#[intent_test_macros::daemon_test]
async fn idle_auto_commit_ignores_other_agents_attribution() {
    // Attribution rows exist, but for a different agent: the idle agent's
    // attributed set is still empty, so nothing is committed.
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let agent = session("agent-o1", &ws_id, None, false, "Other Agent", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-somebody-else").await;
    let event = idle_event(&ws_id, "agent-o1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;
    let commits = intent_git::history::history(&repo.dir, 5).unwrap();
    assert_eq!(commits.len(), 1, "no commit beyond the seed");
}

#[test]
fn parse_commit_message_accepts_clean_json() {
    let parsed = parse_commit_message_json(r#"{"subject": "feat: add feature"}"#).unwrap();
    assert_eq!(parsed, "feat: add feature");
}

#[test]
fn parse_commit_message_accepts_fenced_json() {
    let output = "```json\n{\"subject\": \"fix: repair parser\"}\n```";
    assert_eq!(
        parse_commit_message_json(output).unwrap(),
        "fix: repair parser"
    );
    let bare_fence = "```\n{\"subject\": \"fix: repair parser\"}\n```";
    assert_eq!(
        parse_commit_message_json(bare_fence).unwrap(),
        "fix: repair parser"
    );
}

#[test]
fn parse_commit_message_accepts_json_with_surrounding_prose() {
    let output = "Here is the commit message:\n{\"subject\": \"chore: tidy up\"}\nHope that helps!";
    assert_eq!(parse_commit_message_json(output).unwrap(), "chore: tidy up");
}

#[test]
fn parse_commit_message_skips_brace_blob_before_valid_object() {
    // A `{...}` blob in leading prose — whether malformed or a parseable
    // object with a blank subject — must not mask a later valid object.
    let malformed_first = r#"Sure {ok}: {"subject": "feat: x"}"#;
    assert_eq!(
        parse_commit_message_json(malformed_first).unwrap(),
        "feat: x"
    );
    let empty_subject_first = r#"{"subject": ""} then the answer {"subject": "feat: y"}"#;
    assert_eq!(
        parse_commit_message_json(empty_subject_first).unwrap(),
        "feat: y"
    );
}

#[test]
fn parse_commit_message_first_valid_object_wins() {
    let output = r#"{"subject": "feat: first"} {"subject": "feat: second"}"#;
    assert_eq!(parse_commit_message_json(output).unwrap(), "feat: first");
}

#[test]
fn parse_commit_message_composes_multiline_body() {
    // A body with escaped `\n` sequences composes into real newlines.
    let output = r#"{"subject": "feat: add retry", "body": "Adds retry.\n\n- backoff\n- jitter"}"#;
    assert_eq!(
        parse_commit_message_json(output).unwrap(),
        "feat: add retry\n\nAdds retry.\n\n- backoff\n- jitter"
    );
}

#[test]
fn parse_commit_message_composes_subject_and_body() {
    let output = r#"{"subject": "feat: add feature", "body": "Explains what and why."}"#;
    assert_eq!(
        parse_commit_message_json(output).unwrap(),
        "feat: add feature\n\nExplains what and why."
    );
    // Null / empty / whitespace-only bodies compose to the bare subject.
    assert_eq!(
        parse_commit_message_json(r#"{"subject": "feat: solo", "body": null}"#).unwrap(),
        "feat: solo"
    );
    assert_eq!(
        parse_commit_message_json(r#"{"subject": "feat: solo", "body": "   "}"#).unwrap(),
        "feat: solo"
    );
}

#[test]
fn parse_commit_message_rejects_missing_or_empty_subject() {
    assert!(parse_commit_message_json(r#"{"body": "no subject here"}"#).is_none());
    assert!(parse_commit_message_json(r#"{"subject": ""}"#).is_none());
    assert!(parse_commit_message_json(r#"{"subject": "   "}"#).is_none());
}

#[test]
fn parse_commit_message_rejects_non_json_output() {
    assert!(parse_commit_message_json("no json here").is_none());
    assert!(parse_commit_message_json("{\"subject\": \"feat: unterminated").is_none());
    assert!(parse_commit_message_json("feat: bare commit message").is_none());
}

#[test]
fn parse_commit_message_rejects_empty_output() {
    assert!(parse_commit_message_json("").is_none());
    assert!(parse_commit_message_json("   \n  ").is_none());
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn generated_message_replaces_fallback_subject() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let (_bin_dir, bin) = fake_auggie(
        "gen-ok",
        r#"printf '{"subject": "feat: implement auto-commit"}'"#,
    );
    let (_config_dir, registry) = auggie_active_registry();
    let svc = svc.with_auggie_bin(bin).with_settings_registry(registry);
    let agent = session("agent-g1", &ws_id, None, false, "Builder", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-g1").await;
    let event = idle_event(&ws_id, "agent-g1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;
    let (_a, _l, message) = last_commit_trailers(&repo.dir);
    assert!(
        message.starts_with("feat: implement auto-commit"),
        "got: {message}"
    );
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn generation_uses_commit_quick_action_override() {
    // monorepo#1734: the auto-commit path calls agent.completeOnce with
    // `type: "commit"`, so the user's commit quick-action override reaches
    // the CLI. The fake auggie echoes its argv into the generated subject.
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    // The argv includes `--mcp-config {"mcpServers":{}}`, so strip double
    // quotes before embedding it in the JSON string to keep the reply valid.
    let (_bin_dir, bin) = fake_auggie(
        "gen-quick-action",
        r#"args=$(printf '%s' "$*" | tr -d '"')
printf '{"subject": "feat: %s"}' "$args""#,
    );
    let (_config_dir, registry) = auggie_active_registry();
    registry
        .apply(&[(
            "quickActions.typeOverrides".to_string(),
            json!({ "commit": "haiku4.5" }),
        )])
        .expect("set commit override");
    let svc = svc.with_auggie_bin(bin).with_settings_registry(registry);
    let agent = session("agent-q1", &ws_id, None, false, "Builder", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-q1").await;
    let event = idle_event(&ws_id, "agent-q1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;
    let (_a, _l, message) = last_commit_trailers(&repo.dir);
    assert!(
        message.contains("--model haiku4.5"),
        "the commit quick-action override must reach the CLI, got: {message}"
    );
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn generation_timeout_falls_back_to_subject() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let (_bin_dir, bin) = fake_auggie("timeout", "sleep 60");
    // Compressed generation budget so the timeout-fallback path runs in
    // milliseconds; the hung CLI is group-reaped when the budget elapses.
    let (_config_dir, registry) = auggie_active_registry();
    let svc = svc
        .with_auggie_bin(bin)
        .with_settings_registry(registry)
        .with_auto_commit_timeout_ms(250);
    let agent = session("agent-t1", &ws_id, None, false, "Timeout Agent", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-t1").await;
    let event = idle_event(&ws_id, "agent-t1", "end_turn");
    let warnings = crate::test_tracing::Warnings::default();
    let guard = warnings.install();
    svc.handle_agent_idle_auto_commit(&event).await;
    drop(guard);
    // monorepo#4032: a stalled CLI must be cut off at the auto-commit budget
    // (250 ms here) — not any interactive-enhancement default — and still
    // yield a non-error commit. The CLI hangs, so only a budget can end the
    // run, and the failure names the budget that did.
    let failures = warnings.containing("generate_auto_commit_message: generation failed");
    assert!(
        matches!(failures.as_slice(), [line]
            if line.contains("One-shot completion timed out after 250ms")),
        "auto-commit was not cut off by its own 250 ms budget: {failures:?}"
    );
    let (_a, _l, message) = last_commit_trailers(&repo.dir);
    // Fell back to the agent name.
    assert!(message.starts_with("Timeout Agent"), "got: {message}");
}

/// intent-hq/intent#5454: the generation budget is 60 s (up from 30 s) so a
/// loaded host produces a real message instead of the fallback subject. The
/// §5.32 120 s `timeoutMs` cap is a compile-time assertion next to the constant.
#[test]
fn generation_budget_is_sixty_seconds() {
    assert_eq!(crate::auto_commit::GENERATION_TIMEOUT_MS, 60_000);
}

/// intent-hq/intent#5454: only budget exhaustion (auggie / ACP timeouts, or
/// the whole budget spent queued for an adapter slot) starts the cool-down.
/// The ACP route wraps transport / JSON-RPC failures as `Error::Internal`
/// too, so a provider error that merely *mentions* a timeout must not count.
#[test]
fn is_generation_timeout_classifies_budget_exhaustion_only() {
    assert!(is_generation_timeout(&Error::Internal(
        "One-shot completion timed out after 60000ms".into()
    )));
    assert!(is_generation_timeout(&Error::Internal(
        "claude: one-shot prompt timed out".into()
    )));
    assert!(is_generation_timeout(&Error::Internal(
        "claude: one-shot session setup timed out".into()
    )));
    assert!(is_generation_timeout(&Error::AdapterBusy {
        provider: "auggie".into(),
        waited_ms: 60_000,
        limit: 4,
    }));
    assert!(!is_generation_timeout(&Error::Internal(
        "auggie exited with status 3".into()
    )));
    assert!(!is_generation_timeout(&Error::Internal(
        "auggie binary not found".into()
    )));
    assert!(!is_generation_timeout(&Error::Internal(
        "claude: one-shot transport failed: request timed out".into()
    )));
    assert!(!is_generation_timeout(&Error::Internal(
        "claude: adapter returned an error: upstream request timed out (-32000)".into()
    )));
    assert!(!is_generation_timeout(&Error::Internal(
        "claude: adapter exited before completing the turn: exit status: 1; stderr: timed out"
            .into()
    )));
}

/// Fake auggie that counts its invocations in a `calls` file beside the
/// script, hangs on the FIRST call (so the compressed budget times it out) and
/// answers a well-formed commit message on every later call. Lets the
/// cool-down tests tell "skipped up front" (call count unchanged, fallback
/// subject) from "generation ran again" (call count grew, generated subject).
#[cfg(unix)]
fn fake_auggie_hang_once(tag: &str) -> (tempfile::TempDir, PathBuf) {
    fake_auggie(
        tag,
        r#"calls="$(dirname "$0")/calls"
n=$(cat "$calls" 2>/dev/null || echo 0)
echo $((n+1)) > "$calls"
if [ "$n" -eq 0 ]; then sleep 60; fi
printf '{"subject": "feat: generated after cool-down"}'"#,
    )
}

#[cfg(unix)]
fn fake_auggie_calls(bin_dir: &tempfile::TempDir) -> u32 {
    std::fs::read_to_string(bin_dir.path().join("calls"))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

/// Re-dirty `change.txt` after an auto-commit landed it, and re-attribute it
/// so the next idle has something to commit again.
#[cfg(unix)]
async fn redirty_change(repo: &GitRepo, svc: &Services, ws: &WorkspaceId, agent: &str) {
    std::fs::write(repo.dir.join("change.txt"), "agent edit, again\n").unwrap();
    attribute_dirty_change(svc, ws, agent).await;
}

/// intent-hq/intent#5454: after a generation timeout the workspace enters a
/// cool-down — the next idle within the window skips generation up front (no
/// CLI spawn, no second wait on the budget) and commits the fallback subject.
#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn generation_timeout_starts_cooldown_that_skips_next_generation() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let (bin_dir, bin) = fake_auggie_hang_once("cooldown");
    let (_config_dir, registry) = auggie_active_registry();
    let svc = svc
        .with_auggie_bin(bin)
        .with_settings_registry(registry)
        .with_auto_commit_timeout_ms(250)
        .with_auto_commit_cooldown_ms(60_000);
    let agent = session("agent-c1", &ws_id, None, false, "Cooldown Agent", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-c1").await;

    // First idle: the CLI hangs, the budget elapses, fallback subject lands.
    svc.handle_agent_idle_auto_commit(&idle_event(&ws_id, "agent-c1", "end_turn"))
        .await;
    assert_eq!(fake_auggie_calls(&bin_dir), 1);
    let (_a, _l, message) = last_commit_trailers(&repo.dir);
    assert!(message.starts_with("Cooldown Agent"), "got: {message}");

    // Second idle inside the window: generation is skipped up front — the CLI
    // (which would now answer successfully) is never spawned.
    redirty_change(&repo, &svc, &ws_id, "agent-c1").await;
    svc.handle_agent_idle_auto_commit(&idle_event(&ws_id, "agent-c1", "end_turn"))
        .await;
    assert_eq!(
        fake_auggie_calls(&bin_dir),
        1,
        "generation ran again inside the cool-down window"
    );
    let (_a, _l, message) = last_commit_trailers(&repo.dir);
    assert!(message.starts_with("Cooldown Agent"), "got: {message}");
}

/// intent-hq/intent#5454: the cool-down expires — once the window has passed
/// the next idle attempts generation again (and, here, succeeds).
#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn generation_cooldown_expires_and_generation_resumes() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let (bin_dir, bin) = fake_auggie_hang_once("cooldown-expiry");
    let (_config_dir, registry) = auggie_active_registry();
    let svc = svc
        .with_auggie_bin(bin)
        .with_settings_registry(registry)
        .with_auto_commit_timeout_ms(250)
        .with_auto_commit_cooldown_ms(300);
    let agent = session("agent-c2", &ws_id, None, false, "Expiry Agent", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-c2").await;

    svc.handle_agent_idle_auto_commit(&idle_event(&ws_id, "agent-c2", "end_turn"))
        .await;
    assert_eq!(fake_auggie_calls(&bin_dir), 1);
    let (_a, _l, message) = last_commit_trailers(&repo.dir);
    assert!(message.starts_with("Expiry Agent"), "got: {message}");

    // Outlive the compressed 300 ms window, then idle again: generation runs
    // and this time the CLI answers.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    redirty_change(&repo, &svc, &ws_id, "agent-c2").await;
    svc.handle_agent_idle_auto_commit(&idle_event(&ws_id, "agent-c2", "end_turn"))
        .await;
    assert_eq!(
        fake_auggie_calls(&bin_dir),
        2,
        "generation did not resume after the cool-down expired"
    );
    let (_a, _l, message) = last_commit_trailers(&repo.dir);
    assert!(
        message.starts_with("feat: generated after cool-down"),
        "got: {message}"
    );
}

/// intent-hq/intent#5454: a non-timeout generation failure (here: a
/// non-zero exit) does NOT start the cool-down — only timeouts do.
#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn non_timeout_generation_failure_does_not_start_cooldown() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let (bin_dir, bin) = fake_auggie(
        "cooldown-exit",
        r#"calls="$(dirname "$0")/calls"
n=$(cat "$calls" 2>/dev/null || echo 0)
echo $((n+1)) > "$calls"
exit 3"#,
    );
    let (_config_dir, registry) = auggie_active_registry();
    let svc = svc
        .with_auggie_bin(bin)
        .with_settings_registry(registry)
        .with_auto_commit_cooldown_ms(60_000);
    let agent = session("agent-c3", &ws_id, None, false, "Exit Agent", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-c3").await;

    svc.handle_agent_idle_auto_commit(&idle_event(&ws_id, "agent-c3", "end_turn"))
        .await;
    assert_eq!(fake_auggie_calls(&bin_dir), 1);
    redirty_change(&repo, &svc, &ws_id, "agent-c3").await;
    svc.handle_agent_idle_auto_commit(&idle_event(&ws_id, "agent-c3", "end_turn"))
        .await;
    assert_eq!(
        fake_auggie_calls(&bin_dir),
        2,
        "a non-timeout failure must not suppress the next generation"
    );
}

/// Like [`fake_auggie_hang_once`] but the script never reads stdin, so a
/// prompt larger than the pipe capacity (64 KiB on Linux) blocks the daemon's
/// stdin write until the child exits.
#[cfg(unix)]
fn fake_auggie_hang_once_no_stdin_read(tag: &str) -> (tempfile::TempDir, PathBuf) {
    use std::os::unix::fs::PermissionsExt;
    let dir = crate::tests::test_tempdir(&format!("intentd-acommit-{tag}-"));
    let bin = dir.path().join("auggie");
    std::fs::write(
        &bin,
        r#"#!/bin/sh
calls="$(dirname "$0")/calls"
n=$(cat "$calls" 2>/dev/null || echo 0)
echo $((n+1)) > "$calls"
if [ "$n" -eq 0 ]; then sleep 60; fi
printf '{"subject": "feat: generated after cool-down"}'
"#,
    )
    .unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    (dir, bin)
}

/// intent-hq/intent#5454: the generation prompt can exceed the pipe capacity
/// (the diff section alone is capped at 64 KiB, plus AGENTS.md and the system
/// prompt). With a hung CLI that never drains stdin, the write itself blocks —
/// it must sit inside the budgeted region so the timeout still fires, the
/// fallback subject lands and the cool-down engages.
#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn large_prompt_to_non_reading_cli_still_times_out_and_cools_down() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    // Enough untracked files with long paths to hit DIFF_CAP_BYTES, plus a
    // full-cap AGENTS.md: the composed prompt is well past 64 KiB.
    let bulk = repo.dir.join(format!("bulk-{}", "p".repeat(48)));
    std::fs::create_dir_all(&bulk).unwrap();
    for i in 0..1200 {
        std::fs::write(bulk.join(format!("f{i:04}.txt")), "x\n").unwrap();
    }
    std::fs::write(repo.dir.join("AGENTS.md"), "a".repeat(9 * 1024)).unwrap();

    let (bin_dir, bin) = fake_auggie_hang_once_no_stdin_read("cooldown-noread");
    let (_config_dir, registry) = auggie_active_registry();
    let svc = svc
        .with_auggie_bin(bin)
        .with_settings_registry(registry)
        .with_auto_commit_timeout_ms(250)
        .with_auto_commit_cooldown_ms(60_000);
    let agent = session("agent-c4", &ws_id, None, false, "NoRead Agent", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-c4").await;

    // First idle: the write blocks on the full pipe, the budget elapses
    // anyway, the fallback subject lands. The outer deadline is what fails
    // when the write happens before the timed region.
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        svc.handle_agent_idle_auto_commit(&idle_event(&ws_id, "agent-c4", "end_turn")),
    )
    .await
    .expect("stdin write blocked past the outer deadline: budget never started");
    assert_eq!(fake_auggie_calls(&bin_dir), 1);
    let (_a, _l, message) = last_commit_trailers(&repo.dir);
    assert!(message.starts_with("NoRead Agent"), "got: {message}");

    // Second idle inside the window: cool-down skips generation up front.
    redirty_change(&repo, &svc, &ws_id, "agent-c4").await;
    svc.handle_agent_idle_auto_commit(&idle_event(&ws_id, "agent-c4", "end_turn"))
        .await;
    assert_eq!(
        fake_auggie_calls(&bin_dir),
        1,
        "generation ran again inside the cool-down window"
    );
    let (_a, _l, message) = last_commit_trailers(&repo.dir);
    assert!(message.starts_with("NoRead Agent"), "got: {message}");
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn malformed_output_falls_back_to_subject() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let (_bin_dir, bin) = fake_auggie("malformed", "printf 'no json at all'");
    let (_config_dir, registry) = auggie_active_registry();
    let svc = svc.with_auggie_bin(bin).with_settings_registry(registry);
    let agent = session("agent-m1", &ws_id, None, false, "Malformed Agent", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-m1").await;
    let event = idle_event(&ws_id, "agent-m1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;
    let (_a, _l, message) = last_commit_trailers(&repo.dir);
    assert!(message.starts_with("Malformed Agent"), "got: {message}");
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn no_changes_skips_generation_and_commit() {
    let repo = init_git_repo();
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    let ws = workspace_with_repo(&ws_id, &repo);
    store.insert_workspace(&ws).await.unwrap();
    // No dirty files — the CLI should not be spawned.
    let (_bin_dir, bin) = fake_auggie("nochanges", "exit 99");
    let svc = Services::new_isolated(store).with_auggie_bin(bin);
    let agent = session("agent-n1", &ws_id, None, false, "X", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    let event = idle_event(&ws_id, "agent-n1", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;
    let commits = intent_git::history::history(&repo.dir, 5).unwrap();
    // Only the seed commit exists; auggie exit 99 never ran.
    assert_eq!(commits.len(), 1);
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn generated_message_preserves_trailers() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let note = task_note(&ws_id, "task-gen", "LLM commit task");
    svc.store().insert_note(&note).await.unwrap();
    let (_bin_dir, bin) = fake_auggie(
        "trailers",
        r#"printf '{"subject": "chore: generated commit"}'"#,
    );
    let (_config_dir, registry) = auggie_active_registry();
    let svc = svc.with_auggie_bin(bin).with_settings_registry(registry);
    let agent = session("agent-tr", &ws_id, Some("task-gen"), false, "Builder", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-tr").await;
    let event = idle_event(&ws_id, "agent-tr", "end_turn");
    svc.handle_agent_idle_auto_commit(&event).await;
    let (agent_id, linked_note_id, message) = last_commit_trailers(&repo.dir);
    assert_eq!(agent_id.as_deref(), Some("agent-tr"));
    assert_eq!(linked_note_id.as_deref(), Some("task-gen"));
    assert!(
        message.starts_with("chore: generated commit"),
        "got: {message}"
    );
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn generation_applies_commit_quick_action_effort_before_prompt() {
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let (_dir, bin, log, _cli_env) = crate::test_support::quick_action_effort_adapter(&json!({
        "response": "{\"subject\":\"feat: configured effort\"}"
    }));
    let (_config_dir, registry) = auggie_active_registry();
    registry
        .apply(&[
            ("model.defaultProvider".into(), json!("claude-code")),
            ("providers.paths".into(), json!({"claude-code":bin})),
            (
                "quickActions.typeReasoningEffortOverrides".into(),
                json!({"commit":"high"}),
            ),
        ])
        .unwrap();
    // Installed CLI providers ignore adapter path overrides. Route the pinned
    // npm launch through the same isolated seam as the complete-once fixtures.
    let svc = svc
        .with_settings_registry(registry)
        .with_one_shot_npx(Some(bin));
    let agent = session("effort-agent", &ws_id, None, false, "Builder", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "effort-agent").await;
    svc.handle_agent_idle_auto_commit(&idle_event(&ws_id, "effort-agent", "end_turn"))
        .await;
    assert!(last_commit_trailers(&repo.dir)
        .2
        .starts_with("feat: configured effort"));
    let calls: Vec<serde_json::Value> = std::fs::read_to_string(log)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(
        calls
            .iter()
            .map(|c| c["method"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "initialize",
            "session/new",
            "session/set_config_option",
            "session/prompt"
        ]
    );
    assert_eq!(calls[2]["params"]["configId"], "adapter-thinking");
    assert_eq!(calls[2]["params"]["value"], "high");
}

#[intent_test_macros::daemon_test]
async fn auto_commit_attribution_survives_receiver_abort() {
    use crate::periodic_shutdown_tests::{drain_held, entered, hold};
    let repo = init_git_repo();
    let (db, svc, ws) = setup_dirty_workspace(&repo).await;
    let bus = crate::events::EventBus::new(svc.store().clone());
    let svc = svc
        .with_event_bus(bus.clone())
        .with_auto_commit_cooldown_ms(60_000);
    svc.store()
        .set_workspace_auto_commit(&ws, true)
        .await
        .unwrap();
    assert!(svc.arm_auto_commit_cooldown(&ws));
    assert!(svc.effective_auto_commit(&ws).await);
    svc.store()
        .insert_agent_session(&session("agent-tail", &ws, None, false, "Tail", true))
        .await
        .unwrap();
    attribute_dirty_change(&svc, &ws, "agent-tail").await;
    let commit = hold(&svc, "git");
    let limits = crate::jobs::JobLimits {
        poll_min: std::time::Duration::from_millis(10),
        poll_max: std::time::Duration::from_millis(50),
        ..crate::jobs::JobLimits::default()
    };
    let task = svc
        .spawn_job_runner(vec![std::sync::Arc::new(AutoCommitJob)], limits)
        .expect("runtime host starts job runner");
    svc.publish_agent_idle_for_test(&ws, &AgentId::from("agent-tail"))
        .await;
    entered(&commit).await;
    assert_eq!(intent_git::history::history(&repo.dir, 5).unwrap().len(), 2);
    assert_eq!(
        svc.store().list_tracked_changes(&ws).await.unwrap()[0].stage,
        "unstaged"
    );
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    drain_held(&svc, &commit).await;
    bus.shutdown().await.unwrap();
    svc.store().close().await;
    let reopened = Store::open(&db.path).await.unwrap();
    let rows = reopened.list_tracked_changes(&ws).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].stage, "committed");
    assert_eq!(rows[0].agent_id.as_deref(), Some("agent-tail"));
    for kind in ["git:commit", "changes:git-status"] {
        let events = reopened
            .query_events(&intent_store::EventQuery {
                workspace_id: Some(ws.clone()),
                event_types: vec![kind.into()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(events.len(), 1, "{kind}");
    }
    reopened.close().await;
}

#[tokio::test]
#[expect(clippy::async_yields_async)] // Deliberately construct under one caller and poll under another.
async fn agent_commit_captures_polling_caller_before_owned_handoff() {
    use intent_core::{with_caller, Caller, HostRole, PrincipalId, WorkspaceApi};
    let repo = init_git_repo();
    let (_db, svc, ws) = setup_dirty_workspace(&repo).await;
    svc.store()
        .insert_agent_session(&session("context-agent", &ws, None, false, "Context", true))
        .await
        .unwrap();
    attribute_dirty_change(&svc, &ws, "context-agent").await;
    svc.store()
        .set_workspace_auto_commit(&ws, true)
        .await
        .unwrap();
    let future = svc.git_agent_commit(
        ws.clone(),
        "Scoped commit".into(),
        Some(AgentId::from("context-agent")),
        None,
        None,
        false,
        None,
    );
    assert!(intent_core::current_caller().is_none());
    with_caller(Caller::Daemon, future).await.unwrap();
    assert_eq!(intent_git::history::history(&repo.dir, 5).unwrap().len(), 2);
    assert_eq!(
        svc.store().list_tracked_changes(&ws).await.unwrap()[0].stage,
        "committed"
    );
    std::fs::write(repo.dir.join("change.txt"), "forbidden later edit").unwrap();
    let future = with_caller(Caller::Daemon, async {
        svc.git_agent_commit(
            ws.clone(),
            "Forbidden commit".into(),
            Some(AgentId::from("context-agent")),
            None,
            Some(vec!["change.txt".into()]),
            true,
            None,
        )
    })
    .await;
    let result = with_caller(
        Caller::Wire {
            principal_id: PrincipalId::from("nonmember"),
            host_role: HostRole::Guest,
        },
        future,
    )
    .await;
    assert!(matches!(result, Err(Error::NotFound(_))), "{result:?}");
    assert_eq!(intent_git::history::history(&repo.dir, 5).unwrap().len(), 2);
    svc.shutdown_store_writers().await;
}

/// Captured `(level, message)` pairs for auto-commit tests.
#[derive(Clone, Default)]
struct LogCapture(std::sync::Arc<std::sync::Mutex<Vec<(tracing::Level, String)>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for LogCapture {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0
            .lock()
            .unwrap()
            .push((*event.metadata().level(), message.0));
    }
}

impl LogCapture {
    fn count(&self, level: tracing::Level, needle: &str) -> usize {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(l, m)| *l == level && m.contains(needle))
            .count()
    }
}

/// intent-hq/intent#7183: a workspace whose checkout folder is gone (deleted
/// or on an unmounted volume) must not attempt auto-commit on every idle.
/// Repeated idles skip before message generation and `git_agent_commit`,
/// log exactly one warning, and the first idle after the folder returns
/// commits normally with one recovery info line.
#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn missing_checkout_skips_auto_commit_with_one_warning_and_resumes() {
    use tracing_subscriber::layer::SubscriberExt as _;

    let capture = LogCapture::default();
    let _guard = crate::test_tracing::set_capture_default(
        tracing_subscriber::registry().with(capture.clone()),
    );
    let repo = init_git_repo();
    let (_tmp, svc, ws_id) = setup_dirty_workspace(&repo).await;
    let (bin_dir, bin) = fake_auggie(
        "missing-checkout",
        r#"calls="$(dirname "$0")/calls"
n=$(cat "$calls" 2>/dev/null || echo 0)
echo $((n+1)) > "$calls"
printf '{"subject": "feat: committed after remount"}'"#,
    );
    let (_config_dir, registry) = auggie_active_registry();
    let svc = svc.with_auggie_bin(bin).with_settings_registry(registry);
    let agent = session("agent-m1", &ws_id, None, false, "Builder", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-m1").await;
    let head_before = intent_git::history::history(&repo.dir, 1).unwrap()[0]
        .hash
        .clone();

    let away = repo.dir.with_extension("unmounted");
    std::fs::rename(&repo.dir, &away).expect("move checkout away");
    for _ in 0..3 {
        svc.handle_agent_idle_auto_commit(&idle_event(&ws_id, "agent-m1", "end_turn"))
            .await;
    }
    assert_eq!(
        fake_auggie_calls(&bin_dir),
        0,
        "generation ran for a missing checkout"
    );
    assert_eq!(
        capture.count(tracing::Level::WARN, "workspace checkout missing"),
        1,
        "exactly one transition warning across repeated idles"
    );
    assert_eq!(
        capture.count(tracing::Level::WARN, "auto-commit failed"),
        0,
        "no per-idle auto-commit failure warnings"
    );
    assert!(svc.worktree_presence().is_missing(&ws_id));

    std::fs::rename(&away, &repo.dir).expect("move checkout back");
    svc.handle_agent_idle_auto_commit(&idle_event(&ws_id, "agent-m1", "end_turn"))
        .await;
    assert!(!svc.worktree_presence().is_missing(&ws_id));
    assert_eq!(
        capture.count(tracing::Level::INFO, "workspace checkout is back"),
        1
    );
    let (agent_id, _l, message) = last_commit_trailers(&repo.dir);
    assert_eq!(agent_id.as_deref(), Some("agent-m1"));
    assert!(
        message.starts_with("feat: committed after remount"),
        "got: {message}"
    );
    let head_after = intent_git::history::history(&repo.dir, 1).unwrap()[0]
        .hash
        .clone();
    assert_ne!(head_before, head_after, "auto-commit must resume");
    assert_eq!(
        capture.count(tracing::Level::WARN, "workspace checkout missing"),
        1
    );
}

/// Plain-folder workspaces (PROTOCOL §5.1 "Plain-folder workspaces") never
/// auto-commit, even when the folder later gained a `.git` and holds an
/// attributed change: the persisted flag decides, not the folder contents.
#[intent_test_macros::daemon_test]
async fn plain_folder_workspace_never_auto_commits() {
    let repo = init_git_repo();
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    let mut ws = workspace_with_repo(&ws_id, &repo);
    ws.plain_folder = true;
    store.insert_workspace(&ws).await.expect("insert ws");
    std::fs::write(repo.dir.join("change.txt"), "agent edit\n").unwrap();
    let svc = Services::new_isolated(store)
        .with_auggie_bin(PathBuf::from("/nonexistent/intentd-test/auggie"));

    let agent = session("agent-p1", &ws_id, None, false, "Builder", true);
    svc.store().insert_agent_session(&agent).await.unwrap();
    attribute_dirty_change(&svc, &ws_id, "agent-p1").await;
    svc.handle_agent_idle_auto_commit(&idle_event(&ws_id, "agent-p1", "end_turn"))
        .await;

    let (agent_id, _, message) = last_commit_trailers(&repo.dir);
    assert_eq!(agent_id, None, "no agent commit in a plain folder");
    assert_eq!(message.trim(), "seed", "HEAD is still the seed commit");
    assert!(
        repo.dir.join("change.txt").exists(),
        "the user's file is untouched"
    );
}

/// Regression: a lagged event bus must not drop an `agent:idle` auto-commit,
/// and must not commit twice for one idle (neither replaying an already-handled
/// idle nor re-handling a queued live copy after a replay).
#[intent_test_macros::daemon_test]
async fn a_lagged_bus_does_not_drop_an_auto_commit() {
    use std::time::Duration;

    use tracing_subscriber::layer::SubscriberExt as _;

    use crate::periodic_shutdown_tests::{entered, hold};

    const FILL_BEFORE: usize = 300;
    const RING: usize = 512;
    const FILL_AFTER: usize = RING * 2;

    let repo = init_git_repo();
    let (_db, svc, ws) = setup_dirty_workspace(&repo).await;
    // Remove setup_dirty_workspace's default change.txt so each agent owns a
    // distinct file and we can verify every agent's commit independently.
    std::fs::remove_file(repo.dir.join("change.txt")).unwrap();

    let bus = crate::events::EventBus::with_broadcast_capacity(svc.store().clone(), RING);
    let svc = svc
        .with_event_bus(bus.clone())
        .with_auto_commit_cooldown_ms(60_000);
    svc.store()
        .set_workspace_auto_commit(&ws, true)
        .await
        .unwrap();
    assert!(svc.arm_auto_commit_cooldown(&ws));

    let agents = [
        ("agent-blocker", "Blocker", "blocker.txt"),
        ("agent-target", "Target", "target.txt"),
        ("agent-queued", "Queued", "queued.txt"),
        ("agent-sentinel", "Sentinel", "sentinel.txt"),
    ];
    for (id, name, file) in agents {
        svc.store()
            .insert_agent_session(&session(id, &ws, None, false, name, true))
            .await
            .unwrap();
        std::fs::write(repo.dir.join(file), format!("{name} edit\n")).unwrap();
        svc.store()
            .upsert_tracked_change(&NewTrackedChange {
                workspace_id: ws.clone(),
                path: file.to_string(),
                stage: "unstaged".to_string(),
                status: "added".to_string(),
                agent_id: Some(id.to_string()),
                session_id: None,
                turn: None,
                commit_hash: None,
                old_blob_sha: None,
                new_blob_sha: None,
                additions: 1,
                deletions: 0,
            })
            .await
            .unwrap();
    }

    let fill = |n: usize| {
        for _ in 0..n {
            let e = idle_event(&ws, "agent-filler", "error");
            let _ = bus.publish_transient(&intent_store::NewEvent {
                workspace_id: e.workspace_id,
                timestamp: e.timestamp,
                event_type: e.event_type,
                actor: e.actor,
                session_id: e.session_id,
                correlation_id: e.correlation_id,
                parent_event_id: e.parent_event_id,
                metadata: e.metadata,
                data: e.data,
            });
        }
    };

    let capture = LogCapture::default();
    let _guard = crate::test_tracing::set_capture_default(
        tracing_subscriber::registry().with(capture.clone()),
    );

    let commit_hold = hold(&svc, "git");
    let limits = crate::jobs::JobLimits {
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(50),
        ..crate::jobs::JobLimits::default()
    };
    let task = svc
        .spawn_job_runner(vec![std::sync::Arc::new(AutoCommitJob)], limits)
        .expect("runtime host starts job runner");

    // Park the auto-commit job runner inside blocker's commit.
    svc.publish_agent_idle_for_test(&ws, &AgentId::from("agent-blocker"))
        .await;
    entered(&commit_hold).await;

    // While parked: overflow the broadcast ring before and after publishing
    // target and queued through the direct publish choke point. Because
    // `agent_completion_triggers` writes the keyed `git.auto-commit` job row
    // directly without depending on the event bus, no idle is dropped.
    fill(FILL_BEFORE);
    svc.publish_agent_idle_for_test(&ws, &AgentId::from("agent-target"))
        .await;
    fill(FILL_AFTER);
    svc.publish_agent_idle_for_test(&ws, &AgentId::from("agent-queued"))
        .await;
    commit_hold.release();

    // Wait for target's and queued's commits to land, then publish sentinel.
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                let commits = intent_git::history::history(&repo.dir, 10).unwrap();
                if commits.iter().any(|c| c.message.contains("Target"))
                    && commits.iter().any(|c| c.message.contains("Queued"))
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("lagged auto-commit for target (and queued) must land");
    let wait_for_commit_logs = |n: usize| {
        let capture = capture.clone();
        async move {
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(10)),
                async {
                    while capture.count(tracing::Level::DEBUG, "auto-commit on agent idle") < n {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                },
            )
            .await
            .unwrap_or_else(|_| panic!("expected {n} finished auto-commit jobs"));
        }
    };
    // Blocker's, target's and queued's jobs must finish before sentinel's
    // hold is armed, or a still-running one would take it.
    wait_for_commit_logs(agents.len() - 1).await;

    // The commit reaches git before `git_agent_commit` returns: the job still
    // moves attribution rows and publishes `git:commit` and
    // `changes:git-status` before it logs "auto-commit on agent idle". Hold
    // sentinel's job at that point so the test proves its wait covers the
    // whole run, not just the commit becoming visible in history. Before, it
    // waited on history only, so a slow publish left the last debug line
    // uncounted (3 of 4).
    let sentinel_hold = hold(&svc, "git");
    svc.publish_agent_idle_for_test(&ws, &AgentId::from("agent-sentinel"))
        .await;
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        entered(&sentinel_hold),
    )
    .await
    .expect("sentinel auto-commit must reach its post-commit hold");
    let commits = intent_git::history::history(&repo.dir, 10).unwrap();
    assert!(
        commits.iter().any(|c| c.message.contains("Sentinel")),
        "sentinel's commit is in git while its job is still held; history: {commits:#?}"
    );
    assert_eq!(
        capture.count(tracing::Level::DEBUG, "auto-commit on agent idle"),
        agents.len() - 1,
        "sentinel's job has not logged its commit while held; logs: {:?}",
        capture.0.lock().unwrap()
    );
    sentinel_hold.release();
    wait_for_commit_logs(agents.len()).await;

    let commits = intent_git::history::history(&repo.dir, 10).unwrap();
    for (_, name, _) in agents {
        let count = commits.iter().filter(|c| c.message.contains(name)).count();
        assert_eq!(
            count, 1,
            "expected exactly one commit for {name}, got {count}; history: {commits:#?}"
        );
    }

    assert_eq!(
        capture.count(tracing::Level::DEBUG, "auto-commit on agent idle"),
        agents.len(),
        "expected exactly {} auto-commits, logs: {:?}",
        agents.len(),
        capture.0.lock().unwrap()
    );
    assert_eq!(
        capture.count(
            tracing::Level::DEBUG,
            "auto-commit skipped: No uncommitted changes"
        ),
        0,
        "no agent idle may be re-handled after its commit; logs: {:?}",
        capture.0.lock().unwrap()
    );
    assert_eq!(
        capture.count(
            tracing::Level::DEBUG,
            "auto-commit skipped: Nothing to commit"
        ),
        0,
        "no agent idle may be re-handled after its commit; logs: {:?}",
        capture.0.lock().unwrap()
    );

    task.abort();
    svc.shutdown_store_writers().await;
}

#[test]
fn auto_commit_job_spec_is_keyed_upkeep_runtime_host() {
    use crate::jobs::{JobClass, JobHandler, JobPlacement};
    let spec = AutoCommitJob.spec();
    assert_eq!(spec.kind, AUTO_COMMIT_JOB);
    assert!(spec.keyed);
    assert_eq!(spec.class, JobClass::Upkeep);
    assert_eq!(spec.placement, JobPlacement::RuntimeHost);
    assert_eq!(spec.period, None);
}

#[intent_test_macros::daemon_test]
async fn non_host_runner_leaves_auto_commit_rows_untouched() {
    use std::time::Duration;

    let repo = init_git_repo();
    let (_tmp, svc, ws) = setup_dirty_workspace(&repo).await;
    let svc = svc.with_runtime_host(false);
    svc.store()
        .insert_agent_session(&session("agent-nh", &ws, None, false, "NoHost", true))
        .await
        .unwrap();
    attribute_dirty_change(&svc, &ws, "agent-nh").await;
    svc.store()
        .ensure_keyed_job_add_member(AUTO_COMMIT_JOB, ws.as_str(), "agent-nh")
        .await
        .unwrap();

    let limits = crate::jobs::JobLimits {
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(30),
        ..crate::jobs::JobLimits::default()
    };
    let runner = svc
        .spawn_job_runner(vec![std::sync::Arc::new(AutoCommitJob)], limits)
        .expect("non-host runner still starts");
    tokio::time::sleep(Duration::from_millis(100)).await;

    let status = svc
        .store()
        .job_status(AUTO_COMMIT_JOB, ws.as_str())
        .await
        .unwrap()
        .expect("git.auto-commit row must remain untouched on a non-host runner");
    assert_eq!(status.attempt, 0);
    assert_eq!(
        intent_git::history::history(&repo.dir, 5).unwrap().len(),
        1,
        "non-host runner must never commit"
    );

    runner.abort();
    svc.shutdown_store_writers().await;
}

#[cfg(unix)]
#[intent_test_macros::daemon_test]
async fn repeat_after_crash_or_retry_never_double_commits_or_calls_llm() {
    use std::time::Duration;

    let repo = init_git_repo();
    let (_tmp, svc, ws) = setup_dirty_workspace(&repo).await;
    let (bin_dir, bin) = fake_auggie(
        "idempotent-repeat",
        r#"calls="$(dirname "$0")/calls"
n=$(cat "$calls" 2>/dev/null || echo 0)
echo $((n+1)) > "$calls"
cat >/dev/null
echo '{"subject":"feat: generated once"}'"#,
    );
    let (_config_dir, registry) = auggie_active_registry();
    let svc = svc
        .with_auggie_bin(bin)
        .with_settings_registry(registry)
        .with_auto_commit_timeout_ms(5_000);
    svc.store()
        .insert_agent_session(&session("agent-idem", &ws, None, false, "Idem", true))
        .await
        .unwrap();
    attribute_dirty_change(&svc, &ws, "agent-idem").await;

    let limits = crate::jobs::JobLimits {
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(30),
        ..crate::jobs::JobLimits::default()
    };
    let runner = svc
        .spawn_job_runner(vec![std::sync::Arc::new(AutoCommitJob)], limits)
        .expect("runner");

    svc.publish_agent_idle_for_test(&ws, &AgentId::from("agent-idem"))
        .await;
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            while svc
                .store()
                .job_status(AUTO_COMMIT_JOB, ws.as_str())
                .await
                .unwrap()
                .is_some()
                || intent_git::history::history(&repo.dir, 5).unwrap().len() < 2
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("first auto-commit run finishes");
    assert_eq!(intent_git::history::history(&repo.dir, 5).unwrap().len(), 2);
    assert_eq!(fake_auggie_calls(&bin_dir), 1);

    // Simulate a crash/retry/takeover re-running the same idle after commit:
    // re-enqueue the same agent id and wait for the row to complete.
    svc.store()
        .ensure_keyed_job_add_member(AUTO_COMMIT_JOB, ws.as_str(), "agent-idem")
        .await
        .unwrap();
    svc.wake_job(AUTO_COMMIT_JOB, ws.as_str()).await.unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            while svc
                .store()
                .job_status(AUTO_COMMIT_JOB, ws.as_str())
                .await
                .unwrap()
                .is_some()
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("repeat auto-commit run finishes");

    assert_eq!(
        intent_git::history::history(&repo.dir, 5).unwrap().len(),
        2,
        "repeat run must not commit twice"
    );
    assert_eq!(
        fake_auggie_calls(&bin_dir),
        1,
        "repeat run with no working tracked changes must skip LLM generation"
    );

    runner.abort();
    svc.shutdown_store_writers().await;
}

#[intent_test_macros::daemon_test]
async fn lease_loss_mid_batch_stops_before_next_agent_and_takeover_commits_once() {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use crate::jobs::{JobContext, JobFuture, JobHandler, JobSpec};
    use crate::periodic_shutdown_tests::{entered, hold};

    struct ObservingAutoCommit {
        loss: Arc<Mutex<Option<Arc<intent_store::LeaseLoss>>>>,
    }

    impl JobHandler for ObservingAutoCommit {
        fn spec(&self) -> JobSpec {
            AutoCommitJob.spec()
        }

        fn run(&self, ctx: JobContext) -> JobFuture {
            *self.loss.lock().unwrap() = Some(ctx.lease_loss());
            AutoCommitJob.run(ctx)
        }
    }

    let repo = init_git_repo();
    let (_tmp, svc, ws) = setup_dirty_workspace(&repo).await;
    std::fs::remove_file(repo.dir.join("change.txt")).unwrap();
    let svc = svc.with_auto_commit_cooldown_ms(60_000);
    assert!(svc.arm_auto_commit_cooldown(&ws));

    for (id, name, file) in [
        ("agent-1", "First", "first.txt"),
        ("agent-2", "Second", "second.txt"),
    ] {
        svc.store()
            .insert_agent_session(&session(id, &ws, None, false, name, true))
            .await
            .unwrap();
        std::fs::write(repo.dir.join(file), format!("{name}\n")).unwrap();
        svc.store()
            .upsert_tracked_change(&NewTrackedChange {
                workspace_id: ws.clone(),
                path: file.to_string(),
                stage: "unstaged".to_string(),
                status: "added".to_string(),
                agent_id: Some(id.to_string()),
                session_id: None,
                turn: None,
                commit_hash: None,
                old_blob_sha: None,
                new_blob_sha: None,
                additions: 1,
                deletions: 0,
            })
            .await
            .unwrap();
    }

    // Seed both agents into the workspace's git.auto-commit batch.
    svc.store()
        .ensure_keyed_job_add_member(AUTO_COMMIT_JOB, ws.as_str(), "agent-1")
        .await
        .unwrap();
    svc.store()
        .ensure_keyed_job_add_member(AUTO_COMMIT_JOB, ws.as_str(), "agent-2")
        .await
        .unwrap();

    let commit_hold = hold(&svc, "git");
    let loss: Arc<Mutex<Option<Arc<intent_store::LeaseLoss>>>> = Arc::default();
    let limits = crate::jobs::JobLimits {
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(30),
        ..crate::jobs::JobLimits::default()
    };
    let runner_a = svc
        .spawn_job_runner(
            vec![Arc::new(ObservingAutoCommit {
                loss: Arc::clone(&loss),
            })],
            limits,
        )
        .expect("runner A");

    // Wait until runner A has committed agent-1 and is parked before finishing.
    entered(&commit_hold).await;
    let lease_loss = loss
        .lock()
        .unwrap()
        .clone()
        .expect("runner A exposes LeaseLoss");
    // Lose runner A's lease via LeaseLoss so runner A drops the run before
    // starting agent-2 and the lease is taken over. Wait briefly before
    // aborting runner A so we prove LeaseLoss itself stopped agent-2.
    let taken = lease_loss.lose().await.unwrap();
    commit_hold.release();
    // Wait for agent-1's already-started git_agent_commit to finish updating
    // its tracked_changes row to "committed" before checking and aborting runner A.
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while svc
                .store()
                .list_tracked_changes(&ws)
                .await
                .unwrap()
                .iter()
                .any(|r| r.path == "first.txt" && r.stage != "committed")
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("agent-1 attribution row reaches committed");
    tokio::time::sleep(Duration::from_millis(50)).await;
    runner_a.abort();
    let _ = runner_a.await;
    svc.store().release_lease(taken).await.unwrap();

    // Agent-1 committed, agent-2 has NOT committed yet.
    let mid_commits = intent_git::history::history(&repo.dir, 10).unwrap();
    assert_eq!(
        mid_commits
            .iter()
            .filter(|c| c.message.contains("First"))
            .count(),
        1
    );
    assert_eq!(
        mid_commits
            .iter()
            .filter(|c| c.message.contains("Second"))
            .count(),
        0,
        "fenced run must not start agent-2 after LeaseLoss"
    );

    // Takeover: age the job row (as required for retry backoff / stale lease)
    // and start runner B; it must skip agent-1 (already committed) and commit
    // agent-2 exactly once.
    svc.store()
        .age_job(AUTO_COMMIT_JOB, ws.as_str(), Duration::from_secs(3600))
        .await
        .unwrap();
    let runner_b = svc
        .spawn_job_runner(vec![Arc::new(AutoCommitJob)], limits)
        .expect("runner B");
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                let commits = intent_git::history::history(&repo.dir, 10).unwrap();
                if commits.iter().any(|c| c.message.contains("Second"))
                    && svc
                        .store()
                        .job_status(AUTO_COMMIT_JOB, ws.as_str())
                        .await
                        .unwrap()
                        .is_none()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("takeover runner commits agent-2 and clears row");

    let final_commits = intent_git::history::history(&repo.dir, 10).unwrap();
    assert_eq!(
        final_commits
            .iter()
            .filter(|c| c.message.contains("First"))
            .count(),
        1,
        "takeover must not double-commit agent-1"
    );
    assert_eq!(
        final_commits
            .iter()
            .filter(|c| c.message.contains("Second"))
            .count(),
        1,
        "takeover must commit agent-2 exactly once"
    );

    runner_b.abort();
    svc.shutdown_store_writers().await;
}

#[intent_test_macros::daemon_test]
async fn same_agent_re_enqueued_during_run_commits_turn_2() {
    use std::sync::Arc;
    use std::time::Duration;

    use crate::periodic_shutdown_tests::{entered, hold};

    let repo = init_git_repo();
    let (_tmp, svc, ws) = setup_dirty_workspace(&repo).await;
    std::fs::remove_file(repo.dir.join("change.txt")).unwrap();
    let svc = svc.with_auto_commit_cooldown_ms(60_000);
    assert!(svc.arm_auto_commit_cooldown(&ws));

    svc.store()
        .insert_agent_session(&session("agent-re", &ws, None, false, "ReEnq", true))
        .await
        .unwrap();
    std::fs::write(repo.dir.join("turn1.txt"), "turn 1\n").unwrap();
    svc.store()
        .upsert_tracked_change(&NewTrackedChange {
            workspace_id: ws.clone(),
            path: "turn1.txt".to_string(),
            stage: "unstaged".to_string(),
            status: "added".to_string(),
            agent_id: Some("agent-re".to_string()),
            session_id: None,
            turn: None,
            commit_hash: None,
            old_blob_sha: None,
            new_blob_sha: None,
            additions: 1,
            deletions: 0,
        })
        .await
        .unwrap();

    let commit_hold = hold(&svc, "git");
    let limits = crate::jobs::JobLimits {
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(30),
        ..crate::jobs::JobLimits::default()
    };
    let runner = svc
        .spawn_job_runner(vec![Arc::new(AutoCommitJob)], limits)
        .expect("runner");

    // Turn 1 enters git commit and parks.
    svc.publish_agent_idle_for_test(&ws, &AgentId::from("agent-re"))
        .await;
    entered(&commit_hold).await;

    // While turn 1's commit is in flight (before remove_keyed_job_members),
    // the same agent writes turn 2's file and goes idle again.
    std::fs::write(repo.dir.join("turn2.txt"), "turn 2\n").unwrap();
    svc.store()
        .upsert_tracked_change(&NewTrackedChange {
            workspace_id: ws.clone(),
            path: "turn2.txt".to_string(),
            stage: "unstaged".to_string(),
            status: "added".to_string(),
            agent_id: Some("agent-re".to_string()),
            session_id: None,
            turn: None,
            commit_hash: None,
            old_blob_sha: None,
            new_blob_sha: None,
            additions: 1,
            deletions: 0,
        })
        .await
        .unwrap();
    svc.publish_agent_idle_for_test(&ws, &AgentId::from("agent-re"))
        .await;
    commit_hold.release();

    // Both turn 1 and turn 2 must commit, and the job row must drain cleanly.
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                let commits = intent_git::history::history(&repo.dir, 10).unwrap();
                let re_commits = commits
                    .iter()
                    .filter(|c| c.message.contains("ReEnq"))
                    .count();
                if re_commits == 2
                    && svc
                        .store()
                        .job_status(AUTO_COMMIT_JOB, ws.as_str())
                        .await
                        .unwrap()
                        .is_none()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("turn 2 auto-commit must not be dropped when re-enqueued during turn 1");

    runner.abort();
    svc.shutdown_store_writers().await;
}
