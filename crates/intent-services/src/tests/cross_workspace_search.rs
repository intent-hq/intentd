//! `ws.crossWorkspace.search`: sibling-scoped workspace search by free text
//! (metadata + note FTS) and by PR reference (PR <-> workspace link index).

use intent_core::{
    CrossWorkspaceSearch, PullRequestSelector, WorkspaceApi, WorkspaceId, WorkspaceStatus,
};
use intent_store::Store;
use serde_json::Value;

use super::{note, workspace, TempDb};
use crate::Services;

const INTENTD_7: &str = "https://github.com/intent-hq/intentd/pull/7";
const INTENT_7: &str = "https://github.com/intent-hq/intent/pull/7";

struct Harness {
    _tmp: TempDb,
    svc: Services,
    caller: WorkspaceId,
}

/// Caller and siblings in `/repo/a`; `ws-other` is in another repository and
/// matches every probe, so its absence proves the sibling scope.
async fn harness() -> Harness {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let mk = |id: &str, title: &str, repo: &str, pr: Option<&str>| {
        let mut w = workspace(&WorkspaceId::from(id));
        w.title = title.to_string();
        w.repository_path = Some(repo.to_string());
        w.pr_url = pr.map(str::to_string);
        w
    };
    let caller = mk("ws-caller", "Fix login caller", "/repo/a", Some(INTENTD_7));
    let login = {
        let mut w = mk("ws-login", "Fix login bug", "/repo/a", Some(INTENTD_7));
        w.branch = "fix/login-redirect".to_string();
        w
    };
    let dark = {
        let mut w = mk("ws-dark", "Dark launch", "/repo/a", Some(INTENT_7));
        w.status_message = Some("Waiting for review".to_string());
        w
    };
    let notes_only = mk("ws-notes", "Settings polish", "/repo/a", None);
    let retired = {
        let mut w = mk("ws-retired", "Old login spike", "/repo/a", None);
        w.status = WorkspaceStatus::Retired;
        w
    };
    let other = mk(
        "ws-other",
        "Fix login elsewhere",
        "/repo/b",
        Some(INTENTD_7),
    );
    for w in [&caller, &login, &dark, &notes_only, &retired, &other] {
        store.insert_workspace(w).await.expect("insert workspace");
    }
    store
        .insert_note(&note(
            &WorkspaceId::from("ws-notes"),
            "n-1",
            "Investigated the login redirect loop",
        ))
        .await
        .expect("note");
    store
        .insert_note(&note(
            &WorkspaceId::from("ws-other"),
            "n-2",
            "login redirect loop too",
        ))
        .await
        .expect("other note");
    Harness {
        _tmp: tmp,
        svc: Services::new_isolated(store),
        caller: caller.id,
    }
}

fn search(query: Option<&str>, pr: Option<&str>) -> CrossWorkspaceSearch {
    CrossWorkspaceSearch {
        query: query.map(str::to_string),
        pr: pr.map(|p| PullRequestSelector::parse(p).expect("selector")),
        include_retired: false,
        limit: 20,
    }
}

async fn ids(h: &Harness, s: CrossWorkspaceSearch) -> Vec<String> {
    let v = h
        .svc
        .cross_workspace_search(h.caller.clone(), s)
        .await
        .expect("search");
    v["matches"]
        .as_array()
        .expect("matches")
        .iter()
        .map(|m| m["id"].as_str().unwrap().to_string())
        .collect()
}

#[intent_test_macros::daemon_test]
async fn free_text_ranks_metadata_above_notes_and_stays_in_the_repository() {
    let h = harness().await;
    let v = h
        .svc
        .cross_workspace_search(h.caller.clone(), search(Some("login"), None))
        .await
        .expect("search");
    let matches = v["matches"].as_array().unwrap();
    let got: Vec<&str> = matches.iter().map(|m| m["id"].as_str().unwrap()).collect();
    assert_eq!(got, ["ws-login", "ws-notes"]);
    assert_eq!(v["truncated"], false);
    let on: Vec<&str> = matches[0]["matchedOn"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s.as_str().unwrap())
        .collect();
    assert_eq!(on, ["title", "branch"]);
    assert_eq!(matches[1]["matchedOn"][0], "notes");
    assert_eq!(matches[1]["notes"][0]["noteId"], "n-1");
    assert!(matches[1]["notes"][0]["preview"]
        .as_str()
        .unwrap()
        .contains("login"));

    // Every term must match; terms may span fields.
    assert_eq!(
        ids(&h, search(Some("dark review"), None)).await,
        ["ws-dark"]
    );
    assert!(ids(&h, search(Some("dark nonexistentterm"), None))
        .await
        .is_empty());
}

#[intent_test_macros::daemon_test]
async fn pr_reference_forms_resolve_through_the_link_index() {
    let h = harness().await;
    assert_eq!(ids(&h, search(None, Some("7"))).await.len(), 2);
    assert_eq!(
        ids(&h, search(None, Some("intent-hq/intentd#7"))).await,
        ["ws-login"]
    );
    assert_eq!(ids(&h, search(None, Some(INTENT_7))).await, ["ws-dark"]);
    assert!(ids(&h, search(None, Some("#8"))).await.is_empty());

    let v = h
        .svc
        .cross_workspace_search(h.caller.clone(), search(None, Some("#7")))
        .await
        .unwrap();
    let pr = &v["matches"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "ws-dark")
        .unwrap()["pullRequests"][0];
    assert_eq!(pr["key"], "github.com/intent-hq/intent/pull/7");
    assert_eq!(pr["url"], "https://github.com/intent-hq/intent/pull/7");
    assert_eq!(pr["number"], 7);

    // Query and PR together must both match.
    assert_eq!(ids(&h, search(Some("dark"), Some("#7"))).await, ["ws-dark"]);
    assert!(ids(&h, search(Some("settings"), Some("#7")))
        .await
        .is_empty());
}

#[intent_test_macros::daemon_test]
async fn retired_siblings_are_opt_in_and_limit_reports_truncation() {
    let h = harness().await;
    assert!(!ids(&h, search(Some("spike"), None))
        .await
        .contains(&"ws-retired".to_string()));
    let mut s = search(Some("spike"), None);
    s.include_retired = true;
    assert_eq!(ids(&h, s).await, ["ws-retired"]);

    let mut s = search(None, Some("7"));
    s.limit = 1;
    let v = h
        .svc
        .cross_workspace_search(h.caller.clone(), s)
        .await
        .unwrap();
    assert_eq!(v["matches"].as_array().map(Vec::len), Some(1));
    assert_eq!(v["truncated"], Value::Bool(true));
}

#[intent_test_macros::daemon_test]
async fn search_requires_a_criterion_and_a_repository() {
    let h = harness().await;
    let err = h
        .svc
        .cross_workspace_search(h.caller.clone(), search(Some("   "), None))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("non-empty query"), "{err}");

    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let lone = WorkspaceId::from("ws-lone");
    store.insert_workspace(&workspace(&lone)).await.unwrap();
    let svc = Services::new_isolated(store);
    let err = svc
        .cross_workspace_search(lone, search(Some("x"), None))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("not associated with a repository"),
        "{err}"
    );
}

/// Regression (intentd#2865 review): one sibling with many stronger note hits
/// must not starve another sibling's weaker note match, alone or combined with
/// that sibling's PR.
#[intent_test_macros::daemon_test]
async fn many_note_hits_in_one_sibling_do_not_hide_another() {
    let h = harness().await;
    let store = h.svc.store();
    let login = WorkspaceId::from("ws-login");
    for i in 0..210 {
        let mut n = note(&login, &format!("z-{i}"), "zebra zebra zebra");
        n.title = "Zebra".to_string();
        store.insert_note(&n).await.expect("strong note");
    }
    store
        .insert_note(&note(
            &WorkspaceId::from("ws-dark"),
            "z-dark",
            "a long paragraph that only mentions a zebra once among many other words",
        ))
        .await
        .expect("weak note");

    let v = h
        .svc
        .cross_workspace_search(h.caller.clone(), search(Some("zebra"), None))
        .await
        .expect("search");
    let got: Vec<&str> = v["matches"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert_eq!(got, ["ws-login", "ws-dark"]);
    assert_eq!(v["truncated"], false);
    assert_eq!(v["matches"][0]["notes"].as_array().map(Vec::len), Some(3));

    assert_eq!(
        ids(&h, search(Some("zebra"), Some(INTENT_7))).await,
        ["ws-dark"]
    );
}

fn chief() -> WorkspaceId {
    WorkspaceId::from(intent_core::CHIEF_WORKSPACE_ID)
}

async fn app_search(
    h: &Harness,
    s: CrossWorkspaceSearch,
    repository: Option<intent_core::RepoRef>,
) -> Value {
    h.svc
        .app_workspaces_search(chief(), s, repository)
        .await
        .expect("app search")
}

fn sorted_ids(v: &Value) -> Vec<String> {
    let mut ids: Vec<String> = v["matches"]
        .as_array()
        .expect("matches")
        .iter()
        .map(|m| m["id"].as_str().unwrap().to_string())
        .collect();
    ids.sort();
    ids
}

/// `ws.app.workspaces.search` (Assistant only) spans repositories, keeps the
/// sibling search's ranking and PR rules, and narrows by GitHub repository.
#[intent_test_macros::daemon_test]
async fn app_search_spans_repositories_and_filters_by_repository() {
    let h = harness().await;
    let store = h.svc.store();
    let mut fe = workspace(&WorkspaceId::from("ws-fe"));
    fe.title = "Login screen polish".to_string();
    fe.repository_path = Some("/repo/fe".to_string());
    fe.repository_owner = Some("intent-hq".to_string());
    fe.repository_name = Some("cloudlands-fe".to_string());
    store.insert_workspace(&fe).await.expect("fe workspace");
    // The store's Assistant anchor row is never a result, even when it
    // matches.
    let mut anchor = store.get_workspace(&chief()).await.expect("chief row");
    anchor.title = "login".to_string();
    anchor.repository_path = Some("/repo/a".to_string());
    store
        .update_workspace(&anchor)
        .await
        .expect("update chief row");

    let v = app_search(&h, search(Some("login"), None), None).await;
    assert_eq!(
        sorted_ids(&v),
        ["ws-caller", "ws-fe", "ws-login", "ws-notes", "ws-other"]
    );
    let matches = v["matches"].as_array().unwrap();
    assert_eq!(matches.last().unwrap()["id"], "ws-notes");
    let other = matches.iter().find(|m| m["id"] == "ws-other").unwrap();
    assert_eq!(other["repositoryPath"], "/repo/b");
    assert_eq!(other["repository"], Value::Null);
    let fe_row = matches.iter().find(|m| m["id"] == "ws-fe").unwrap();
    assert_eq!(fe_row["repository"], "intent-hq/cloudlands-fe");

    // A bare PR number matches every repository; retired stays opt-in.
    let v = app_search(&h, search(None, Some("7")), None).await;
    assert_eq!(
        sorted_ids(&v),
        ["ws-caller", "ws-dark", "ws-login", "ws-other"]
    );
    let mut with_retired = search(Some("login"), None);
    with_retired.include_retired = true;
    assert!(
        sorted_ids(&app_search(&h, with_retired, None).await).contains(&"ws-retired".to_string())
    );

    // The repository filter is case-insensitive and tolerates `.git`.
    let v = app_search(
        &h,
        search(Some("login"), None),
        Some(intent_core::RepoRef::new("Intent-HQ", "cloudlands-fe.git")),
    )
    .await;
    assert_eq!(sorted_ids(&v), ["ws-fe"]);
    let v = app_search(
        &h,
        search(Some("login"), None),
        Some(intent_core::RepoRef::new("intent-hq", "nope")),
    )
    .await;
    assert_eq!(v["matches"], Value::Array(Vec::new()));
}

#[intent_test_macros::daemon_test]
async fn app_search_is_assistant_only_and_needs_a_criterion() {
    let h = harness().await;
    let err = h
        .svc
        .app_workspaces_search(h.caller.clone(), search(Some("login"), None), None)
        .await
        .unwrap_err();
    assert!(
        matches!(err, intent_core::Error::Forbidden(_)),
        "non-Assistant caller must be refused: {err}"
    );
    let err = h
        .svc
        .app_workspaces_search(chief(), search(Some("  "), None), None)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("non-empty query"), "{err}");
}

#[intent_test_macros::daemon_test]
async fn cross_workspace_search_setting_widens_read_only_access_and_honors_guest_guard() {
    use std::sync::Arc;

    use intent_core::{
        note_read_bounds::LineWindow, AgentId, AgentSession, AgentStatus, Error, NoteId, Principal,
        PrincipalId, WorkspaceRole,
    };
    use serde_json::json;

    let tmp = TempDb::new();
    let config_path = tmp.path.with_extension("toml");
    std::fs::write(&config_path, "").expect("write empty config");
    let registry = Arc::new(
        crate::settings_registry::SettingsRegistry::load(&config_path).expect("load registry"),
    );
    let store = Store::open(&tmp.path).await.expect("open store");

    let mut caller = workspace(&WorkspaceId::from("ws-caller"));
    caller.title = "Caller workspace".to_string();
    caller.repository_path = Some("/repo/a".to_string());

    let mut sibling = workspace(&WorkspaceId::from("ws-sibling"));
    sibling.title = "Same repo login".to_string();
    sibling.repository_path = Some("/repo/a".to_string());

    let mut other = workspace(&WorkspaceId::from("ws-other"));
    other.title = "Other repo login".to_string();
    other.repository_path = Some("/repo/b".to_string());
    other.repository_owner = Some("intent-hq".to_string());
    other.repository_name = Some("other-repo".to_string());

    let mut plain = workspace(&WorkspaceId::from("ws-plain"));
    plain.title = "Plain folder".to_string();
    plain.plain_folder = true;

    let mut deleted = workspace(&WorkspaceId::from("ws-deleted"));
    deleted.title = "Deleted login".to_string();
    deleted.repository_path = Some("/repo/c".to_string());
    deleted.status = WorkspaceStatus::Deleted;

    for w in [&caller, &sibling, &other, &plain, &deleted] {
        store.insert_workspace(w).await.expect("insert workspace");
    }
    store
        .insert_note(&note(&other.id, "spec", "Cross-repo login architecture"))
        .await
        .expect("other note");
    let caller_agent = AgentId::from("agent-caller");
    let other_agent = AgentId::from("agent-other");
    store
        .insert_agent_session(&AgentSession {
            id: caller_agent.clone(),
            workspace_id: caller.id.clone(),
            name: "Caller".to_string(),
            status: AgentStatus::Idle,
            created_at: "2026-12-01T00:00:00Z".to_string(),
            updated_at: "2026-12-01T00:00:00Z".to_string(),
            ..Default::default()
        })
        .await
        .expect("caller agent");
    store
        .insert_agent_session(&AgentSession {
            id: other_agent.clone(),
            workspace_id: other.id.clone(),
            name: "Other".to_string(),
            status: AgentStatus::Idle,
            created_at: "2026-12-01T00:00:00Z".to_string(),
            updated_at: "2026-12-01T00:00:00Z".to_string(),
            ..Default::default()
        })
        .await
        .expect("other agent");

    let svc = Services::new_isolated(store.clone()).with_settings_registry(Arc::clone(&registry));

    // Off by default: search stays same-repo only, and cross-repo reads fail.
    let v = svc
        .cross_workspace_search(caller.id.clone(), search(Some("login"), None))
        .await
        .expect("default search");
    assert_eq!(sorted_ids(&v), ["ws-sibling"]);
    assert!(svc
        .cross_workspace_list_notes(caller.id.clone(), other.id.clone())
        .await
        .is_err());
    assert!(svc
        .cross_workspace_read_note(
            caller.id.clone(),
            other.id.clone(),
            NoteId::from("spec"),
            LineWindow::default(),
            true,
        )
        .await
        .is_err());
    assert!(svc
        .cross_workspace_lineage_target(caller.id.clone(), other.id.clone())
        .await
        .is_err());

    // Turn on agentFeatures.crossWorkspaceSearch: read-only search, notes, and
    // agent/conversation target reads widen across all visible repositories.
    registry
        .apply(&[(
            "agentFeatures.crossWorkspaceSearch".to_string(),
            json!(true),
        )])
        .expect("enable crossWorkspaceSearch");

    let v = svc
        .cross_workspace_search(caller.id.clone(), search(Some("login"), None))
        .await
        .expect("widened search");
    assert_eq!(sorted_ids(&v), ["ws-other", "ws-sibling"]);
    let other_row = v["matches"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "ws-other")
        .expect("ws-other row");
    assert_eq!(other_row["repository"], "intent-hq/other-repo");
    assert_eq!(other_row["repositoryPath"], "/repo/b");

    // Plain-folder / repo-less caller can also search across all workspaces.
    let from_plain = svc
        .cross_workspace_search(plain.id.clone(), search(Some("login"), None))
        .await
        .expect("plain-folder search");
    assert_eq!(sorted_ids(&from_plain), ["ws-other", "ws-sibling"]);

    // Notes and agent/conversation reads succeed across repositories.
    let notes = svc
        .cross_workspace_list_notes(caller.id.clone(), other.id.clone())
        .await
        .expect("cross-repo listNotes");
    assert_eq!(notes.as_array().map(Vec::len), Some(1));
    let read = svc
        .cross_workspace_read_note(
            caller.id.clone(),
            other.id.clone(),
            NoteId::from("spec"),
            LineWindow::default(),
            true,
        )
        .await
        .expect("cross-repo readNote");
    assert_eq!(read["content"], "Cross-repo login architecture");
    let target = svc
        .cross_workspace_lineage_target(caller.id.clone(), other.id.clone())
        .await
        .expect("cross-repo agent read target");
    assert_eq!(target.id, other.id);

    // Deleted and Assistant targets are never readable.
    assert!(svc
        .cross_workspace_list_notes(caller.id.clone(), deleted.id.clone())
        .await
        .is_err());
    assert!(svc
        .cross_workspace_lineage_target(caller.id.clone(), deleted.id.clone())
        .await
        .is_err());
    assert!(svc
        .cross_workspace_lineage_target(caller.id.clone(), chief())
        .await
        .is_err());

    // Messaging (`send`) stays strictly direct-lineage only.
    let send_err = svc
        .cross_workspace_send(
            caller.id.clone(),
            caller_agent.clone(),
            other.id.clone(),
            other_agent.clone(),
            "hello".to_string(),
            None,
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(send_err, Error::NotFound(_)),
        "send must stay direct-lineage only: {send_err}"
    );

    // Guest collaborators block cross-repo widening: search falls back to
    // same-repo siblings and cross-repo reads fail with Forbidden.
    let guest = Principal {
        id: PrincipalId::new(),
        github_user_id: None,
        login: Some("guest".to_string()),
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: "2026-12-01T00:00:00Z".to_string(),
        updated_at: "2026-12-01T00:00:00Z".to_string(),
        identity: None,
    };
    store.upsert_principal(&guest).await.expect("upsert guest");
    store
        .add_workspace_member(&caller.id, &guest.id, WorkspaceRole::Collaborator)
        .await
        .expect("add guest");

    let guest_search = svc
        .cross_workspace_search(caller.id.clone(), search(Some("login"), None))
        .await
        .expect("guest search falls back to same-repo");
    assert_eq!(sorted_ids(&guest_search), ["ws-sibling"]);
    assert!(matches!(
        svc.cross_workspace_list_notes(caller.id.clone(), other.id.clone())
            .await
            .unwrap_err(),
        Error::Forbidden(_)
    ));
    assert!(matches!(
        svc.cross_workspace_lineage_target(caller.id.clone(), other.id.clone())
            .await
            .unwrap_err(),
        Error::Forbidden(_)
    ));

    // Flipping the toggle back off revokes cross-repo access live immediately.
    registry
        .apply(&[(
            "agentFeatures.crossWorkspaceSearch".to_string(),
            json!(false),
        )])
        .expect("disable crossWorkspaceSearch");
    assert!(svc
        .cross_workspace_search(plain.id.clone(), search(Some("login"), None))
        .await
        .is_err());
    assert!(svc
        .cross_workspace_list_notes(plain.id.clone(), other.id.clone())
        .await
        .is_err());

    let _ = std::fs::remove_file(&config_path);
}
