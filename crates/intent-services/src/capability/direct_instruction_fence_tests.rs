//! `agent.appendMessage` writes a guest's `user` row straight into the
//! transcript, with no queue a removal could sweep. It runs under the
//! instruction admission, so a workspace or host removal waits for an
//! append that already passed its member check: the row lands before the
//! removal commits, never after it (intent-hq/intent#10578).
//!
//! `agent.create` is not fenced: it stores `metadata.initialMessage` on the
//! session but delivers nothing to the model. Clients send the first message
//! with a separate, fenced send. The last test pins that.

use std::time::Duration;

use super::tests::{fixture, Role};
use super::*;
use crate::test_support::capability_fixtures::host_role;
use crate::tests::{workspace, TempDb};
use intent_core::{now_iso, with_caller, AgentId, Caller, WorkspaceApi};
use intentd_test_support::test_timeout;

async fn agent(services: &Services, ws: &WorkspaceId) -> AgentId {
    let id = AgentId::new();
    let session: intent_core::AgentSession = serde_json::from_value(json!({
        "id": id, "workspaceId": ws, "name": "Fence probe", "status": "idle",
        "createdAt": now_iso(), "updatedAt": now_iso()
    }))
    .unwrap();
    services.store.insert_agent_session(&session).await.unwrap();
    id
}

/// Park a `user` append by `caller` after its member check, start
/// `removal`, and require the removal to wait for the append instead of
/// committing under it.
async fn assert_removal_waits_for_append(
    services: &Services,
    caller: Caller,
    ws: &WorkspaceId,
    label: &str,
    removal: impl FnOnce() -> tokio::task::JoinHandle<Result<()>>,
    still_present: impl std::future::Future<Output = bool>,
) {
    let target = agent(services, ws).await;
    let (reached, release) = services.instruction_admitted_pause.arm();
    let append = {
        let services = services.clone();
        let target = target.clone();
        tokio::spawn(with_caller(caller, async move {
            services
                .agent_append_message(
                    target,
                    None,
                    "user".into(),
                    Value::String("guest instruction".into()),
                    None,
                )
                .await
        }))
    };
    reached.await.unwrap();
    let mut removal = removal();
    let early = tokio::time::timeout(test_timeout(Duration::from_millis(500)), &mut removal).await;
    let present = still_present.await;
    let _ = release.send(());
    let landed = append.await.unwrap();
    let fenced = early.is_err();
    let removed = match early {
        Ok(done) => done,
        Err(_) => removal.await,
    };
    assert!(
        fenced && present,
        "{label}: the removal committed while an admitted append was in flight"
    );
    landed.unwrap_or_else(|e| panic!("{label}: append admitted before removal: {e:?}"));
    removed
        .unwrap()
        .unwrap_or_else(|e| panic!("{label}: removal: {e:?}"));
    let rows = services
        .store
        .get_agent_session_with_transcript(&target)
        .await
        .unwrap()
        .messages;
    assert_eq!(rows.len(), 1, "{label}: the admitted row landed once");
}

#[tokio::test]
async fn workspace_removal_waits_for_an_admitted_append() {
    for leave in [false, true] {
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        let label = if leave { "leave" } else { "remove" };
        let services = f.services.clone();
        let (ws, collaborator) = (f.ws.clone(), f.collaborator.clone());
        let (owner, guest) = (f.caller(Role::Owner), f.caller(Role::Collaborator));
        let removal = move || {
            tokio::spawn(async move {
                if leave {
                    with_caller(guest, services.workspace_members_leave(ws))
                        .await
                        .map(drop)
                } else {
                    with_caller(owner, services.workspace_members_remove(ws, collaborator))
                        .await
                        .map(drop)
                }
            })
        };
        let still_member = async {
            f.services
                .store
                .get_workspace_member_role(&f.ws, &f.collaborator)
                .await
                .unwrap()
                .is_some()
        };
        assert_removal_waits_for_append(
            &f.services,
            f.caller(Role::Collaborator),
            &f.ws,
            label,
            removal,
            still_member,
        )
        .await;
        assert_eq!(
            f.services
                .store
                .get_workspace_member_role(&f.ws, &f.collaborator)
                .await
                .unwrap(),
            None,
            "{label}"
        );
    }
}

#[tokio::test]
async fn host_removal_waits_for_an_admitted_append() {
    let tmp = TempDb::new();
    let (services, _, member) = host_role::fixture(&tmp).await;
    let ws = WorkspaceId::new();
    services
        .store
        .insert_workspace(&workspace(&ws))
        .await
        .unwrap();
    let remover = services.clone();
    let target = member.clone();
    let removal = move || {
        tokio::spawn(with_caller(Caller::Daemon, async move {
            remover.host_members_remove(target).await.map(drop)
        }))
    };
    let still_member = async {
        matches!(
            services.store.get_host_role(&member).await,
            Ok(HostRole::Member)
        )
    };
    assert_removal_waits_for_append(
        &services,
        host_role::caller(&member),
        &ws,
        "host",
        removal,
        still_member,
    )
    .await;
    assert!(!matches!(
        services.store.get_host_role(&member).await,
        Ok(HostRole::Member)
    ));
}

/// Why `agent.create` needs no fence: a guest Manager's `initialMessage`
/// is stored on the session, not delivered. No transcript row and no queue
/// entry exist for a removal to race.
#[tokio::test]
async fn create_with_an_initial_message_delivers_nothing_to_the_model() {
    let tmp = TempDb::new();
    let f = fixture(&tmp).await;
    f.services
        .store
        .set_workspace_member_role(&f.ws, &f.collaborator, WorkspaceRole::Manager)
        .await
        .unwrap();
    let created = with_caller(
        f.caller(Role::Collaborator),
        f.services.agent_create(
            f.ws.clone(),
            None,
            Some("gpt-test".into()),
            None,
            None,
            None,
            intent_core::AgentCreateExtra {
                provider: Some("codex".into()),
                metadata: Some(json!({"initialMessage": "guest instruction"})),
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap();
    let id = AgentId::from(created["agent"]["id"].as_str().unwrap());
    let session = f
        .services
        .store
        .get_agent_session_with_transcript(&id)
        .await
        .unwrap();
    assert_eq!(
        session.initial_message.as_deref(),
        Some("guest instruction")
    );
    assert!(session.messages.is_empty(), "{:?}", session.messages);
    assert!(f
        .services
        .agent_queues
        .lock()
        .unwrap()
        .get(&id)
        .is_none_or(Vec::is_empty));
    assert!(f
        .services
        .store
        .load_all_agent_queues()
        .await
        .unwrap()
        .iter()
        .all(|row| row.agent_id != id));
}
