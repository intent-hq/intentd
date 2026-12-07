//! `agent.compact` service guards (PROTOCOL §5.5 "Resume cost").

use intent_core::{now_iso, with_caller, Caller, Error, Principal, PrincipalId, WorkspaceId};

use super::tests::{create_agent, setup, workspace};

/// A collaborator of another workspace cannot compact an agent by omitting
/// `workspaceId`: membership is checked against the agent's own workspace
/// whether or not the param is given, as for `agent.stop`.
#[intent_test_macros::daemon_test]
async fn compact_without_workspace_id_still_requires_membership() {
    let (_t, svc, ws) = setup().await;
    let agent = create_agent(&svc, &ws, "Elsewhere").await;
    let other = WorkspaceId::new();
    svc.store()
        .insert_workspace(&workspace(&other))
        .await
        .expect("other workspace");
    let mallory = PrincipalId::new();
    svc.store()
        .upsert_principal(&Principal {
            id: mallory.clone(),
            identity: None,
            github_user_id: None,
            login: Some("mallory".into()),
            display_name: None,
            avatar_url: None,
            is_primary: false,
            created_at: now_iso(),
            updated_at: now_iso(),
        })
        .await
        .expect("principal");
    svc.store()
        .add_workspace_member(&other, &mallory, intent_core::WorkspaceRole::Collaborator)
        .await
        .expect("membership");
    let caller = Caller::Wire {
        principal_id: mallory,
        host_role: intent_core::HostRole::Guest,
    };
    let err = with_caller(caller, svc.agent_compact_op(None, agent, None))
        .await
        .expect_err("not a member of the agent's workspace");
    assert!(
        matches!(err, Error::Forbidden(_) | Error::NotFound(_)),
        "refused before anything runs: {err:?}"
    );
}
