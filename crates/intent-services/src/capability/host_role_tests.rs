use super::*;
use crate::test_support::capability_fixtures::host_role::{caller, fixture};
use crate::tests::{workspace, TempDb};
use intent_core::{now_iso, with_caller, WorkspaceApi, WorkspaceCreate, WorkspaceUpdate};
use intent_store::Store;

#[tokio::test]
async fn scoped_owner_projection_matches_service_rights_and_role_loss() {
    let tmp = TempDb::new();
    let (svc, primary, member) = fixture(&tmp).await;
    let mut guest = svc.store.get_principal(&member).await.unwrap();
    guest.id = PrincipalId::new();
    svc.store.upsert_principal(&guest).await.unwrap();
    let owned = WorkspaceId::new();
    let other = WorkspaceId::new();
    for id in [&owned, &other] {
        svc.store.insert_workspace(&workspace(id)).await.unwrap();
    }
    svc.store
        .set_workspace_member_role(&owned, &primary, WorkspaceRole::Collaborator)
        .await
        .unwrap();
    svc.store
        .add_workspace_member(&owned, &guest.id, WorkspaceRole::Owner)
        .await
        .unwrap();
    let guest_caller = Caller::Wire {
        principal_id: guest.id.clone(),
        host_role: HostRole::Guest,
    };
    with_caller(guest_caller.clone(), async {
        let me = svc.principal_me().await.unwrap();
        assert_eq!(me["hostRole"], "guest");
        assert_eq!(me["isAdministrator"], false);
        svc.require_workspace_manager(&owned, "workspace.update")
            .await
            .unwrap();
        let assert_owner = |row: &intent_core::Workspace| {
            let summary = row.membership.as_ref().unwrap();
            assert!(
                summary.can_manage,
                "an explicit owner can manage this workspace"
            );
            assert_eq!(summary.my_role, Some(WorkspaceRole::Owner));
            assert_eq!(summary.owner_principal_id.as_ref(), Some(&guest.id));
        };
        assert_owner(&svc.get_workspace(owned.clone()).await.unwrap());
        for rows in [
            svc.list_workspaces(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
                .await
                .unwrap(),
            svc.list_workspaces_lite(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
                .await
                .unwrap(),
        ] {
            assert_eq!(rows.len(), 1);
            assert_owner(&rows[0]);
        }
        assert_owner(
            &svc.update_workspace(
                owned.clone(),
                WorkspaceUpdate {
                    default_model: Some("owned-model".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        );
        assert_owner(&svc.archive_workspace(owned.clone(), None).await.unwrap());
        assert_owner(&svc.unarchive_workspace(owned.clone()).await.unwrap());
        assert!(matches!(
            svc.get_workspace(other.clone()).await,
            Err(Error::NotFound(_))
        ));
        assert!(matches!(
            svc.require_workspace_creator("workspace.create").await,
            Err(Error::Forbidden(_))
        ));
        assert!(matches!(
            Services::require_administrator("settings.set"),
            Err(Error::Forbidden(_))
        ));
        svc.store
            .set_workspace_member_role(&owned, &guest.id, WorkspaceRole::Collaborator)
            .await
            .unwrap();
        let row = svc.get_workspace(owned.clone()).await.unwrap();
        let summary = row.membership.unwrap();
        assert!(!summary.can_manage);
        assert_eq!(summary.my_role, Some(WorkspaceRole::Collaborator));
        assert_eq!(summary.owner_principal_id, None);
        assert!(matches!(
            svc.require_workspace_manager(&owned, "workspace.update")
                .await,
            Err(Error::Forbidden(_))
        ));
        svc.store
            .remove_workspace_member(&owned, &guest.id)
            .await
            .unwrap();
        assert!(matches!(
            svc.get_workspace(owned.clone()).await,
            Err(Error::NotFound(_))
        ));
        assert!(svc
            .list_workspaces_lite(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
            .await
            .unwrap()
            .is_empty());
    })
    .await;
}

#[tokio::test]
async fn member_sender_preamble_uses_bound_person_without_an_explicit_workspace_row() {
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    let ws = WorkspaceId::new();
    svc.store.insert_workspace(&workspace(&ws)).await.unwrap();
    with_caller(caller(&member), async {
        let preamble = svc
            .collaborator_sender_preamble_for_test(&ws)
            .await
            .unwrap()
            .expect("member sender preamble");
        assert!(preamble.contains(member.as_str()), "{preamble}");
    })
    .await;
}

/// The initial prompt of a member-created workspace is that member's first
/// message, so it carries the same sender preamble as their later sends.
#[tokio::test]
async fn member_created_workspace_initial_prompt_carries_sender_preamble() {
    let tmp = TempDb::new();
    let (svc, owner, member) = fixture(&tmp).await;
    let create = |caller: Caller, prompt: &'static str| {
        let svc = svc.clone();
        with_caller(caller, async move {
            let created = svc
                .create_workspace(
                    WorkspaceCreate {
                        skip_isolation: Some(true),
                        initial_agent: Some(intent_core::WorkspaceCreateInitialAgent {
                            prompt: Some(prompt.into()),
                            provider: Some("auggie".into()),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    None,
                )
                .await
                .unwrap();
            let ws = created.workspace.id.clone();
            let preamble = svc
                .collaborator_sender_preamble_for_test(&ws)
                .await
                .unwrap();
            let agent = AgentId::from(created.initial_agent.unwrap()["id"].as_str().unwrap());
            let session = svc
                .store
                .get_agent_session_with_transcript(&agent)
                .await
                .unwrap();
            let first = session
                .messages
                .iter()
                .find(|m| m.role == "user")
                .expect("initial user row");
            (preamble, crate::search_ops::message_text(&first.content))
        })
    };

    let (preamble, text) = create(caller(&member), "member kickoff").await;
    let preamble = preamble.expect("member sender preamble");
    assert!(preamble.contains(member.as_str()), "{preamble}");
    assert_eq!(text, format!("{preamble}\n\nmember kickoff"));

    let owner_caller = Caller::Wire {
        principal_id: owner,
        host_role: HostRole::Owner,
    };
    let (preamble, text) = create(owner_caller, "owner kickoff").await;
    assert_eq!(preamble, None);
    assert_eq!(text, "owner kickoff");
}

#[tokio::test]
async fn member_file_access_cannot_fall_back_from_a_missing_workspace() {
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    let result = with_caller(caller(&member), svc.require_member(&WorkspaceId::new())).await;
    assert!(matches!(result, Err(Error::NotFound(_))));
}

#[tokio::test]
async fn member_tools_manage_another_persons_agent_without_a_workspace_grant() {
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    let ws = WorkspaceId::from("member-tools");
    svc.store.insert_workspace(&workspace(&ws)).await.unwrap();
    let agent = with_caller(
        Caller::Daemon,
        svc.agent_create(
            ws.clone(),
            Some("Owner-created".into()),
            Some("gpt-test".into()),
            None,
            None,
            None,
            intent_core::AgentCreateExtra {
                provider: Some("codex".into()),
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap();
    let id = AgentId::from(agent["agent"]["id"].as_str().unwrap());
    with_caller(caller(&member), async {
        svc.agent_update(id.clone(), None, json!({"model": "member-choice"}))
            .await
            .unwrap();
        svc.agent_delete(id.clone(), None).await.unwrap();
        assert!(svc.agent_get(id, None).await.is_err());
    })
    .await;
}

#[tokio::test]
async fn member_tools_permission_lists_include_manageable_workspaces() {
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    let ws = WorkspaceId::from("member-prompts");
    svc.store.insert_workspace(&workspace(&ws)).await.unwrap();
    let agent = with_caller(
        Caller::Daemon,
        svc.agent_create(
            ws.clone(),
            None,
            Some("gpt-test".into()),
            None,
            None,
            None,
            intent_core::AgentCreateExtra {
                provider: Some("codex".into()),
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap();
    let id = AgentId::from(agent["agent"]["id"].as_str().unwrap());
    with_caller(caller(&member), async {
        assert!(svc
            .owned_workspace_ids()
            .await
            .unwrap()
            .unwrap()
            .contains(&ws));
        assert_eq!(
            svc.agent_pending_permissions(Some(id)).await.unwrap(),
            json!({"requests": []})
        );
        assert_eq!(
            svc.agent_pending_permissions(None).await.unwrap(),
            json!({"requests": []})
        );
    })
    .await;
}

#[tokio::test]
async fn member_tools_share_configured_mcp_without_admin_authority() {
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    with_caller(caller(&member), async {
        svc.mcp_list_servers(None).await.unwrap();
        assert!(matches!(
            svc.settings_list().await,
            Err(Error::Forbidden(_))
        ));
        assert!(matches!(
            svc.agent_replace_messages(AgentId::new(), None, json!([]))
                .await,
            Err(Error::Forbidden(_))
        ));
    })
    .await;
}

#[tokio::test]
async fn host_member_reads_current_and_future_workspaces_without_direct_grants() {
    let tmp = TempDb::new();
    let (svc, owner, member) = fixture(&tmp).await;
    with_caller(caller(&member), async {
        assert!(svc
            .list_workspaces(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
            .await
            .unwrap()
            .is_empty());
        for id in ["existing", "future"] {
            let ws = workspace(&WorkspaceId::from(id));
            svc.store.insert_workspace(&ws).await.unwrap();
            let got = serde_json::to_value(svc.get_workspace(ws.id).await.unwrap()).unwrap();
            assert_eq!(got["ownerPrincipalId"], owner.0);
            assert_eq!(got["myRole"], "collaborator");
            assert_eq!(got["canManage"], true);
        }
        for rows in [
            svc.list_workspaces(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
                .await
                .unwrap(),
            svc.list_workspaces_lite(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
                .await
                .unwrap(),
        ] {
            assert_eq!(rows.len(), 2);
            for row in rows {
                assert_eq!(serde_json::to_value(row).unwrap()["canManage"], true);
            }
        }
    })
    .await;
}

#[tokio::test]
async fn host_member_creates_on_empty_host_preserving_primary_ownership() {
    let tmp = TempDb::new();
    let (svc, owner, member) = fixture(&tmp).await;
    with_caller(caller(&member), async {
        let result = svc
            .create_workspace(
                WorkspaceCreate {
                    title: Some("Member workspace".into()),
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        let ws = serde_json::to_value(result.workspace).unwrap();
        assert_eq!(ws["ownerPrincipalId"], owner.0);
        assert_eq!(ws["myRole"], "collaborator");
        assert_eq!(ws["canManage"], true);
    })
    .await;
}

#[tokio::test]
async fn retained_collaborator_row_does_not_reduce_host_management() {
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    let ws = workspace(&WorkspaceId::from("retained-guest"));
    svc.store.insert_workspace(&ws).await.unwrap();
    svc.store
        .add_workspace_member(&ws.id, &member, WorkspaceRole::Collaborator)
        .await
        .unwrap();
    with_caller(caller(&member), async {
        let got = svc
            .update_workspace(
                ws.id,
                WorkspaceUpdate {
                    default_model: Some("member-selection".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(got.default_model.as_deref(), Some("member-selection"));
        assert_eq!(serde_json::to_value(got).unwrap()["canManage"], true);
        assert!(matches!(
            Services::require_administrator("settings.set"),
            Err(Error::Forbidden(_))
        ));
    })
    .await;
}

#[tokio::test]
async fn principal_discovery_uses_durable_role_without_a_forge_profile() {
    let tmp = TempDb::new();
    let (svc, owner, member) = fixture(&tmp).await;
    for (id, role, admin) in [(owner, "owner", true), (member, "member", false)] {
        let me = with_caller(caller(&id), svc.principal_me()).await.unwrap();
        assert_eq!(me["id"], id.0);
        assert_eq!(me["hostRole"], role);
        assert_eq!(me["isAdministrator"], admin);
        assert_eq!(me["hostMembershipRevision"], 1);
    }
}

#[tokio::test]
async fn host_member_lifecycle_uses_existing_archive_and_incremental_delete() {
    let tmp = TempDb::new();
    let (svc, owner, member) = fixture(&tmp).await;
    with_caller(caller(&member), async {
        let created = svc
            .create_workspace(WorkspaceCreate::default(), Some("create-once".into()))
            .await
            .unwrap()
            .workspace;
        let replay = svc
            .create_workspace(WorkspaceCreate::default(), Some("create-once".into()))
            .await
            .unwrap()
            .workspace;
        assert_eq!(created.id, replay.id);
        assert!(replay.membership.unwrap().can_manage);
        let archived = svc
            .archive_workspace(created.id.clone(), None)
            .await
            .unwrap();
        assert!(archived.archived);
        assert!(archived.membership.unwrap().can_manage);
        assert!(svc
            .list_workspaces(intent_core::WorkspaceListFilter::ACTIVE)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            svc.list_workspaces(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
                .await
                .unwrap()
                .len(),
            1
        );
        let restored = svc.unarchive_workspace(created.id.clone()).await.unwrap();
        assert!(!restored.archived);
        assert!(restored.membership.unwrap().can_manage);
        let summary = svc
            .get_workspace(created.id.clone())
            .await
            .unwrap()
            .membership
            .unwrap();
        assert_eq!(summary.owner_principal_id, Some(owner));
        assert_eq!(summary.my_role, Some(WorkspaceRole::Collaborator));
        svc.delete_workspace(created.id.clone()).await.unwrap();
        assert!(matches!(
            svc.get_workspace(created.id).await,
            Err(Error::NotFound(_))
        ));
    })
    .await;
}

#[tokio::test]
async fn workspace_guests_unknown_and_unbound_cannot_gain_host_capabilities() {
    async fn assert_execution_reads_refused(svc: &Services) {
        let errors = [
            svc.host_execution_context().await.unwrap_err(),
            svc.execution_provider_paths().await.unwrap_err(),
            svc.observe_execution_readiness(json!({"providers":[]}))
                .await
                .unwrap_err(),
        ];
        for error in errors {
            assert!(
                matches!(error, Error::Forbidden(_) | Error::NotFound(_)),
                "{error}"
            );
        }
    }
    if super::tests::reran_unarmed(
        "capability::host_role_tests::workspace_guests_unknown_and_unbound_cannot_gain_host_capabilities",
    ) {
        return;
    }
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    let shared = WorkspaceId::from("shared");
    let private = WorkspaceId::from("unrelated");
    for id in [&shared, &private] {
        svc.store.insert_workspace(&workspace(id)).await.unwrap();
    }
    svc.store.remove_host_member(&member).await.unwrap();
    svc.store
        .add_workspace_member(&shared, &member, WorkspaceRole::Collaborator)
        .await
        .unwrap();
    // Deliberately retain the old admitted member role: only durable grants count.
    with_caller(caller(&member), async {
        assert_execution_reads_refused(&svc).await;
        let rows = svc
            .list_workspaces(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, shared);
        assert!(!rows[0].membership.as_ref().unwrap().can_manage);
        assert!(matches!(
            svc.get_workspace(private.clone()).await,
            Err(Error::NotFound(_))
        ));
        assert!(matches!(
            svc.require_workspace_manager(&shared, "workspace.delete")
                .await,
            Err(Error::Forbidden(_))
        ));
        assert!(matches!(
            svc.require_workspace_creator("workspace.create").await,
            Err(Error::Forbidden(_))
        ));
        assert!(matches!(
            svc.settings_list().await,
            Err(Error::Forbidden(_))
        ));
        let updated = svc
            .update_workspace(
                shared.clone(),
                WorkspaceUpdate {
                    title: Some("Guest title".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(!updated.membership.unwrap().can_manage);
    })
    .await;
    with_caller(caller(&PrincipalId::new()), async {
        assert_execution_reads_refused(&svc).await;
        assert!(svc
            .list_workspaces(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
            .await
            .is_err());
        assert!(svc.principal_me().await.is_err());
        assert!(svc
            .require_workspace_creator("workspace.create")
            .await
            .is_err());
        assert!(matches!(
            svc.get_workspace(shared.clone()).await,
            Err(Error::NotFound(_))
        ));
    })
    .await;
    assert!(matches!(
        svc.require_workspace_manager(&shared, "workspace.delete")
            .await,
        Err(Error::Forbidden(_))
    ));
    assert!(matches!(
        svc.require_workspace_creator("workspace.create").await,
        Err(Error::Forbidden(_))
    ));
    assert_execution_reads_refused(&svc).await;
    svc.principal_me()
        .await
        .expect_err("principal discovery requires a bound caller");
}

#[tokio::test]
async fn removed_member_cannot_reuse_admitted_role_or_reconnect_credential() {
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    let ws = WorkspaceId::from("revoked");
    svc.store.insert_workspace(&workspace(&ws)).await.unwrap();
    svc.store
        .add_workspace_member(&ws, &member, WorkspaceRole::Collaborator)
        .await
        .unwrap();
    let hash = "b".repeat(64);
    svc.store
        .insert_principal_credential(&member, &hash)
        .await
        .unwrap();
    assert_eq!(
        svc.resolve_principal_credential(hash.clone())
            .await
            .unwrap(),
        Some(member.clone())
    );
    assert_eq!(
        svc.principal_host_role(member.clone()).await.unwrap(),
        HostRole::Member
    );
    with_caller(caller(&member), async {
        assert!(
            svc.get_workspace(ws.clone())
                .await
                .unwrap()
                .membership
                .unwrap()
                .can_manage
        );
        svc.store.remove_host_member(&member).await.unwrap();
        assert!(svc
            .list_workspaces(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
            .await
            .unwrap()
            .is_empty());
        assert!(matches!(
            svc.get_workspace(ws.clone()).await,
            Err(Error::NotFound(_))
        ));
        assert!(svc
            .require_workspace_manager(&ws, "workspace.delete")
            .await
            .is_err());
        assert!(svc
            .require_workspace_creator("workspace.create")
            .await
            .is_err());
        let me = svc.principal_me().await.unwrap();
        assert_eq!(me["hostRole"], "guest");
        assert_eq!(me["isAdministrator"], false);
        assert_eq!(me["hostMembershipRevision"], 2);
    })
    .await;
    assert_eq!(
        svc.resolve_principal_credential(hash.clone())
            .await
            .unwrap(),
        None
    );
    let restarted = Services::new_isolated(Store::open(&tmp.path).await.unwrap());
    assert_eq!(
        restarted.resolve_principal_credential(hash).await.unwrap(),
        None
    );
    assert_eq!(
        restarted.principal_host_role(member).await.unwrap(),
        HostRole::Guest
    );
}

#[tokio::test]
async fn member_search_inherits_workspaces_but_excludes_chief() {
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    let ws = WorkspaceId::from("searchable");
    svc.store.insert_workspace(&workspace(&ws)).await.unwrap();
    let chief = WorkspaceId::from(intent_core::CHIEF_WORKSPACE_ID);
    with_caller(Caller::Daemon, async {
        for (id, title) in [
            (ws.clone(), "needle ordinary"),
            (chief.clone(), "needle administration"),
        ] {
            svc.create_note(
                id,
                intent_core::NoteCreate {
                    title: title.into(),
                    ..Default::default()
                },
                None,
                None,
            )
            .await
            .unwrap();
        }
    })
    .await;
    with_caller(caller(&member), async {
        assert_eq!(
            svc.visible_workspace_ids().await.unwrap().unwrap(),
            HashSet::from([ws])
        );
        let result = svc
            .search_notes("needle".into(), None, None, None, true, None, None)
            .await
            .unwrap();
        let text = result.to_string();
        assert!(text.contains("needle ordinary"), "{result}");
        assert!(!text.contains("needle administration"), "{result}");
        assert!(matches!(
            svc.get_workspace(chief.clone()).await,
            Err(Error::NotFound(_))
        ));
        assert!(matches!(
            svc.require_workspace_manager(&chief, "workspace.update")
                .await,
            Err(Error::NotFound(_))
        ));
        // Prompt/tool owner gates are intentionally left to their assigned task.
        assert!(svc
            .require_owner(&WorkspaceId::from("searchable"), "agent.respondPermission")
            .await
            .is_err());
    })
    .await;
}

#[tokio::test]
async fn host_member_list_authority_cost_does_not_grow_per_workspace() {
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    svc.store
        .insert_workspace(&workspace(&WorkspaceId::from("first")))
        .await
        .unwrap();
    // A single list call can leave lazy read connections whose setup PRAGMAs
    // would otherwise enter a later measured span.
    crate::test_tracing::warm_sqlx_pool(svc.store.read_pool()).await;
    with_caller(caller(&member), async {
        svc.list_workspaces_lite(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
            .await
            .unwrap();
        let (first, small) = crate::test_tracing::count_sqlx_statements(
            svc.list_workspaces_lite(intent_core::WorkspaceListFilter::WITH_ARCHIVED),
        )
        .await;
        assert_eq!(first.unwrap().len(), 1);
        for i in 0..40 {
            svc.store
                .insert_workspace(&workspace(&WorkspaceId::from(format!("extra-{i}"))))
                .await
                .unwrap();
        }
        svc.list_workspaces_lite(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
            .await
            .unwrap();
        let (many, large) = crate::test_tracing::count_sqlx_statements(
            svc.list_workspaces_lite(intent_core::WorkspaceListFilter::WITH_ARCHIVED),
        )
        .await;
        let many = many.unwrap();
        assert_eq!(many.len(), 41);
        assert!(many
            .iter()
            .all(|w| w.membership.as_ref().unwrap().can_manage));
        assert!(
            small > 0 && large <= small + 1,
            "list query count grew with membership rows: {small} -> {large}"
        );
    })
    .await;
}

#[tokio::test]
async fn member_prompt_filter_retains_all_manageable_agents_and_no_hidden_ids() {
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    let mut ids = Vec::new();
    for ws in [
        WorkspaceId::from("prompt-a"),
        WorkspaceId::from("prompt-b"),
        WorkspaceId::chief(),
    ] {
        if svc.store.get_workspace(&ws).await.is_err() {
            svc.store.insert_workspace(&workspace(&ws)).await.unwrap();
        }
        let created = with_caller(
            Caller::Daemon,
            svc.agent_create(
                ws.clone(),
                None,
                Some("gpt-test".into()),
                None,
                None,
                None,
                intent_core::AgentCreateExtra {
                    provider: Some("codex".into()),
                    ..Default::default()
                },
            ),
        )
        .await
        .unwrap();
        ids.push(AgentId::from(created["agent"]["id"].as_str().unwrap()));
    }
    svc.store
        .add_workspace_member(
            &WorkspaceId::from("prompt-b"),
            &member,
            WorkspaceRole::Collaborator,
        )
        .await
        .unwrap();
    let requests: Vec<_> = ids
        .iter()
        .chain(std::iter::once(&AgentId::from("unknown")))
        .enumerate()
        .map(|(i, id)| intent_acp::PermissionRequestData {
            request_id: format!("permission-{i}"),
            session_id: id.0.clone(),
            title: "Approval".into(),
            description: None,
            options: Vec::new(),
            agent_name: "Shared agent".into(),
            risk_level: intent_acp::permission::RiskLevel::Low,
            timestamp: 0,
        })
        .collect();
    with_caller(caller(&member), async {
        let mut visible = requests.clone();
        svc.retain_owned_agent_prompts(&mut visible).await.unwrap();
        assert_eq!(
            visible
                .iter()
                .map(|r| r.session_id.as_str())
                .collect::<Vec<_>>(),
            [&ids[0].0, &ids[1].0]
        );
        for id in &ids[..2] {
            svc.require_agent_owner(id, "agent.respondPermission")
                .await
                .unwrap();
        }
        assert!(svc
            .agent_pending_permissions(Some(ids[2].clone()))
            .await
            .is_err());
        assert!(svc
            .agent_pending_permissions(Some(AgentId::from("unknown")))
            .await
            .is_err());
    })
    .await;
    svc.store.remove_host_member(&member).await.unwrap();
    svc.store
        .add_workspace_member(
            &WorkspaceId::from("prompt-a"),
            &member,
            WorkspaceRole::Collaborator,
        )
        .await
        .unwrap();
    with_caller(caller(&member), async {
        let mut visible = requests.clone();
        svc.retain_owned_agent_prompts(&mut visible).await.unwrap();
        assert!(
            visible.is_empty(),
            "a guest's readable agent is not an answerable prompt"
        );
        assert!(matches!(
            svc.require_agent_owner(&ids[0], "agent.respondPermission")
                .await,
            Err(Error::Forbidden(_))
        ));
    })
    .await;
}

#[tokio::test]
async fn member_execution_errors_are_classified_and_sanitized_without_changing_owner_errors() {
    use crate::execution_call::{ai_authorization_error, forge_error, git_error};
    use intent_core::execution::ExecutionAuthorizationReason as Reason;
    use intent_sourcecontrol::Error as ScError;
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    with_caller(
        caller(&member),
        svc.execution_call(async {
            for (error, reason) in [
                (
                    ScError::NotConfigured("secret-missing".into()),
                    Reason::Missing,
                ),
                (ScError::Auth("secret-rejected".into()), Reason::Rejected),
                (
                    ScError::Auth("insufficient_scope secret-scope".into()),
                    Reason::InsufficientScope,
                ),
            ] {
                let error = forge_error(error);
                let auth = error.execution_authorization().unwrap();
                assert_eq!(auth.reason, reason);
                assert_eq!(auth.recovery.actor, "host-owner");
                assert!(error.to_string().contains("connected host"));
                assert!(!error.to_string().contains("secret-"));
                assert!(!json!(auth).to_string().contains("secret-"));
            }
            for error in [
                ScError::Api("network".into()),
                ScError::RateLimited("limit".into()),
                ScError::NotFound("repo".into()),
            ] {
                assert!(forge_error(error).execution_authorization().is_none());
            }
            for (url, hint) in [
                ("https://github.com/org/repo", true),
                ("git@github.com:org/repo", false),
                ("https://gitlab.com/org/repo", false),
                ("/tmp/local", false),
            ] {
                let error = git_error(Error::GitAuthorization("provider-secret".into()), Some(url));
                let auth = error.execution_authorization().unwrap();
                assert_eq!(auth.recovery.setting.is_some(), hint, "{url}");
                assert!(!json!(auth).to_string().contains("org/repo"));
            }
            assert!(git_error(
                Error::Internal("fatal: authentication failed".into()),
                Some("https://github.com/org/repo")
            )
            .execution_authorization()
            .is_none());
            let error = ai_authorization_error(
                Error::InvalidParams("private provider error".into()),
                "codex",
                Reason::Rejected,
            );
            let auth = error.execution_authorization().unwrap();
            assert_eq!(auth.host, None);
            assert_eq!(auth.recovery.setting, None);
            assert_eq!(auth.recovery.action, "check-ai-authorization");
            assert!(!error.to_string().contains("private provider error"));
            Ok(())
        }),
    )
    .await
    .unwrap();
    with_caller(Caller::Daemon,svc.execution_call(async {
        assert!(matches!(forge_error(ScError::Auth("original".into())), Error::Internal(s) if s=="source control auth error: original"));
        assert!(matches!(ai_authorization_error(Error::InvalidParams("original".into()),"codex",Reason::Missing),Error::InvalidParams(s) if s=="original"));
        Ok(())
    })).await.unwrap();
}

#[tokio::test]
async fn member_mcp_toggle_is_workspace_scoped_and_global_setup_stays_owner_only() {
    use std::sync::Arc;
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    let registry =
        Arc::new(crate::SettingsRegistry::load(tmp.path.with_extension("toml")).unwrap());
    let svc = svc
        .with_settings_registry(registry)
        .with_secret_store(Arc::new(crate::settings::InMemorySecretStore::default()));
    let ws = WorkspaceId::new();
    svc.store.insert_workspace(&workspace(&ws)).await.unwrap();
    with_caller(
        Caller::Daemon,
        svc.mcp_servers_create(
            json!({"id":"shared-tool","transport":"stdio","command":"unused","enabled":false}),
        ),
    )
    .await
    .unwrap();
    with_caller(caller(&member), async {
        for enabled in [false, true] {
            let result = svc
                .mcp_servers_toggle("shared-tool".into(), enabled, Some(ws.clone()))
                .await
                .unwrap();
            assert_eq!(result["workspaceDisabled"], !enabled);
        }
        assert!(matches!(
            svc.mcp_servers_toggle("shared-tool".into(), true, None)
                .await,
            Err(Error::Forbidden(_))
        ));
        assert!(matches!(
            svc.mcp_servers_delete("shared-tool".into()).await,
            Err(Error::Forbidden(_))
        ));
        assert!(matches!(
            svc.mcp_oauth_list().await,
            Err(Error::Forbidden(_))
        ));
        assert!(matches!(
            svc.repo_remove("/ignored".into()).await,
            Err(Error::Forbidden(_))
        ));
    })
    .await;
}

/// Exercise the public service entries, rather than supplying the missing
/// execution scope in the test. Monitor flush intentionally remains owner-only
/// on WSS; its already-shared service entry is tested separately here.
fn take_execution_invalidation(svc: &Services) -> bool {
    let notification = svc.execution_invalidation.notified();
    tokio::pin!(notification);
    std::future::Future::poll(
        notification.as_mut(),
        &mut std::task::Context::from_waker(std::task::Waker::noop()),
    )
    .is_ready()
}

async fn assert_member_pr_authorization_entry(flush: bool) {
    use crate::tests::pr::StubForge;
    use intent_core::execution::ExecutionAuthorizationReason as Reason;
    use intent_sourcecontrol::Error as ScError;
    use std::sync::Arc;

    type ErrorCase = (fn() -> ScError, Option<Reason>);

    for retained_guest in [false, true] {
        let tmp = TempDb::new();
        let (svc, owner, member) = fixture(&tmp).await;
        let ws = WorkspaceId::new();
        let mut row = workspace(&ws);
        row.repository_owner = Some("o".into());
        row.repository_name = Some("r".into());
        row.pr_number = Some(42);
        svc.store.insert_workspace(&row).await.unwrap();
        if retained_guest {
            svc.store
                .add_workspace_member(&ws, &member, WorkspaceRole::Collaborator)
                .await
                .unwrap();
        }
        let member_caller = Caller::Wire {
            principal_id: member,
            host_role: if retained_guest {
                intent_core::HostRole::Guest
            } else {
                intent_core::HostRole::Member
            },
        };
        let owner_caller = Caller::Wire {
            principal_id: owner,
            host_role: intent_core::HostRole::Owner,
        };
        let svc = svc.with_source_control(Arc::new(StubForge::default()));
        let monitor = if flush {
            let agent = with_caller(
                owner_caller.clone(),
                svc.agent_create(
                    ws.clone(),
                    None,
                    Some("test".into()),
                    None,
                    None,
                    None,
                    intent_core::AgentCreateExtra {
                        provider: Some("codex".into()),
                        ..Default::default()
                    },
                ),
            )
            .await
            .unwrap();
            let agent = AgentId::from(agent["agent"]["id"].as_str().unwrap());
            let value = with_caller(
                owner_caller.clone(),
                svc.pr_monitor_start(ws.clone(), agent, 42, Some("o/r".into())),
            )
            .await
            .unwrap();
            Some(intent_core::PrMonitorId::from(
                value["monitor"]["monitorId"].as_str().unwrap(),
            ))
        } else {
            None
        };
        let cases: [ErrorCase; 6] = [
            (
                || ScError::NotConfigured("private-missing".into()),
                Some(Reason::Missing),
            ),
            (
                || ScError::Auth("private-rejected".into()),
                Some(Reason::Rejected),
            ),
            (
                || ScError::Auth("insufficient_scope private-scopes".into()),
                Some(Reason::InsufficientScope),
            ),
            (|| ScError::Api("network failure".into()), None),
            (|| ScError::RateLimited("quota exhausted".into()), None),
            (|| ScError::NotFound("missing repository".into()), None),
        ];
        for (make_error, reason) in cases {
            let svc = svc
                .clone()
                .with_source_control(Arc::new(StubForge::with_get_pr_error(make_error)));
            let invoke = || async {
                if let Some(id) = &monitor {
                    svc.pr_monitor_flush_pending(ws.clone(), id.clone(), true)
                        .await
                } else {
                    svc.pr_status(ws.clone()).await
                }
            };
            let legacy = with_caller(owner_caller.clone(), invoke())
                .await
                .unwrap_err();
            assert!(legacy.execution_authorization().is_none());
            let expected = if flush && matches!(make_error(), ScError::NotFound(_)) {
                "internal error: PR #42 not found in o/r".to_string()
            } else if matches!(make_error(), ScError::RateLimited(_)) {
                make_error().to_string()
            } else {
                format!("internal error: {}", make_error())
            };
            assert_eq!(legacy.to_string(), expected);
            // Consume the owner's notification before checking the member call.
            let _ = take_execution_invalidation(&svc);
            let error = with_caller(member_caller.clone(), invoke())
                .await
                .unwrap_err();
            assert_eq!(error.code(), legacy.code());
            if let Some(reason) = reason {
                let auth = error
                    .execution_authorization()
                    .expect("member entry must classify authorization");
                assert_eq!(auth.reason, reason);
                assert_eq!(auth.provider_id.as_deref(), Some("stub"));
                assert_eq!(auth.host, None);
                assert_eq!(auth.recovery.actor, "host-owner");
                assert_eq!(auth.recovery.action, "check-git-authorization");
                assert!(error.to_string().contains("connected host"));
                assert!(!error.to_string().contains("private-"));
                assert!(!json!(auth).to_string().contains("private-"));
                assert!(take_execution_invalidation(&svc));
                if let Some(id) = &monitor {
                    let saved = svc.store.get_pr_monitor(id).await.unwrap();
                    assert!(!saved.last_error.unwrap().contains("private-"));
                }
            } else {
                assert!(error.execution_authorization().is_none());
                assert_eq!(error.to_string(), legacy.to_string());
                assert!(!take_execution_invalidation(&svc));
            }
        }
    }
}

#[tokio::test]
async fn member_pr_status_entry_classifies_authorization_and_preserves_controls() {
    assert_member_pr_authorization_entry(false).await;
}

#[tokio::test]
async fn member_pr_monitor_flush_service_entry_classifies_authorization_and_preserves_controls() {
    assert_member_pr_authorization_entry(true).await;
}

#[tokio::test]
#[expect(
    clippy::float_cmp,
    reason = "exact event counts over a one-minute window"
)]
async fn guest_owner_permission_history_tracks_current_management_scope() {
    use intent_core::events::{AGENT_PERMISSION_REQUEST, AGENT_PERMISSION_RESOLVED, TERMINAL_DATA};
    use intent_core::{ActorType, EventActor, EventQueryParams};
    use intent_store::NewEvent;

    let tmp = TempDb::new();
    let (svc, primary, guest) = fixture(&tmp).await;
    svc.store.remove_host_member(&guest).await.unwrap();
    let owned = WorkspaceId::new();
    let shared = WorkspaceId::new();
    let hidden = WorkspaceId::new();
    for id in [&owned, &shared, &hidden] {
        svc.store.insert_workspace(&workspace(id)).await.unwrap();
        for kind in [
            AGENT_PERMISSION_REQUEST,
            AGENT_PERMISSION_RESOLVED,
            TERMINAL_DATA,
        ] {
            svc.store
                .insert_event(&NewEvent {
                    workspace_id: id.clone(),
                    timestamp: now_iso(),
                    event_type: kind.into(),
                    actor: EventActor {
                        actor_type: ActorType::Agent,
                        id: Some("permission-agent".into()),
                        ..Default::default()
                    },
                    session_id: None,
                    correlation_id: None,
                    parent_event_id: None,
                    metadata: None,
                    data: json!({"requestId":"permission-secret", "title":"permission-secret"}),
                })
                .await
                .unwrap();
        }
    }
    svc.store
        .set_workspace_member_role(&owned, &primary, WorkspaceRole::Collaborator)
        .await
        .unwrap();
    svc.store
        .add_workspace_member(&owned, &guest, WorkspaceRole::Owner)
        .await
        .unwrap();
    svc.store
        .add_workspace_member(&shared, &guest, WorkspaceRole::Collaborator)
        .await
        .unwrap();
    let guest_caller = Caller::Wire {
        principal_id: guest.clone(),
        host_role: HostRole::Guest,
    };
    for allowed in [true, false] {
        if !allowed {
            svc.store
                .set_workspace_member_role(&owned, &guest, WorkspaceRole::Collaborator)
                .await
                .unwrap();
        }
        with_caller(guest_caller.clone(), async {
            for ws in [&owned, &shared] {
                let expected = if allowed && ws == &owned { 2 } else { 0 };
                for kind in [None, Some("agent:permission:*".to_string())] {
                    let rows = svc
                        .event_query(
                            ws.clone(),
                            EventQueryParams {
                                event_type: kind,
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap();
                    assert_eq!(
                        rows.as_array().unwrap().len(),
                        expected,
                        "history scope {ws}"
                    );
                }
                let rows = svc
                    .event_query(
                        ws.clone(),
                        EventQueryParams {
                            paginate: Some(true),
                            limit: Some(1),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    rows["items"].as_array().unwrap().len(),
                    usize::from(expected > 0)
                );
                assert_eq!(rows["nextToken"].is_string(), expected > 1);
                let activity = svc
                    .event_agent_activity(ws.clone(), None, None)
                    .await
                    .unwrap();
                assert_eq!(
                    activity.as_array().unwrap().len(),
                    usize::from(expected > 0)
                );
                let summary = svc
                    .event_workspace_summary(ws.clone(), Some(1))
                    .await
                    .unwrap();
                assert_eq!(summary.event_rate, if expected > 0 { 2.0 } else { 0.0 });
            }
            let search = svc
                .search_events("permission-secret".into(), None, None, None)
                .await
                .unwrap();
            let rows = search["matches"].as_array().expect("search matches");
            assert_eq!(
                rows.len(),
                if allowed { 2 } else { 0 },
                "aggregate search: {search}"
            );
            assert!(svc
                .event_query(hidden.clone(), EventQueryParams::default())
                .await
                .is_err());
        })
        .await;
    }
}

#[tokio::test]
async fn shared_global_rules_read_requires_current_admission() {
    let tmp = TempDb::new();
    let (svc, primary, member) = fixture(&tmp).await;
    let global = WorkspaceId::from("global");
    let shared = WorkspaceId::new();
    svc.store
        .insert_workspace(&workspace(&shared))
        .await
        .unwrap();
    let owner = Caller::Wire {
        principal_id: primary,
        host_role: HostRole::Owner,
    };
    with_caller(
        owner,
        svc.rules_update(
            global.clone(),
            "base-system-prompt".into(),
            "Shared instructions".into(),
            Some(true),
        ),
    )
    .await
    .unwrap();
    let expected = with_caller(
        Caller::Daemon,
        svc.rules_get(global.clone(), "base-system-prompt".into()),
    )
    .await
    .unwrap();
    assert_eq!(expected["content"], "Shared instructions");
    for role in [HostRole::Member, HostRole::Guest] {
        let reader = Caller::Wire {
            principal_id: member.clone(),
            host_role: role,
        };
        assert_eq!(
            with_caller(
                reader,
                svc.rules_get(global.clone(), "base-system-prompt".into())
            )
            .await
            .unwrap(),
            expected
        );
    }
    sqlx::query("DELETE FROM host_member WHERE principal_id = ?")
        .bind(&member.0)
        .execute(svc.store.write_pool())
        .await
        .unwrap();
    assert!(
        with_caller(
            caller(&member),
            svc.rules_get(global.clone(), "base-system-prompt".into())
        )
        .await
        .is_err(),
        "removed member cannot reuse admitted role"
    );
    svc.store
        .add_workspace_member(&shared, &member, WorkspaceRole::Collaborator)
        .await
        .unwrap();
    let guest = Caller::Wire {
        principal_id: member.clone(),
        host_role: HostRole::Guest,
    };
    assert_eq!(
        with_caller(
            guest.clone(),
            svc.rules_get(global.clone(), "base-system-prompt".into())
        )
        .await
        .unwrap(),
        expected
    );
    for (ws, key) in [
        (global.clone(), "workspace"),
        (shared.clone(), "workspace"),
        (WorkspaceId::new(), "base-system-prompt"),
        (WorkspaceId::chief(), "base-system-prompt"),
    ] {
        assert!(with_caller(guest.clone(), svc.rules_get(ws, key.into()))
            .await
            .is_err());
    }
    svc.store
        .remove_workspace_member(&shared, &member)
        .await
        .unwrap();
    assert!(
        with_caller(
            guest,
            svc.rules_get(global.clone(), "base-system-prompt".into())
        )
        .await
        .is_err(),
        "last grant removed"
    );
    assert!(
        with_caller(
            caller(&PrincipalId::new()),
            svc.rules_get(global, "base-system-prompt".into())
        )
        .await
        .is_err(),
        "unknown identity"
    );
}

#[tokio::test]
async fn shared_global_rules_update_requires_administrator_directly() {
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    let shared = WorkspaceId::new();
    svc.store
        .insert_workspace(&workspace(&shared))
        .await
        .unwrap();
    svc.store
        .add_workspace_member(&shared, &member, WorkspaceRole::Collaborator)
        .await
        .unwrap();
    for role in [HostRole::Member, HostRole::Guest] {
        if role == HostRole::Guest {
            sqlx::query("DELETE FROM host_member WHERE principal_id = ?")
                .bind(&member.0)
                .execute(svc.store.write_pool())
                .await
                .unwrap();
        }
        for ws in [shared.clone(), WorkspaceId::from("global")] {
            let reader = Caller::Wire {
                principal_id: member.clone(),
                host_role: role,
            };
            let result = with_caller(
                reader,
                svc.rules_update(
                    ws,
                    "base-system-prompt".into(),
                    "Forbidden override".into(),
                    Some(true),
                ),
            )
            .await;
            assert!(
                matches!(result, Err(Error::Forbidden(_))),
                "{role:?}: {result:?}"
            );
        }
    }
    let got = with_caller(
        Caller::Daemon,
        svc.rules_get(shared, "base-system-prompt".into()),
    )
    .await
    .unwrap();
    assert_eq!(got["content"], "");
}

#[tokio::test]
async fn shared_specialist_mutations_require_administrator_directly() {
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    for role in [HostRole::Member, HostRole::Guest] {
        let reader = Caller::Wire {
            principal_id: member.clone(),
            host_role: role,
        };
        with_caller(reader, async {
            assert!(matches!(
                svc.specialist_create("forbidden".into(), json!({}), None, None)
                    .await,
                Err(Error::Forbidden(_))
            ));
            assert!(matches!(
                svc.specialist_edit("developer".into(), json!({}), "user".into(), None)
                    .await,
                Err(Error::Forbidden(_))
            ));
            assert!(matches!(
                svc.specialist_delete("developer".into(), "user".into(), None)
                    .await,
                Err(Error::Forbidden(_))
            ));
        })
        .await;
    }
}

#[tokio::test]
async fn shared_specialist_reads_fence_guest_project_paths() {
    let tmp = TempDb::new();
    let (svc, _, member) = fixture(&tmp).await;
    sqlx::query("DELETE FROM host_member WHERE principal_id = ?")
        .bind(&member.0)
        .execute(svc.store.write_pool())
        .await
        .unwrap();
    let shared = WorkspaceId::new();
    let tree = crate::tests::test_tempdir("shared-specialist-paths");
    let allowed = tree.path().join("allowed");
    let hidden = tree.path().join("hidden");
    for dir in [&allowed, &hidden] {
        let specialists = dir.join(".intent/specialists");
        std::fs::create_dir_all(&specialists).unwrap();
        std::fs::write(
            specialists.join("project-only.md"),
            "---\nname: Project only\ndescription: Project definition\n---\nProject instructions",
        )
        .unwrap();
    }
    let mut row = workspace(&shared);
    row.worktree_path = Some(allowed.to_string_lossy().into_owned());
    svc.store.insert_workspace(&row).await.unwrap();
    svc.store
        .add_workspace_member(&shared, &member, WorkspaceRole::Collaborator)
        .await
        .unwrap();
    let guest = Caller::Wire {
        principal_id: member,
        host_role: HostRole::Guest,
    };
    with_caller(guest, async {
        assert!(svc.specialist_list(None, None).await.is_ok());
        assert!(svc
            .specialist_get("developer".into(), None, None)
            .await
            .is_ok());
        assert!(svc
            .specialist_get(
                "project-only".into(),
                Some(allowed.to_string_lossy().into_owned()),
                None
            )
            .await
            .is_ok());
        assert!(svc
            .specialist_list(Some(allowed.to_string_lossy().into_owned()), None)
            .await
            .is_ok());
        assert!(svc
            .specialist_list_project_only(Some(allowed.to_string_lossy().into_owned()), None)
            .await
            .is_ok());
        assert!(matches!(
            svc.specialist_get(
                "project-only".into(),
                Some(hidden.to_string_lossy().into_owned()),
                None
            )
            .await,
            Err(Error::Forbidden(_))
        ));
        assert!(matches!(
            svc.specialist_list(Some(hidden.to_string_lossy().into_owned()), None)
                .await,
            Err(Error::Forbidden(_))
        ));
        assert!(matches!(
            svc.specialist_list_project_only(Some(hidden.to_string_lossy().into_owned()), None)
                .await,
            Err(Error::Forbidden(_))
        ));
    })
    .await;
}

#[tokio::test]
async fn event_delivery_access_executes_single_sql_statement_and_auth_epoch_tracks_primary() {
    use intent_core::{
        EventDeliveryAccess, PrincipalIdentity, Script, ScriptMode, ScriptPurpose,
        CHIEF_WORKSPACE_ID,
    };

    let tmp = TempDb::new();
    let (svc, owner, member) = fixture(&tmp).await;
    let ws = WorkspaceId::from("single-query-ws");
    svc.store.insert_workspace(&workspace(&ws)).await.unwrap();

    let manager_guest = PrincipalId::from("single-query-manager");
    let now = intent_core::now_iso();
    svc.store
        .upsert_principal(&intent_core::Principal {
            id: manager_guest.clone(),
            github_user_id: Some(9012),
            identity: Some(PrincipalIdentity {
                provider: "github".into(),
                host: "github.com".into(),
                external_user_id: "9012".into(),
            }),
            login: Some("sq-manager".into()),
            display_name: Some("SQ Manager".into()),
            avatar_url: None,
            is_primary: false,
            created_at: now.clone(),
            updated_at: now.clone(),
        })
        .await
        .unwrap();
    svc.store
        .add_workspace_member(&ws, &manager_guest, WorkspaceRole::Manager)
        .await
        .unwrap();

    for (id, purpose) in [
        ("s-saved", ScriptPurpose::Saved),
        ("s-oneoff", ScriptPurpose::OneOff),
    ] {
        svc.store
            .upsert_script_in_workspace(&Script {
                id: id.into(),
                workspace_id: ws.0.clone(),
                name: id.into(),
                command: "echo ok".into(),
                mode: ScriptMode::Command,
                category: None,
                source: "user".into(),
                cwd: None,
                env: None,
                auto_start: None,
                purpose,
                created_at: now.clone(),
                updated_at: None,
                archived_at: None,
                last_run: None,
                remote_author: None,
                health_url: None,
                ready_pattern: None,
            })
            .await
            .unwrap();
    }

    // Primary exposes auth_epoch() and bumps it synchronously on writes.
    let epoch_before = svc
        .auth_epoch()
        .expect("primary Services must expose auth_epoch");
    svc.store
        .set_script_archived_at(&ws, "s-oneoff", Some(&now))
        .await
        .unwrap();
    let epoch_after = svc.auth_epoch().unwrap();
    assert!(epoch_after > epoch_before);

    // Replica returns None so MembershipGate skips caching without leaking maps.
    let (_tx, rx) = tokio::sync::watch::channel(Some("orch-a".to_owned()));
    let replica = crate::Services::new_isolated(svc.store.clone())
        .with_replica(crate::replica::ReplicaState::new(rx));
    assert_eq!(replica.auth_epoch(), None);

    // Warm read pool so lazy connection initialization PRAGMAs don't enter the measured span.
    crate::test_tracing::warm_sqlx_pool(svc.store.read_pool()).await;

    let cases = [
        (
            "primary owner on workspace + saved script",
            owner.clone(),
            Some(ws.clone()),
            Some("s-saved"),
            EventDeliveryAccess {
                host_role: Some(HostRole::Owner),
                workspace_accessible: true,
                can_manage: true,
                my_role: Some(WorkspaceRole::Owner),
                script_is_active_saved: true,
            },
        ),
        (
            "host member on ordinary workspace",
            member.clone(),
            Some(ws.clone()),
            Some("s-saved"),
            EventDeliveryAccess {
                host_role: Some(HostRole::Member),
                workspace_accessible: true,
                can_manage: true,
                my_role: Some(WorkspaceRole::Collaborator),
                script_is_active_saved: true,
            },
        ),
        (
            "host member denied chief workspace",
            member.clone(),
            Some(WorkspaceId::from(CHIEF_WORKSPACE_ID)),
            None,
            EventDeliveryAccess {
                host_role: Some(HostRole::Member),
                workspace_accessible: false,
                can_manage: false,
                my_role: None,
                script_is_active_saved: false,
            },
        ),
        (
            "manager guest with saved script",
            manager_guest.clone(),
            Some(ws.clone()),
            Some("s-saved"),
            EventDeliveryAccess {
                host_role: Some(HostRole::Guest),
                workspace_accessible: true,
                can_manage: false,
                my_role: Some(WorkspaceRole::Manager),
                script_is_active_saved: true,
            },
        ),
        (
            "manager guest with archived oneOff script",
            manager_guest.clone(),
            Some(ws.clone()),
            Some("s-oneoff"),
            EventDeliveryAccess {
                host_role: Some(HostRole::Guest),
                workspace_accessible: true,
                can_manage: false,
                my_role: Some(WorkspaceRole::Manager),
                script_is_active_saved: false,
            },
        ),
        (
            "unknown principal",
            PrincipalId::from("no-such-principal"),
            Some(ws.clone()),
            None,
            EventDeliveryAccess::denied(),
        ),
    ];

    for (label, principal, workspace_id, script_id, expected) in cases {
        let (res, count) = crate::test_tracing::count_sqlx_statements(svc.event_delivery_access(
            principal,
            workspace_id,
            script_id.map(ToOwned::to_owned),
        ))
        .await;
        assert_eq!(res.unwrap(), expected, "{label}");
        assert_eq!(
            count, 1,
            "{label}: event_delivery_access must run exactly 1 SQL SELECT (got {count})"
        );
    }
}
