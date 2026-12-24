//! `cloudMachines.pause` and `kill` admit only the owner and the principal
//! that started the machine.

use intent_core::machines::{
    CloudMachine, CloudMachineSize, CloudSandboxState, CloudStartedBy, ExposedMachine,
    RemoteMachineState,
};
use intent_core::{Error, HostRole, PrincipalId};

use super::*;

/// A non-primary principal; a host member when `member`, else a guest.
async fn principal(backend: &Backend, member: bool) -> PrincipalId {
    let mut person = backend.store().get_primary_principal().await.unwrap();
    person.id = PrincipalId::new();
    person.is_primary = false;
    backend.store().upsert_principal(&person).await.unwrap();
    if member {
        sqlx::query("INSERT INTO host_member (principal_id,added_at) VALUES (?,?)")
            .bind(person.id.as_str())
            .bind(intent_core::now_iso())
            .execute(backend.store().write_pool())
            .await
            .unwrap();
    }
    person.id
}

/// A cloud machine row started by `starter`.
async fn cloud_row(backend: &Backend, id: &str, starter: &PrincipalId) {
    backend
        .store()
        .save_exposed_machine(&ExposedMachine {
            id: id.to_owned(),
            name: "E2B · Worker".into(),
            hosts: vec![],
            port: 7443,
            tc_address: Some(format!("tc-{id}")),
            fingerprint: "ab".repeat(32),
            credential_id: intent_core::ExecutorCredentialId::from(format!("cred-{id}")),
            platform: None,
            capabilities: None,
            observed_at: None,
            state: RemoteMachineState::Standby,
            added_at: intent_core::now_iso(),
            last_connected_at: None,
            node_protocol: None,
            cloud: Some(CloudMachine {
                provider: "e2b".into(),
                cloud_machine_id: "e2b".into(),
                sandbox_id: format!("sbx-{id}"),
                volume_id: None,
                state: CloudSandboxState::Running,
                template: "intent/intent-node-4x8:0".into(),
                size: CloudMachineSize::S4x8,
                started_by: CloudStartedBy {
                    principal_id: starter.to_string(),
                    display_name: None,
                },
                agent_id: "agent-1".into(),
                workspace_id: "ws-1".into(),
                started_at: intent_core::now_iso(),
                running_seconds: 0,
                running_since: Some(intent_core::now_iso()),
                paused_at: None,
                relay_url: None,
            }),
        })
        .await
        .unwrap();
}

async fn call_as(
    backend: &Backend,
    who: &PrincipalId,
    role: HostRole,
    method: &'static str,
    machine_id: &str,
) -> intent_core::Result<Value> {
    with_caller(
        Caller::Wire {
            principal_id: who.clone(),
            host_role: role,
        },
        backend
            .services
            .cloud_machines(method, json!({ "machineId": machine_id })),
    )
    .await
}

#[tokio::test]
async fn pause_and_kill_admit_only_the_owner_and_the_starter() {
    let backend = Backend::new().await;
    let starter = principal(&backend, true).await;
    let other = principal(&backend, true).await;
    let guest = principal(&backend, false).await;
    cloud_row(&backend, "m-1", &starter).await;

    for method in ["pause", "kill"] {
        let refused = call_as(&backend, &other, HostRole::Member, method, "m-1").await;
        assert!(
            matches!(refused, Err(Error::Forbidden(_))),
            "another member may not {method}: {refused:?}"
        );
        let refused = call_as(&backend, &guest, HostRole::Guest, method, "m-1").await;
        assert!(
            matches!(refused, Err(Error::Forbidden(_))),
            "a guest may not {method}: {refused:?}"
        );
    }
    assert!(
        backend
            .store()
            .get_exposed_machine("m-1")
            .await
            .unwrap()
            .is_some(),
        "a refused kill removes nothing"
    );

    // The starter passes the check: pause then fails only because E2B is
    // not configured here, and kill removes the machine.
    let paused = call_as(&backend, &starter, HostRole::Member, "pause", "m-1").await;
    match paused {
        Err(Error::RemoteMachine(failure)) => {
            assert_eq!(failure.data["reason"], "not-configured", "{failure:?}");
        }
        other => panic!("the starter's pause reaches E2B: {other:?}"),
    }
    let killed = call_as(&backend, &starter, HostRole::Member, "kill", "m-1")
        .await
        .expect("the starter may kill");
    assert_eq!(killed["ok"], true);
    assert!(backend
        .store()
        .get_exposed_machine("m-1")
        .await
        .unwrap()
        .is_none());

    // The owner may act on any machine; an unknown one is not-found.
    let owner = backend.store().get_primary_principal().await.unwrap().id;
    cloud_row(&backend, "m-2", &starter).await;
    match call_as(&backend, &owner, HostRole::Owner, "pause", "m-2").await {
        Err(Error::RemoteMachine(failure)) => {
            assert_eq!(failure.data["reason"], "not-configured", "{failure:?}");
        }
        other => panic!("the owner's pause reaches E2B: {other:?}"),
    }
    call_as(&backend, &owner, HostRole::Owner, "kill", "m-2")
        .await
        .expect("the owner may kill");
    let unknown = call_as(&backend, &owner, HostRole::Owner, "pause", "m-2").await;
    match unknown {
        Err(Error::RemoteMachine(failure)) => assert_eq!(failure.data["code"], "not-found"),
        other => panic!("an unknown machine is not-found: {other:?}"),
    }
}

/// A cloud row for `workspace`'s home, started by `starter`, that holds
/// that workspace's home (nodes.md "Cloud homes" 2: pause and kill follow
/// the workspace owner).
async fn home_row(backend: &Backend, id: &str, workspace: &str, starter: &PrincipalId) {
    cloud_row(backend, id, starter).await;
    let mut row = backend
        .store()
        .get_exposed_machine(id)
        .await
        .unwrap()
        .unwrap();
    let mut cloud = row.cloud.take().unwrap();
    cloud.agent_id = format!("home-{workspace}");
    cloud.workspace_id = workspace.to_owned();
    backend
        .store()
        .update_cloud_machine(id, &cloud)
        .await
        .unwrap();
    backend
        .store()
        .set_workspace_home(
            &intent_core::WorkspaceId::from(workspace),
            &intent_core::WorkspaceHome {
                node_id: Some(id.to_owned()),
                ..crate::cloud::home::new_home("e2b", "E2B")
            },
        )
        .await
        .unwrap();
}

async fn workspace_owned_by(backend: &Backend, id: &str, owner: &PrincipalId) {
    backend
        .store()
        .insert_workspace(&intent_core::Workspace {
            id: intent_core::WorkspaceId::from(id),
            title: id.into(),
            ..Default::default()
        })
        .await
        .unwrap();
    for sql in [
        "UPDATE workspace_member SET principal_id = ? WHERE workspace_id = ? AND role = 'owner'",
        "UPDATE workspace SET owner_principal_id = ? WHERE id = ?",
    ] {
        sqlx::query(sql)
            .bind(owner.as_str())
            .bind(id)
            .execute(backend.store().write_pool())
            .await
            .unwrap();
    }
    assert_eq!(
        backend
            .store()
            .get_workspace_owner_principal_id(&intent_core::WorkspaceId::from(id))
            .await
            .unwrap()
            .as_ref(),
        Some(owner)
    );
}

/// A sandbox that holds a workspace's home: its workspace's current owner
/// may pause and kill it even when another person started it (the owner
/// changed, or the sandbox was an agent's); a collaborator of that
/// workspace may not.
#[tokio::test]
async fn pause_and_kill_of_a_home_sandbox_follow_the_workspace_owner() {
    let backend = Backend::new().await;
    let starter = principal(&backend, true).await;
    let owner = principal(&backend, true).await;
    let collaborator = principal(&backend, false).await;
    workspace_owned_by(&backend, "ws-home", &owner).await;
    backend
        .store()
        .add_workspace_member(
            &intent_core::WorkspaceId::from("ws-home"),
            &collaborator,
            intent_core::WorkspaceRole::Collaborator,
        )
        .await
        .unwrap();
    home_row(&backend, "m-home", "ws-home", &starter).await;

    for method in ["pause", "kill"] {
        let refused = call_as(&backend, &collaborator, HostRole::Guest, method, "m-home").await;
        assert!(
            matches!(refused, Err(Error::Forbidden(_))),
            "a collaborator may not {method}: {refused:?}"
        );
    }
    match call_as(&backend, &owner, HostRole::Member, "pause", "m-home").await {
        Err(Error::RemoteMachine(failure)) => {
            assert_eq!(failure.data["reason"], "not-configured", "{failure:?}");
        }
        other => panic!("the workspace owner's pause reaches E2B: {other:?}"),
    }
    call_as(&backend, &owner, HostRole::Member, "kill", "m-home")
        .await
        .expect("the workspace owner may kill its home's sandbox");
    assert!(backend
        .store()
        .get_exposed_machine("m-home")
        .await
        .unwrap()
        .is_none());
}

/// The race of an agent start and a home-only start of the same cloud
/// home (5a): a failed agent start detaches the home it holds even while a
/// home-only start runs; a home it does not hold is left to that start, or
/// detached when none runs; a home another sandbox holds is untouched.
#[tokio::test]
async fn a_failed_agent_start_settles_the_cloud_home_it_raced_for() {
    use intent_core::{HomeState, WorkspaceId};

    async fn home_of(backend: &Backend, ws: &str) -> intent_core::WorkspaceHome {
        let ws = WorkspaceId::from(ws);
        backend
            .store()
            .get_workspace_home(&ws)
            .await
            .unwrap()
            .unwrap()
    }
    async fn starting_home(backend: &Backend, ws: &str) -> intent_core::WorkspaceHome {
        let owner = backend.store().get_primary_principal().await.unwrap().id;
        workspace_owned_by(backend, ws, &owner).await;
        let home = crate::cloud::home::new_home("e2b", "E2B");
        let ws = WorkspaceId::from(ws);
        backend
            .store()
            .set_workspace_home(&ws, &home)
            .await
            .unwrap();
        crate::cloud::home::mark_starting(&backend.services, &ws, &home).await;
        home
    }

    let backend = Backend::new().await;
    let svc = &backend.services;

    // Held by the failed agent start, a home-only start in flight.
    let home = starting_home(&backend, "ws-held").await;
    let ws = WorkspaceId::from("ws-held");
    crate::cloud::test_hold_start(svc, &crate::cloud::home::start_key(&ws), "e2b", "ws-held");
    assert!(
        crate::cloud::home::claim(svc, &ws, &home.home_id, "e2b", "m-agent")
            .await
            .unwrap()
    );
    crate::cloud::home::agent_start_failed(svc, &ws, &home, Some("m-agent")).await;
    let after = home_of(&backend, "ws-held").await;
    assert_eq!(after.state, HomeState::Detached, "{after:?}");
    assert_eq!(after.node_id, None);

    // Unheld, a home-only start in flight: left to it.
    let home = starting_home(&backend, "ws-left").await;
    let ws = WorkspaceId::from("ws-left");
    crate::cloud::test_hold_start(svc, &crate::cloud::home::start_key(&ws), "e2b", "ws-left");
    crate::cloud::home::agent_start_failed(svc, &ws, &home, Some("m-agent")).await;
    assert_eq!(
        home_of(&backend, "ws-left").await.state,
        HomeState::Starting
    );

    // Unheld, no other start: detached.
    let home = starting_home(&backend, "ws-alone").await;
    let ws = WorkspaceId::from("ws-alone");
    crate::cloud::home::agent_start_failed(svc, &ws, &home, None).await;
    assert_eq!(
        home_of(&backend, "ws-alone").await.state,
        HomeState::Detached
    );

    // Held by the home-only sandbox, which won: untouched.
    let home = starting_home(&backend, "ws-won").await;
    let ws = WorkspaceId::from("ws-won");
    assert!(
        crate::cloud::home::claim(svc, &ws, &home.home_id, "e2b", "m-home")
            .await
            .unwrap()
    );
    crate::cloud::home::agent_start_failed(svc, &ws, &home, Some("m-agent")).await;
    let after = home_of(&backend, "ws-won").await;
    assert_eq!(after.node_id.as_deref(), Some("m-home"));
    assert_ne!(after.state, HomeState::Detached);
}

/// A rebuilt cloud home's notice (nodes.md "Cloud homes" 5) is posted
/// exactly once: a daemon that stopped after posting it but before
/// recording the rebuild as done finds the note at the next open instead
/// of posting another, and the rebuild is then done.
#[tokio::test]
async fn a_rebuilt_home_s_notice_is_posted_once_across_a_crash() {
    use intent_core::WorkspaceId;

    let backend = Backend::new().await;
    let svc = &backend.services;
    let owner = backend.store().get_primary_principal().await.unwrap().id;
    let starter = owner.clone();
    workspace_owned_by(&backend, "ws-rebuilt", &owner).await;
    home_row(&backend, "m-gone", "ws-rebuilt", &starter).await;
    let ws = WorkspaceId::from("ws-rebuilt");
    let renewed = crate::cloud::home::sandbox_removed(svc, "m-gone", true)
        .await
        .unwrap();
    assert_eq!(renewed.len(), 1);
    let home_id = renewed[0].home_id.clone();
    let notices = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM note WHERE workspace_id = ? AND title = 'The home was rebuilt'",
        )
        .bind(ws.as_str())
        .fetch_one(backend.store().read_pool())
        .await
        .unwrap()
    };

    // Posted, then the daemon stopped before the rebuild was done.
    svc.post_home_rebuilt_notice(&ws, &home_id, "E2B", None)
        .await
        .unwrap();
    assert!(backend
        .store()
        .home_rebuild_of(&ws, &home_id)
        .await
        .unwrap()
        .is_some());

    // The next opens: no second note, and the rebuild is done.
    crate::cloud::home::rebuilt(svc, &ws, &home_id).await;
    crate::cloud::home::rebuilt(svc, &ws, &home_id).await;
    assert_eq!(notices().await, 1);
    assert!(backend
        .store()
        .home_rebuild_of(&ws, &home_id)
        .await
        .unwrap()
        .is_none());
}

mod entries {
    //! Named E2B entries: the migration of a single provider, which entry
    //! a placement picks, and the `configure` refusals that come before any
    //! E2B call.

    use intent_core::remote_launch::{RemotePlacementView, REMOTE_PLACEMENT_METADATA_KEY};
    use intent_core::{AgentId, Workspace};

    use super::*;
    use crate::cloud::config::{self, ProviderConfig};

    /// A cloud agent whose placement names `entry` (none when `None`).
    async fn cloud_agent(backend: &Backend, entry: Option<&str>) -> AgentId {
        let store = backend.store();
        let now = intent_core::now_iso();
        // Already there for the second agent.
        let _ = store
            .insert_workspace(&Workspace {
                id: workspace(),
                title: "Cloud".into(),
                branch: "main".into(),
                created_at: now.clone(),
                updated_at: now.clone(),
                ..Default::default()
            })
            .await;
        let agent = AgentId::new();
        sqlx::query("INSERT INTO agent_session (id, workspace_id, name, status, provider, created_at, updated_at) VALUES (?, ?, 'cloud', 'idle', 'codex', ?, ?)")
            .bind(agent.as_str())
            .bind(workspace().as_str())
            .bind(&now)
            .bind(&now)
            .execute(store.write_pool())
            .await
            .unwrap();
        let mut placement = json!({ "target": "e2b", "checkout": "isolated" });
        if let Some(entry) = entry {
            placement["cloudMachineId"] = json!(entry);
        }
        let view = json!({
            "nodeId": "", "leaseId": "", "nodeName": "E2B", "placement": placement,
            "effectiveIsolation": "pending", "baseCommit": "",
        });
        store
            .set_agent_session_metadata_key_json(
                &workspace(),
                &agent,
                REMOTE_PLACEMENT_METADATA_KEY,
                &view.to_string(),
                &now,
            )
            .await
            .unwrap();
        agent
    }

    async fn entry_of(backend: &Backend, agent: &AgentId) -> Option<String> {
        let session = backend
            .store()
            .get_agent_session_summary(agent)
            .await
            .unwrap();
        RemotePlacementView::from_metadata(session.metadata.as_ref())
            .unwrap()
            .placement
            .cloud_machine_id
    }

    async fn save_entry(backend: &Backend, id: &str, name: &str) {
        config::save(&backend.services, id, &ProviderConfig::new(name))
            .await
            .unwrap();
    }

    fn reason(result: intent_core::Result<impl std::fmt::Debug>) -> Value {
        match result {
            Err(Error::RemoteMachine(failure)) => failure.data,
            other => panic!("expected a cloud error: {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_saved_single_provider_becomes_the_entry_e2b() {
        let backend = Backend::new().await;
        let store = backend.store();
        // As saved before entries: no name on the settings, no entry on the
        // sandbox row or the agents.
        store
            .save_cloud_machine_provider(
                "e2b",
                &json!({
                    "templateProject": "intent", "size": "4x8", "idlePauseMinutes": 15,
                    "pausedDeleteDays": 7, "configuredAt": "2026-01-01T00:00:00Z",
                })
                .to_string(),
            )
            .await
            .unwrap();
        let starter = principal(&backend, true).await;
        cloud_row(&backend, "m-1", &starter).await;
        sqlx::query(
            "UPDATE exposed_machine SET cloud_json = json_remove(cloud_json, '$.cloudMachineId')",
        )
        .execute(store.write_pool())
        .await
        .unwrap();
        let old = cloud_agent(&backend, None).await;
        let other = cloud_agent(&backend, Some("e2b-0123456789ab")).await;
        // A size check that saves the settings before the migration runs
        // (a client listing right after a restart) gives them a name; they
        // are still migrated.
        let early = config::load(&backend.services, "e2b")
            .await
            .unwrap()
            .unwrap();
        assert!(!early.migrated);
        config::save(&backend.services, "e2b", &early)
            .await
            .unwrap();

        config::migrate(&backend.services).await.unwrap();

        let entries = config::load_all(&backend.services).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0, "e2b");
        assert_eq!(entries[0].1.name, "E2B");
        assert_eq!(entries[0].1.idle_pause_minutes, 15, "settings kept");
        let raw: String = sqlx::query_scalar("SELECT cloud_json FROM exposed_machine")
            .fetch_one(store.read_pool())
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&raw).unwrap()["cloudMachineId"],
            "e2b"
        );
        assert_eq!(entry_of(&backend, &old).await.as_deref(), Some("e2b"));
        assert_eq!(
            entry_of(&backend, &other).await.as_deref(),
            Some("e2b-0123456789ab"),
            "an agent that names an entry keeps it"
        );

        // Once migrated, an agent without an entry (its entry was removed)
        // stays without one.
        let cleared = cloud_agent(&backend, None).await;
        config::migrate(&backend.services).await.unwrap();
        assert_eq!(entry_of(&backend, &cleared).await, None);
    }

    #[tokio::test]
    async fn a_placement_picks_its_entry_in_the_documented_order() {
        let backend = Backend::new().await;
        let svc = &backend.services;
        let none = config::resolve(svc, None, None, false).await;
        assert_eq!(reason(none)["reason"], "not-configured");
        let unknown = reason(config::resolve(svc, Some("e2b-ffffffffffff"), None, false).await);
        assert_eq!(unknown["reason"], "not-configured");
        assert_eq!(unknown["cloudMachineId"], "e2b-ffffffffffff");

        save_entry(&backend, "e2b-aaaaaaaaaaaa", "Alpha").await;
        let (only, _) = config::resolve(svc, None, None, false).await.unwrap();
        assert_eq!(only, "e2b-aaaaaaaaaaaa", "the only entry");

        save_entry(&backend, "e2b-bbbbbbbbbbbb", "Beta").await;
        let required = reason(config::resolve(svc, None, None, false).await);
        assert_eq!(required["reason"], "entry-required");
        assert_eq!(required["retryable"], false);
        assert_eq!(
            required["entries"],
            json!([
                { "cloudMachineId": "e2b-aaaaaaaaaaaa", "name": "Alpha", "provider": "e2b" },
                { "cloudMachineId": "e2b-bbbbbbbbbbbb", "name": "Beta", "provider": "e2b" },
            ])
        );
        let (chained, _) = config::resolve(svc, None, Some("e2b-bbbbbbbbbbbb"), false)
            .await
            .unwrap();
        assert_eq!(chained, "e2b-bbbbbbbbbbbb", "the creating chain's entry");
        let gone = reason(config::resolve(svc, None, Some("e2b-cccccccccccc"), false).await);
        assert_eq!(
            gone["reason"], "entry-required",
            "a removed chain entry is skipped"
        );

        save_entry(&backend, "e2b", "Legacy").await;
        let (legacy, _) = config::resolve(svc, None, None, false).await.unwrap();
        assert_eq!(
            legacy, "e2b",
            "an older client's placement falls back to e2b"
        );
        let (named, _) = config::resolve(svc, Some("e2b-aaaaaaaaaaaa"), Some("e2b"), false)
            .await
            .unwrap();
        assert_eq!(named, "e2b-aaaaaaaaaaaa", "a named entry wins");
    }

    /// `target: "e2b"` without `cloudMachineId` picks among the E2B entries
    /// only, with the fallback to `"e2b"`; `target: "cloud"` among every
    /// entry, with no fallback. A named entry of any provider is used for
    /// both, and the chain's entry only when it is a candidate.
    #[tokio::test]
    async fn a_cloud_placement_picks_among_every_provider() {
        let backend = Backend::new().await;
        let svc = &backend.services;
        let northflank = "northflank-aaaaaaaaaaaa";
        config::save(
            svc,
            northflank,
            &ProviderConfig::new_northflank("Nf", "proj-1"),
        )
        .await
        .unwrap();
        let only_nf = reason(config::resolve(svc, None, None, false).await);
        assert_eq!(
            only_nf["reason"], "not-configured",
            "no E2B candidate for target e2b"
        );
        let (picked, saved) = config::resolve(svc, None, None, true).await.unwrap();
        assert_eq!(picked, northflank, "the only entry of any provider");
        assert!(saved.is_northflank());
        let (named, _) = config::resolve(svc, Some(northflank), None, false)
            .await
            .unwrap();
        assert_eq!(
            named, northflank,
            "target e2b accepts a named Northflank entry"
        );

        save_entry(&backend, "e2b", "Legacy").await;
        let (legacy, _) = config::resolve(svc, None, None, false).await.unwrap();
        assert_eq!(legacy, "e2b", "target e2b sees only the E2B entry");
        let (skipped, _) = config::resolve(svc, None, Some(northflank), false)
            .await
            .unwrap();
        assert_eq!(
            skipped, "e2b",
            "a Northflank chain entry is not an E2B candidate"
        );
        let (chained, _) = config::resolve(svc, None, Some(northflank), true)
            .await
            .unwrap();
        assert_eq!(chained, northflank, "the chain's entry, of any provider");
        let required = reason(config::resolve(svc, None, None, true).await);
        assert_eq!(required["reason"], "entry-required", "no fallback to e2b");
        let mut entries = required["entries"].as_array().unwrap().clone();
        entries.sort_by_key(|entry| entry["cloudMachineId"].to_string());
        assert_eq!(
            entries,
            vec![
                json!({ "cloudMachineId": "e2b", "name": "Legacy", "provider": "e2b" }),
                json!({ "cloudMachineId": northflank, "name": "Nf", "provider": "northflank" }),
            ]
        );
    }

    /// With `target: "e2b"`, the chain walk skips an agent on a Northflank
    /// entry and keeps going up to an E2B one; with `"cloud"` it stops at
    /// the nearest entry of any provider.
    #[tokio::test]
    async fn the_chain_walk_skips_other_providers_for_target_e2b() {
        let backend = Backend::new().await;
        let svc = &backend.services;
        save_entry(&backend, "e2b-aaaaaaaaaaaa", "Alpha").await;
        let northflank = "northflank-bbbbbbbbbbbb";
        config::save(
            svc,
            northflank,
            &ProviderConfig::new_northflank("Nf", "proj-1"),
        )
        .await
        .unwrap();
        let grandparent = cloud_agent(&backend, Some("e2b-aaaaaaaaaaaa")).await;
        let parent = cloud_agent(&backend, Some(northflank)).await;
        sqlx::query("UPDATE agent_session SET parent_agent_id = ? WHERE id = ?")
            .bind(grandparent.as_str())
            .bind(parent.as_str())
            .execute(backend.store().write_pool())
            .await
            .unwrap();
        let e2b = crate::cloud::chain_entry(svc, Some(parent.clone()), false)
            .await
            .unwrap();
        assert_eq!(e2b.as_deref(), Some("e2b-aaaaaaaaaaaa"));
        let any = crate::cloud::chain_entry(svc, Some(parent), true)
            .await
            .unwrap();
        assert_eq!(any.as_deref(), Some(northflank));
    }

    /// A provider that lists `listed` and does nothing else.
    #[derive(Debug)]
    struct Listing {
        kind: &'static str,
        listed: Vec<intent_nodes::cloud::ListedInstance>,
    }

    impl intent_nodes::cloud::CloudProvider for Listing {
        fn kind(&self) -> &'static str {
            self.kind
        }
        fn create<'a>(
            &'a self,
            _: &'a intent_nodes::cloud::CreateInstance,
        ) -> intent_nodes::cloud::CloudFuture<'a, intent_nodes::cloud::CloudInstance> {
            unimplemented!()
        }
        fn connect<'a>(
            &'a self,
            _: &'a str,
            _: u32,
        ) -> intent_nodes::cloud::CloudFuture<'a, intent_nodes::cloud::Connected> {
            unimplemented!()
        }
        fn run_command<'a>(
            &'a self,
            _: &'a intent_nodes::cloud::CloudInstance,
            _: &'a intent_nodes::cloud::ProcessSpec,
        ) -> intent_nodes::cloud::CloudFuture<'a, intent_nodes::cloud::ProcessOutput> {
            unimplemented!()
        }
        fn pause<'a>(&'a self, _: &'a str) -> intent_nodes::cloud::CloudFuture<'a, ()> {
            unimplemented!()
        }
        fn keep_alive<'a>(
            &'a self,
            _: &'a str,
            _: u32,
        ) -> intent_nodes::cloud::CloudFuture<'a, ()> {
            unimplemented!()
        }
        fn delete<'a>(&'a self, _: &'a str) -> intent_nodes::cloud::CloudFuture<'a, bool> {
            unimplemented!()
        }
        fn list<'a>(
            &'a self,
            _: &'a intent_nodes::cloud::ListInstances,
        ) -> intent_nodes::cloud::CloudFuture<'a, Vec<intent_nodes::cloud::ListedInstance>>
        {
            let listed = self.listed.clone();
            Box::pin(async move { Ok(listed) })
        }
        fn check_key(&self) -> intent_nodes::cloud::CloudFuture<'_, ()> {
            unimplemented!()
        }
        fn image_ready<'a>(&'a self, _: &'a str) -> intent_nodes::cloud::CloudFuture<'a, bool> {
            unimplemented!()
        }
    }

    /// A leftover Northflank volume names no entry: it keeps every
    /// Northflank entry's key for the reaper. On E2B, a sandbox without an
    /// entry is the legacy entry's only.
    #[tokio::test]
    async fn a_leftover_without_an_entry_keeps_a_northflank_key() {
        let backend = Backend::new().await;
        let svc = &backend.services;
        let backend_id = backend.store().daemon_id().await.unwrap();
        let orphan = intent_nodes::cloud::ListedInstance {
            id: "volume:intent-0123456789ab".into(),
            state: intent_nodes::cloud::InstanceState::Paused,
            tags: std::collections::BTreeMap::from([("intentBackendId".into(), backend_id)]),
            started_at: String::new(),
        };
        let northflank = Listing {
            kind: "northflank",
            listed: vec![orphan.clone()],
        };
        assert!(
            crate::cloud::lifecycle::entry_sandboxes_left(
                svc,
                &northflank,
                "northflank-aaaaaaaaaaaa"
            )
            .await
        );
        let e2b = Listing {
            kind: "e2b",
            listed: vec![orphan],
        };
        assert!(
            !crate::cloud::lifecycle::entry_sandboxes_left(svc, &e2b, "e2b-aaaaaaaaaaaa").await
        );
        assert!(crate::cloud::lifecycle::entry_sandboxes_left(svc, &e2b, "e2b").await);
    }

    async fn configure(backend: &Backend, params: Value) -> intent_core::Result<Value> {
        let owner = backend.store().get_primary_principal().await.unwrap().id;
        with_caller(
            Caller::Wire {
                principal_id: owner,
                host_role: HostRole::Owner,
            },
            backend.services.cloud_machines("configure", params),
        )
        .await
    }

    fn invalid(result: intent_core::Result<Value>) -> String {
        match result {
            Err(Error::InvalidParams(message)) => message,
            other => panic!("expected invalid-params: {other:?}"),
        }
    }

    #[tokio::test]
    async fn configure_refuses_before_any_e2b_call() {
        let backend = Backend::new().await;
        let unknown =
            reason(configure(&backend, json!({ "cloudMachineId": "e2b-ffffffffffff" })).await);
        assert_eq!(unknown["code"], "not-found");
        invalid(configure(&backend, json!({ "provider": "aws" })).await);
        invalid(configure(&backend, json!({ "name": "  " })).await);
        invalid(configure(&backend, json!({ "name": "x".repeat(65) })).await);
        invalid(configure(&backend, json!({ "name": "A\u{7}" })).await);
        invalid(
            configure(
                &backend,
                json!({ "name": "A", "apiKey": "k", "apiKeyFrom": "e2b" }),
            )
            .await,
        );
        // Creating needs a key.
        let keyless = reason(configure(&backend, json!({ "name": "Alpha" })).await);
        assert_eq!(keyless["reason"], "not-configured");
        let legacy = reason(configure(&backend, json!({ "provider": "e2b" })).await);
        assert_eq!(legacy["reason"], "not-configured");

        save_entry(&backend, "e2b", "E2B").await;
        save_entry(&backend, "e2b-aaaaaaaaaaaa", "Alpha").await;
        let taken = invalid(configure(&backend, json!({ "name": "alpha", "apiKey": "k" })).await);
        assert!(taken.contains("already exists"), "{taken}");
        let renamed = invalid(
            configure(
                &backend,
                json!({ "cloudMachineId": "e2b", "name": "ALPHA" }),
            )
            .await,
        );
        assert!(renamed.contains("already exists"), "{renamed}");
        let own = invalid(
            configure(
                &backend,
                json!({ "cloudMachineId": "e2b", "apiKeyFrom": "e2b" }),
            )
            .await,
        );
        assert!(own.contains("another"), "{own}");
        let missing = reason(
            configure(
                &backend,
                json!({ "name": "Copy", "apiKeyFrom": "e2b-ffffffffffff" }),
            )
            .await,
        );
        assert_eq!(missing["code"], "not-found");
        let keyless_source =
            reason(configure(&backend, json!({ "name": "Copy", "apiKeyFrom": "e2b" })).await);
        assert_eq!(keyless_source["code"], "not-found", "the source has no key");

        for n in 2..16 {
            save_entry(&backend, &format!("e2b-{n:012x}"), &format!("Entry {n}")).await;
        }
        let full =
            invalid(configure(&backend, json!({ "name": "Seventeenth", "apiKey": "k" })).await);
        assert!(full.contains("16"), "{full}");
        let names: Vec<(String, ProviderConfig)> =
            config::load_all(&backend.services).await.unwrap();
        assert_eq!(names.len(), 16);
    }

    #[tokio::test]
    async fn unknown_ids_name_no_entry() {
        let backend = Backend::new().await;
        // The legacy create path: "e2b" does not exist, so apiKeyFrom "e2b"
        // names no entry.
        let missing = reason(configure(&backend, json!({ "apiKeyFrom": "e2b" })).await);
        assert_eq!(missing["code"], "not-found");
        let empty = reason(configure(&backend, json!({ "cloudMachineId": "" })).await);
        assert_eq!(empty["code"], "not-found");
        let long = invalid(configure(&backend, json!({ "cloudMachineId": "e".repeat(65) })).await);
        assert!(long.contains("64"), "{long}");
    }

    async fn remove(backend: &Backend, params: Value) -> intent_core::Result<Value> {
        let owner = backend.store().get_primary_principal().await.unwrap().id;
        with_caller(
            Caller::Wire {
                principal_id: owner,
                host_role: HostRole::Owner,
            },
            backend.services.cloud_machines("remove", params),
        )
        .await
    }

    #[tokio::test]
    async fn a_removed_entrys_key_kept_for_the_reaper_is_no_entry() {
        let backend = Backend::new().await;
        let svc = &backend.services;
        let mut retired = ProviderConfig::new("e2b");
        retired.retired_from = Some("e2b".into());
        config::save(svc, "retired-e2b-0123456789ab", &retired)
            .await
            .unwrap();
        svc.store_cloud_machine_key("retired-e2b-0123456789ab", "k")
            .await
            .unwrap();

        assert!(config::load_all(svc).await.unwrap().is_empty());
        assert!(config::load(svc, "retired-e2b-0123456789ab")
            .await
            .unwrap()
            .is_none());
        let none = config::resolve(svc, None, None, false).await;
        assert_eq!(reason(none)["reason"], "not-configured");
        assert_ne!(
            config::new_cloud_machine_id(svc, "e2b").await.unwrap(),
            "e2b",
            "a new entry does not reuse the id the reaper still holds a key for"
        );
        let noop = remove(
            &backend,
            json!({ "cloudMachineId": "retired-e2b-0123456789ab", "stopAgents": true }),
        )
        .await
        .unwrap();
        assert_eq!(noop, json!({ "ok": true, "unconfirmedStops": [] }));
        assert_eq!(
            config::load_retired(svc)
                .await
                .unwrap()
                .into_iter()
                .map(|(row, from, _)| (row, from))
                .collect::<Vec<_>>(),
            vec![("retired-e2b-0123456789ab".to_owned(), "e2b".to_owned())],
            "remove leaves the reaper's key alone"
        );
        let (active_both, retired_both) = config::load_all_and_retired(svc).await.unwrap();
        assert!(active_both.is_empty());
        assert_eq!(
            retired_both
                .into_iter()
                .map(|(row, from, _)| (row, from))
                .collect::<Vec<_>>(),
            vec![("retired-e2b-0123456789ab".to_owned(), "e2b".to_owned())],
            "combined load_all_and_retired matches load_all + load_retired"
        );
        assert!(config::saved_key(svc, "retired-e2b-0123456789ab")
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn saving_cloud_provider_signals_supervisor_wake() {
        let backend = Backend::new().await;
        let feature = backend.services.remote_feature().unwrap();
        let notified = feature.cloud.supervisor_wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        config::save(&backend.services, "e2b", &ProviderConfig::new("E2B"))
            .await
            .unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(1)),
            notified,
        )
        .await
        .expect("config::save must wake the backed-off cloud supervisor");
    }

    #[test]
    fn a_new_legacy_entry_takes_the_first_free_name() {
        let entries = vec![
            ("e2b-aaaaaaaaaaaa".to_owned(), ProviderConfig::new("e2b")),
            ("e2b-bbbbbbbbbbbb".to_owned(), ProviderConfig::new("E2B 2")),
        ];
        assert_eq!(config::free_legacy_name(&entries, "e2b"), "E2B 3");
        assert_eq!(config::free_legacy_name(&[], "e2b"), "E2B");
    }
}

/// A disk-only machine (Northflank) whose row reads `Running` but whose
/// container restarted: the resume starts its intentd, and that counts as
/// a resume, so the dial takes the quick-retry path. An intentd that was
/// already up is a plain dial.
#[tokio::test]
async fn a_restarted_disk_only_intentd_dials_as_resumed() {
    use crate::RemoteServicesExt as _;
    use intent_nodes::cloud::{
        CloudFuture, CloudInstance, Connected, CreateInstance, ListInstances, ListedInstance,
        ProcessExit, ProcessOutput, ProcessSpec,
    };

    #[derive(Debug)]
    struct DiskOnly {
        started: bool,
    }

    impl intent_nodes::cloud::CloudProvider for DiskOnly {
        fn kind(&self) -> &'static str {
            "northflank"
        }
        fn keeps_memory(&self) -> bool {
            false
        }
        fn create<'a>(&'a self, _: &'a CreateInstance) -> CloudFuture<'a, CloudInstance> {
            unimplemented!()
        }
        fn connect<'a>(&'a self, id: &'a str, _: u32) -> CloudFuture<'a, Connected> {
            Box::pin(async move {
                Ok(Connected {
                    instance: CloudInstance {
                        id: id.to_owned(),
                        image: "intent-node".into(),
                        access_token: None,
                        volume_id: None,
                    },
                    resumed: false,
                })
            })
        }
        fn run_command<'a>(
            &'a self,
            _: &'a CloudInstance,
            _: &'a ProcessSpec,
        ) -> CloudFuture<'a, ProcessOutput> {
            let stdout = if self.started {
                b"started\n".to_vec()
            } else {
                Vec::new()
            };
            Box::pin(async move {
                Ok(ProcessOutput {
                    pid: None,
                    exit: ProcessExit {
                        exit_code: 0,
                        exited: true,
                        status: "exit status 0".into(),
                        error: None,
                    },
                    stdout,
                    stderr: Vec::new(),
                    truncated: false,
                })
            })
        }
        fn pause<'a>(&'a self, _: &'a str) -> CloudFuture<'a, ()> {
            unimplemented!()
        }
        fn keep_alive<'a>(&'a self, _: &'a str, _: u32) -> CloudFuture<'a, ()> {
            unimplemented!()
        }
        fn delete<'a>(&'a self, _: &'a str) -> CloudFuture<'a, bool> {
            unimplemented!()
        }
        fn list<'a>(&'a self, _: &'a ListInstances) -> CloudFuture<'a, Vec<ListedInstance>> {
            unimplemented!()
        }
        fn check_key(&self) -> CloudFuture<'_, ()> {
            unimplemented!()
        }
        fn image_ready<'a>(&'a self, _: &'a str) -> CloudFuture<'a, bool> {
            unimplemented!()
        }
    }

    let backend = Backend::new().await;
    let starter = backend.store().get_primary_principal().await.unwrap().id;
    cloud_row(&backend, "nf-1", &starter).await;
    let row = backend
        .store()
        .get_exposed_machine("nf-1")
        .await
        .unwrap()
        .unwrap();
    let feature = backend.services.remote_feature().unwrap();
    for (started, resumed) in [(true, true), (false, false)] {
        let client = DiskOnly { started };
        let got = crate::cloud::lifecycle::resume(&backend.services, feature, &client, &row).await;
        assert!(
            matches!(got, Ok(r) if r == resumed),
            "started={started}: {:?}",
            got.map_err(|_| "refused or lost")
        );
    }
}

/// A new sandbox's first handshake can fail on a busy host although its
/// intentd is up (it just minted the backend's credential). The start dials
/// again until the sandbox answers, instead of failing the agent (and
/// deleting the sandbox) after one connect.
#[tokio::test]
async fn a_new_sandbox_s_first_bind_dials_again_until_it_answers() {
    let (mut machine, _backend, node) = exposed().await;
    machine.stop().await;
    let node: crate::Node = Arc::new(node);
    let binding = tokio::spawn({
        let node = node.clone();
        async move { crate::cloud::start::first_bind(&node, wait()).await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !binding.is_finished(),
        "an unanswered first dial is not the start's failure"
    );
    machine.restart().await;
    tokio::time::timeout(wait(), binding)
        .await
        .expect("binds once the sandbox answers")
        .unwrap()
        .expect("the first bind succeeds");
    assert!(node.current_link().is_some());
    machine.accept().await;
}

/// A sandbox that never answers fails the start once the first-bind budget
/// is spent, with the connect's `machine-unreachable`.
#[tokio::test]
async fn a_new_sandbox_that_never_answers_fails_after_the_first_bind_budget() {
    let (machine, _backend, node) = exposed().await;
    machine.stop().await;
    let node: crate::Node = Arc::new(node);
    let error = crate::cloud::start::first_bind(&node, Duration::from_millis(500))
        .await
        .expect_err("nothing answers");
    match error {
        Error::RemoteMachine(failure) => {
            assert_eq!(failure.data["code"], crate::connect::MACHINE_UNREACHABLE);
        }
        other => panic!("expected machine-unreachable, got {other:?}"),
    }
}
