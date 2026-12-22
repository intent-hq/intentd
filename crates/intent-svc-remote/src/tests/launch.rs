//! The remote-launch port against an exposed machine: admission, placing
//! an agent, its first-turn launch, the projected placement, bind-time
//! claims, git confinement and forwarded `workspace_api` calls.

use std::path::Path;
use std::process::Command;

use intent_core::placement::{AgentPlacement, PlacementUnavailableReason};
use intent_core::remote_launch::{
    EffectiveIsolation, RemoteLaunchNeeds, RemoteLaunchRequest, RemotePlacementView,
    REMOTE_PLACEMENT_METADATA_KEY,
};
use intent_core::{Error, Workspace};
use intent_git::node_git::{self, AgentRemote, GitService};
use intent_services::feature_api::feature_ports::RemoteLaunchPort;
use intent_services::feature_api::Services;
use intent_transport::node_link::NodeGitAccess;

use super::*;

mod file_pull;
mod mcp_proxies;
#[cfg(unix)]
mod submodules;

fn git(dir: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@t"])
        .args(args)
        .output()
        .unwrap();
    assert!(output.status.success(), "git {args:?}: {output:?}");
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

/// A backend with a workspace on a one-commit repository and an exposed
/// machine, connected through the feature's own connector.
struct Fixture {
    backend: Backend,
    services: Services,
    node: RemoteNode,
    repo: tempfile::TempDir,
    base: String,
}

/// The fixture, the machine's end of the link and the machine.
async fn fixture() -> (Fixture, NodeEnd, Machine) {
    let backend = Backend::new().await;
    let mut machine = backend.machine().await;
    let (fixture, link) = Fixture::start_on(backend, &mut machine).await;
    (fixture, link, machine)
}

impl Fixture {
    /// `machine` must have minted its credential for `backend`.
    async fn start_on(backend: Backend, machine: &mut Machine) -> (Self, NodeEnd) {
        let services = backend.services.clone();
        let store = services.store().clone();
        let repo = tempfile::tempdir().unwrap();
        git(repo.path(), &["init", "--quiet"]);
        std::fs::write(repo.path().join("README.md"), "base\n").unwrap();
        git(repo.path(), &["add", "README.md"]);
        git(repo.path(), &["commit", "--quiet", "-m", "base"]);
        let base = git(repo.path(), &["rev-parse", "HEAD"]);
        let now = intent_core::now_iso();
        store
            .insert_workspace(&Workspace {
                id: workspace(),
                title: "Remote".into(),
                branch: "main".into(),
                repository_path: Some(repo.path().to_string_lossy().into_owned()),
                created_at: now.clone(),
                updated_at: now,
                ..Default::default()
            })
            .await
            .unwrap();
        let node = backend.expose(machine).await;
        node.connect().await.unwrap();
        let link = machine.accept().await;
        link.replay_complete(0).await;
        let fixture = Self {
            backend,
            services,
            node,
            repo,
            base,
        };
        fixture.connected().await;
        (fixture, link)
    }

    async fn connected(&self) {
        tokio::time::timeout(wait(), async {
            while !self.node.status().connected {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the link binds");
    }

    fn port(&self) -> &dyn RemoteLaunchPort {
        self.services.feature_remote_launch_port()
    }

    /// A created agent, placed on the node with `view`.
    async fn agent(&self, view: &RemotePlacementView) -> AgentId {
        self.agent_with(view, "mock").await
    }

    /// A created agent of `provider`, placed on the node with `view`.
    async fn agent_with(&self, view: &RemotePlacementView, provider: &str) -> AgentId {
        let agent = AgentId::new();
        let now = intent_core::now_iso();
        sqlx::query("INSERT INTO agent_session (id, workspace_id, name, status, provider, created_at, updated_at) VALUES (?, ?, 'remote', 'idle', ?, ?, ?)")
            .bind(agent.as_str())
            .bind(workspace().as_str())
            .bind(provider)
            .bind(&now)
            .bind(&now)
            .execute(self.services.store().write_pool())
            .await
            .unwrap();
        self.services
            .store()
            .set_agent_session_metadata_key_json(
                &workspace(),
                &agent,
                REMOTE_PLACEMENT_METADATA_KEY,
                &serde_json::to_string(view).unwrap(),
                &now,
            )
            .await
            .unwrap();
        agent
    }

    async fn view(&self, agent: &AgentId) -> RemotePlacementView {
        let session = self
            .services
            .store()
            .get_agent_session_with_transcript(agent)
            .await
            .unwrap();
        RemotePlacementView::from_metadata(session.metadata.as_ref()).unwrap()
    }

    async fn admit(&self, placement: &str) -> intent_core::Result<RemotePlacementView> {
        let placement: AgentPlacement = serde_json::from_str(placement).unwrap();
        let needs = RemoteLaunchNeeds {
            provider: "mock".into(),
            ..RemoteLaunchNeeds::default()
        };
        self.port()
            .admit(&self.services, &workspace(), &placement, &needs)
            .await
    }

    async fn placed(&self) -> (AgentId, RemotePlacementView) {
        let view = self.admit(r#"{"target":"remote"}"#).await.unwrap();
        let agent = self.agent(&view).await;
        self.port()
            .launch(
                &self.services,
                RemoteLaunchRequest {
                    workspace_id: workspace(),
                    agent_id: agent.clone(),
                    view: view.clone(),
                },
            )
            .await
            .unwrap();
        (agent, view)
    }
}

fn unavailable(
    result: intent_core::Result<RemotePlacementView>,
) -> intent_core::placement::PlacementUnavailable {
    match result {
        Err(Error::PlacementUnavailable(failure)) => *failure,
        other => panic!("expected placement-unavailable, got {other:?}"),
    }
}

#[tokio::test]
async fn admission_matches_the_machines_platform_and_capacity() {
    let (f, _link, machine) = fixture().await;
    let id = machine.id();

    let view = f
        .admit(r#"{"target":"remote","os":"macos","arch":"aarch64"}"#)
        .await
        .unwrap();
    assert_eq!(view.node_id, id);
    assert_eq!(view.node_name, "Test machine");
    assert_eq!(view.lease_id, f.node.status().lease_id);
    assert_eq!(view.base_commit, f.base);
    assert_eq!(view.effective_isolation, EffectiveIsolation::Pending);
    assert_eq!(
        serde_json::to_value(&view.placement).unwrap(),
        json!({"target":"remote","checkout":"isolated","os":"macos","arch":"aarch64","nodeId":id})
    );

    let linux = unavailable(f.admit(r#"{"os":"linux"}"#).await);
    assert_eq!(
        linux.reason,
        PlacementUnavailableReason::UnsupportedPlatform
    );
    assert_eq!(
        linux.message(),
        "Unsupported linux; available: macos/aarch64; supported: macos/aarch64"
    );
    let elsewhere = unavailable(f.admit(r#"{"nodeId":"other-node"}"#).await);
    assert_eq!(elsewhere.reason, PlacementUnavailableReason::MachineUnknown);
    assert_eq!(
        elsewhere.message(),
        "No machine other-node is exposed to this backend"
    );

    // Both of the node's slots taken by this backend's agents (newer than
    // the machine's report): retryable no-capacity naming the limit.
    let _one = f.node.attach(&AgentId::new(), &workspace());
    let _two = f.node.attach(&AgentId::new(), &workspace());
    let full = unavailable(f.admit(r#"{"target":"remote"}"#).await);
    assert_eq!(full.reason, PlacementUnavailableReason::NoCapacity);
    assert_eq!(
        full.message(),
        "No capacity on Test machine: 2 of 2 agents running"
    );
    assert_eq!(full.data()["retryable"], true);
    assert_eq!(
        full.data()["supportedPlatforms"],
        json!([{"os":"macos","arch":"aarch64"}])
    );

    let help = f
        .port()
        .placement_help(
            &f.services,
            &intent_core::WorkspaceId::from("ws-help"),
            intent_core::machine_selection::exposed_machines_help,
        )
        .await
        .unwrap();
    assert!(help.contains("\"Test machine\""), "{help}");
    assert!(
        help.contains(&format!("nodeId `{id}`, macos/aarch64, connected")),
        "{help}"
    );
    assert!(
        help.contains("uncommitted changes are not carried"),
        "{help}"
    );
    f.node.shutdown();
}

#[tokio::test]
async fn an_unreachable_machine_admits_nothing() {
    let (f, link, machine) = fixture().await;
    machine.stop().await;
    link.link.close();
    disconnected(&f.node).await;
    let offline = unavailable(f.admit(r#"{"target":"remote"}"#).await);
    assert_eq!(
        offline.reason,
        PlacementUnavailableReason::MachineUnreachable
    );
    assert_eq!(offline.message(), "Test machine is unreachable");
    assert_eq!(offline.data()["retryable"], true);
    assert!(offline.availability.available_platforms.is_empty());
}

/// Placing an agent records it on the lease and writes its base ref; its
/// first runtime sends the launch with that commit and the repository's
/// cache key; `Started` then marks its checkout isolated.
#[tokio::test]
async fn a_placed_agent_launches_on_its_first_runtime() {
    let (f, mut link, _machine) = fixture().await;
    let (agent, view) = f.placed().await;
    let record = f
        .services
        .store()
        .get_remote_agent(&agent)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.lease_id, view.lease_id);
    let base_ref = AgentRemote::new(workspace().as_str(), agent.as_str())
        .unwrap()
        .ref_name(intent_git::hub::AgentRef::Base);
    assert_eq!(git(f.repo.path(), &["rev-parse", &base_ref]), f.base);

    let runtime = f.port().runtime(&f.services, &agent).await.unwrap();
    let launch = link
        .expect(|frame| match frame {
            LinkFrame::Launch(command) => Some(command),
            _ => None,
        })
        .await;
    assert_eq!(launch.agent_id, agent);
    assert_eq!(launch.provider, "mock");
    // No profile selected: nothing is sent and the node uses its own
    // provider login.
    assert_eq!(launch.profile_env, None);
    assert_eq!(launch.base_commit, f.base);
    assert_eq!(launch.repo_key, node_git::repo_key(f.repo.path()).unwrap());
    // The node gates the agent's workspace API with its session's
    // captured features (review of intentd#2786).
    let session = f
        .services
        .store()
        .get_agent_session_with_transcript(&agent)
        .await
        .unwrap();
    assert_eq!(
        launch.agent_features,
        crate::launch::remote_launch_agent_features(&f.services.session_agent_features(&session))
            .unwrap()
    );
    assert!(
        launch.agent_features.get("crossWorkspaceSearch").is_none(),
        "remote launch omits crossWorkspaceSearch for compatibility with older nodes: {}",
        launch.agent_features
    );
    assert!(!launch.is_sub_agent);
    // The machine builds the agent's workspace_api description for the
    // version the local path serves the session's stamp.
    assert_eq!(
        launch.harness_version.as_deref(),
        Some(
            intent_services::feature_api::harness::launch_harness_version(
                session.harness_version.as_str()
            )
        )
    );
    // Display labels for the machine's memory rows: the session's name
    // and the workspace's title at this launch.
    let title = f
        .services
        .store()
        .get_workspace(&workspace())
        .await
        .unwrap()
        .title;
    assert_eq!(
        launch.labels,
        intent_core::node_link::LaunchLabels::new(Some(&session.name), Some(&title))
    );
    assert!(launch.labels.agent_name.is_some(), "{:?}", launch.labels);
    assert!(runtime.is_alive());

    link.journal(JournalRecord {
        seq: NodeCounter(1),
        owner: agent.clone().into(),
        workspace_id: workspace(),
        turn_id: None,
        recorded_at: intent_core::now_iso(),
        body: JournalBody::Started {
            base_commit: f.base.clone(),
        },
    })
    .await;
    link.acked(1).await;
    let placed = f.view(&agent).await;
    assert_eq!(placed.effective_isolation, EffectiveIsolation::Isolated);
    assert_eq!(placed.placement_error, None);
    f.node.shutdown();
}

/// A remote agent's launch carries the provider session `_meta` a local
/// session gets, for `session/new` and `session/load`. Claude Code: its
/// instructions as the system prompt and `Task` denied on both, so its
/// runtime reports the instructions as delivered. `load` rides only after a
/// disk resume, so the frame holds one copy of the prompt. Codex: the thread
/// title on `session/new` only, and the instructions still ride the first
/// prompt. A link before nodeProtocol 21 gets none. Each launch records
/// where the instructions went, for a run reattached after a restart.
#[tokio::test]
async fn a_launch_carries_the_local_session_meta_from_protocol_21() {
    let (f, mut link, _machine) = fixture().await;
    for (provider, older) in [
        ("claude-code", false),
        ("codex", false),
        ("claude-code", true),
    ] {
        let (agent, _view) = f.placed().await;
        let store = f.services.store();
        let mut session = store
            .get_agent_session_with_transcript(&agent)
            .await
            .unwrap();
        session.provider = Some(provider.into());
        session.name = "Named agent".into();
        session.system_prompt = Some("REMOTE-INSTRUCTIONS-MARKER".into());
        store
            .update_agent_session(&workspace(), &session)
            .await
            .unwrap();
        if older {
            f.node
                .shared_ref()
                .set_protocol_for_test(intent_core::node_link::SESSION_META_PROTOCOL - 1);
        }
        let runtime = f.port().runtime(&f.services, &agent).await.unwrap();
        let launch = link
            .expect(|frame| match frame {
                LinkFrame::Launch(command) if command.agent_id == agent => Some(command),
                _ => None,
            })
            .await;
        assert_eq!(launch.provider, provider);
        assert_eq!(
            launch.load_recorded_session,
            Some(false),
            "fresh launch must explicitly request a new session ({provider} older={older})"
        );
        let recorded = store
            .get_agent_session_summary(&agent)
            .await
            .unwrap()
            .metadata
            .as_ref()
            .and_then(|m| m.get("remoteSessionPrompt").cloned());
        let expected = provider == "claude-code" && !older;
        assert_eq!(
            recorded,
            Some(serde_json::json!(if expected { "true" } else { "false" })),
            "{provider} older={older}"
        );
        if older {
            assert_eq!(launch.session_meta, None);
            assert!(!runtime.session_has_system_prompt());
            continue;
        }
        let meta = launch.session_meta.expect("session meta");
        if provider == "codex" {
            let new = meta.new.expect("new");
            assert_eq!(new["sessionTitle"], "Named agent", "{new:?}");
            assert!(!new.contains_key("systemPrompt"), "{new:?}");
            assert_eq!(meta.load, None, "a loaded Codex thread keeps its title");
            assert!(!runtime.session_has_system_prompt());
            continue;
        }
        let opened = meta.new.expect("new");
        assert_eq!(
            opened["systemPrompt"], "REMOTE-INSTRUCTIONS-MARKER",
            "{opened:?}"
        );
        assert!(
            opened["claudeCode"]["options"]["disallowedTools"]
                .as_array()
                .is_some_and(|tools| tools.iter().any(|tool| tool == "Task")),
            "{opened:?}"
        );
        assert!(!opened.contains_key("sessionTitle"), "{opened:?}");
        assert_eq!(meta.load, None, "no disk resume: no session/load");
        assert!(runtime.session_has_system_prompt());
    }
    f.node.shutdown();
}

/// A relaunch of a Claude Code agent on the same machine it already ran on
/// carries `sessionMeta.load` even without `resumedFromDisk`, so a node
/// `intentd` update can restore its recorded provider session via
/// `session/load`.
#[tokio::test]
async fn a_same_machine_relaunch_carries_session_meta_load() {
    let (f, mut link, _machine) = fixture().await;
    let (agent, _view) = f.placed().await;
    let store = f.services.store();
    let mut session = store
        .get_agent_session_with_transcript(&agent)
        .await
        .unwrap();
    session.provider = Some("claude-code".into());
    session.system_prompt = Some("RELAUNCH-META-MARKER".into());
    store
        .update_agent_session(&workspace(), &session)
        .await
        .unwrap();

    // Mark the agent as having already started on this same machine.
    let node_id = f.node.status().node_id;
    crate::view::update(store, &workspace(), &agent, |view| {
        view.launched_on = Some(node_id.clone());
    })
    .await
    .unwrap();

    let _runtime = f.port().runtime(&f.services, &agent).await.unwrap();
    let launch = link
        .expect(|frame| match frame {
            LinkFrame::Launch(command) if command.agent_id == agent => Some(command),
            _ => None,
        })
        .await;
    assert!(!launch.resumed_from_disk);
    assert_eq!(launch.load_recorded_session, Some(true));
    let meta = launch.session_meta.expect("session meta");
    let loaded = meta.load.expect("same-machine relaunch keeps meta.load");
    assert_eq!(loaded["systemPrompt"], "RELAUNCH-META-MARKER", "{loaded:?}");
    f.node.shutdown();
}

/// Head sets `loadRecordedSession` explicitly across Claude and non-Claude
/// providers for every launch lifecycle: `Some(false)` on fresh starts and
/// moves to another machine, and `Some(true)` on same-machine relaunches and
/// disk resumes — independent of whether the provider carries `sessionMeta.load`.
#[tokio::test]
async fn launch_sets_explicit_load_recorded_session_for_claude_and_non_claude() {
    let (f, mut link, _machine) = fixture().await;
    let store = f.services.store();
    let node_id = f.node.status().node_id;
    let admitted_view = f.admit(r#"{"target":"remote"}"#).await.unwrap();

    let place_agent = |provider: &str, suffix: &str| {
        let f = &f;
        let view = admitted_view.clone();
        let provider = provider.to_owned();
        let name = format!("{provider}-{suffix}");
        async move {
            let agent = f.agent_with(&view, &provider).await;
            f.port()
                .launch(
                    &f.services,
                    RemoteLaunchRequest {
                        workspace_id: workspace(),
                        agent_id: agent.clone(),
                        view,
                    },
                )
                .await
                .unwrap();
            let store = f.services.store();
            let mut session = store
                .get_agent_session_with_transcript(&agent)
                .await
                .unwrap();
            session.name = name;
            session.system_prompt = Some("EXPLICIT-RELOAD-INSTRUCTIONS".into());
            store
                .update_agent_session(&workspace(), &session)
                .await
                .unwrap();
            agent
        }
    };

    for provider in ["claude-code", "codex", "mock"] {
        // 1. Fresh start: Some(false), meta.load omitted.
        let fresh_agent = place_agent(provider, "fresh").await;

        let _rt = f.port().runtime(&f.services, &fresh_agent).await.unwrap();
        let fresh_launch = link
            .expect(|frame| match frame {
                LinkFrame::Launch(command) if command.agent_id == fresh_agent => Some(command),
                _ => None,
            })
            .await;
        assert_eq!(
            fresh_launch.load_recorded_session,
            Some(false),
            "{provider} fresh launch"
        );
        assert!(!fresh_launch.resumed_from_disk, "{provider} fresh launch");
        assert!(
            fresh_launch.new_machine.is_none(),
            "{provider} fresh launch"
        );
        assert_eq!(
            fresh_launch
                .session_meta
                .as_ref()
                .and_then(|m| m.load.as_ref()),
            None,
            "{provider} fresh launch omits meta.load"
        );

        // 2. Same-machine relaunch: Some(true), resumed_from_disk = false.
        let relaunch_agent = place_agent(provider, "relaunch").await;
        crate::view::update(store, &workspace(), &relaunch_agent, |view| {
            view.launched_on = Some(node_id.clone());
        })
        .await
        .unwrap();

        let _rt = f
            .port()
            .runtime(&f.services, &relaunch_agent)
            .await
            .unwrap();
        let same_machine = link
            .expect(|frame| match frame {
                LinkFrame::Launch(command) if command.agent_id == relaunch_agent => Some(command),
                _ => None,
            })
            .await;
        assert_eq!(
            same_machine.load_recorded_session,
            Some(true),
            "{provider} same-machine relaunch"
        );
        assert!(
            !same_machine.resumed_from_disk,
            "{provider} same-machine relaunch"
        );
        assert!(
            same_machine.new_machine.is_none(),
            "{provider} same-machine relaunch"
        );
        assert_eq!(
            same_machine
                .session_meta
                .as_ref()
                .and_then(|m| m.load.as_ref())
                .is_some(),
            provider == "claude-code",
            "{provider} same-machine meta.load"
        );

        // 3. Disk resume: Some(true), resumed_from_disk = true.
        let disk_agent = place_agent(provider, "disk").await;
        crate::view::update(store, &workspace(), &disk_agent, |view| {
            view.launched_on = Some(node_id.clone());
        })
        .await
        .unwrap();
        f.services
            .remote_feature()
            .unwrap()
            .cloud
            .mark_disk_resumed(disk_agent.as_str());

        let _rt = f.port().runtime(&f.services, &disk_agent).await.unwrap();
        let disk_launch = link
            .expect(|frame| match frame {
                LinkFrame::Launch(command) if command.agent_id == disk_agent => Some(command),
                _ => None,
            })
            .await;
        assert_eq!(
            disk_launch.load_recorded_session,
            Some(true),
            "{provider} disk resume"
        );
        assert!(disk_launch.resumed_from_disk, "{provider} disk resume");
        assert!(disk_launch.new_machine.is_none(), "{provider} disk resume");
        assert_eq!(
            disk_launch
                .session_meta
                .as_ref()
                .and_then(|m| m.load.as_ref())
                .is_some(),
            provider == "claude-code",
            "{provider} disk resume meta.load"
        );

        // 4. Move to a new machine: Some(false), new_machine = Some(...), meta.load omitted.
        let moved_agent = place_agent(provider, "moved").await;
        crate::view::update(store, &workspace(), &moved_agent, |view| {
            view.launched_on = Some("other-machine-id".into());
        })
        .await
        .unwrap();

        let _rt = f.port().runtime(&f.services, &moved_agent).await.unwrap();
        let moved_launch = link
            .expect(|frame| match frame {
                LinkFrame::Launch(command) if command.agent_id == moved_agent => Some(command),
                _ => None,
            })
            .await;
        assert_eq!(
            moved_launch.load_recorded_session,
            Some(false),
            "{provider} new-machine launch"
        );
        assert!(!moved_launch.resumed_from_disk, "{provider} new-machine");
        assert!(moved_launch.new_machine.is_some(), "{provider} new-machine");
        assert_eq!(
            moved_launch
                .session_meta
                .as_ref()
                .and_then(|m| m.load.as_ref()),
            None,
            "{provider} new-machine omits meta.load"
        );
    }

    f.node.shutdown();
}

/// A same-machine quota failover opens a fresh provider session on the backup
/// instead of reloading the exhausted account's recorded session: head sets
/// `loadRecordedSession: false` and omits `sessionMeta.load` on the backup
/// launch even though `view.launched_on` names the same machine.
#[tokio::test]
async fn same_machine_quota_failover_disables_load_recorded_session() {
    use intent_services::feature_api::agent_manager::{AgentManager, BusEventSink, TurnOptions};

    let (f, mut link, _machine) = fixture().await;
    let manager = Arc::new(AgentManager::new(
        f.services.clone(),
        Arc::new(BusEventSink::new(f.backend.bus.clone())),
        4,
    ));
    f.services.attach_agent_manager(&manager);

    let created = intent_core::caller::with_caller(
        intent_core::caller::Caller::Daemon,
        f.services.provider_profiles_create(json!({
            "baseProviderId": "claude-code",
            "name": "Backup",
            "backup": true,
            "env": [
                { "key": "ANTHROPIC_API_KEY", "kind": "set", "value": "sk-backup-remote" },
            ],
        })),
    )
    .await
    .expect("create backup profile");
    let backup_ref = created["profile"]["providerRef"]
        .as_str()
        .unwrap()
        .to_owned();

    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let agent = f.agent_with(&view, "claude-code").await;
    f.port()
        .launch(
            &f.services,
            RemoteLaunchRequest {
                workspace_id: workspace(),
                agent_id: agent.clone(),
                view,
            },
        )
        .await
        .unwrap();
    let store = f.services.store();
    let mut session = store
        .get_agent_session_with_transcript(&agent)
        .await
        .unwrap();
    session.system_prompt = Some("FAILOVER-FRESH-SESSION-MARKER".into());
    store
        .update_agent_session(&workspace(), &session)
        .await
        .unwrap();

    let mut sub = f
        .backend
        .bus
        .subscribe(intent_services::events::SubscriptionFilter::default());

    manager
        .send_message(
            agent.clone(),
            workspace(),
            "hello remote failover".into(),
            None,
            TurnOptions::default(),
        )
        .await
        .unwrap();

    // 1. Primary launch on this machine -> mark Started so `view.launched_on`
    //    records this node_id, then reject the first turn with the text-only
    //    Fable limit error.
    let first_launch = link
        .expect(|frame| match frame {
            LinkFrame::Launch(command) if command.agent_id == agent => Some(command),
            _ => None,
        })
        .await;
    assert_eq!(first_launch.load_recorded_session, Some(false));
    link.journal(JournalRecord {
        seq: NodeCounter(1),
        owner: agent.clone().into(),
        workspace_id: workspace(),
        turn_id: None,
        recorded_at: intent_core::now_iso(),
        body: JournalBody::Started {
            base_commit: f.base.clone(),
        },
    })
    .await;
    let first_turn = link
        .expect(|frame| match frame {
            LinkFrame::Prompt {
                agent_id, turn_id, ..
            } if agent_id == agent => Some(turn_id),
            _ => None,
        })
        .await;
    let fable_error = "node-turn-failed: JSON-RPC error -32603: Internal error: You've reached \
        your Fable limit. Switch to another model, or manage usage credits at \
        https://claude.ai/settings/usage?from=cc_cli_limit_message, to continue.";
    link.journal(turn_ended(2, &agent, &first_turn, Some(fable_error)))
        .await;

    // 2. Failover tears down the primary run and relaunches on the SAME
    //    machine under the backup profile.
    let stop_id = link.stop_for(&agent).await;
    link.journal(exited(3, &agent)).await;
    link.ack_stop(stop_id, &agent, StopOutcome::Stopped).await;

    let backup_launch = link
        .expect(|frame| match frame {
            LinkFrame::Launch(command) if command.agent_id == agent => Some(command),
            _ => None,
        })
        .await;
    assert_eq!(
        f.view(&agent).await.launched_on.as_deref(),
        Some(f.node.status().node_id.as_str()),
        "the agent is relaunching on the same machine"
    );
    assert_eq!(
        backup_launch.load_recorded_session,
        Some(false),
        "remote quota failover must not reload the previous account's recorded session"
    );
    assert_eq!(
        backup_launch
            .session_meta
            .as_ref()
            .and_then(|m| m.load.as_ref()),
        None,
        "remote quota failover must omit session_meta.load"
    );
    assert_eq!(
        backup_launch
            .profile_env
            .as_ref()
            .map(|p| p.0["providerRef"].as_str()),
        Some(Some(backup_ref.as_str())),
        "backup launch must carry the backup profile"
    );

    // 3. Complete the backup turn cleanly so the worker shuts down cleanly.
    link.journal(JournalRecord {
        seq: NodeCounter(4),
        owner: agent.clone().into(),
        workspace_id: workspace(),
        turn_id: None,
        recorded_at: intent_core::now_iso(),
        body: JournalBody::Started {
            base_commit: f.base.clone(),
        },
    })
    .await;
    let backup_turn = link
        .expect(|frame| match frame {
            LinkFrame::Prompt {
                agent_id, turn_id, ..
            } if agent_id == agent => Some(turn_id),
            _ => None,
        })
        .await;
    link.journal(note(5, &agent, "answered on backup")).await;
    link.journal(turn_ended(6, &agent, &backup_turn, None))
        .await;
    tokio::time::timeout(wait(), async {
        loop {
            let events = sub.recv().await.expect("subscription open");
            if events.iter().any(|event| {
                event.event_type == intent_core::events::AGENT_IDLE
                    && event.data["agentId"] == agent.as_str()
            }) {
                break;
            }
        }
    })
    .await
    .expect("backup turn settles");

    f.node.shutdown();
}

/// The placement change `Started` records is announced as `agent:updated`,
/// so the agent channel pushes the agent's list row with `isolated`
/// instead of leaving it at `pending` until the agent is opened (remote
/// agents showed "Provisioning" on the list indefinitely in
/// cloudlands-fe v2.268.0).
#[tokio::test]
async fn the_isolation_change_is_announced_to_the_agent_list() {
    let (f, mut link, _machine) = fixture().await;
    let (agent, _view) = f.placed().await;
    let _runtime = f.port().runtime(&f.services, &agent).await.unwrap();
    link.expect(|frame| match frame {
        LinkFrame::Launch(command) => Some(command),
        _ => None,
    })
    .await;
    let mut sub = f
        .backend
        .bus
        .subscribe(intent_services::feature_api::SubscriptionFilter {
            event_types: vec![intent_core::events::AGENT_UPDATED.to_owned()],
            ..Default::default()
        });

    link.journal(JournalRecord {
        seq: NodeCounter(1),
        owner: agent.clone().into(),
        workspace_id: workspace(),
        turn_id: None,
        recorded_at: intent_core::now_iso(),
        body: JournalBody::Started {
            base_commit: f.base.clone(),
        },
    })
    .await;
    link.acked(1).await;
    let announced = tokio::time::timeout(wait(), async {
        loop {
            let events = sub.recv().await.expect("subscription open");
            if let Some(event) = events
                .into_iter()
                .find(|e| e.session_id.as_deref() == Some(agent.as_str()))
            {
                return event;
            }
        }
    })
    .await
    .expect("agent:updated arrives for the placed agent");
    assert_eq!(announced.workspace_id, workspace());
    assert_eq!(announced.data["agentId"], agent.as_str());
    assert_eq!(
        f.view(&agent).await.effective_isolation,
        EffectiveIsolation::Isolated
    );
    f.node.shutdown();
}

/// An agent of a saved provider profile starts on the node with the
/// profile's environment: the base provider id, and the overlay with
/// account directories as typed (the node expands `~`).
#[tokio::test]
async fn a_profile_agent_launches_with_the_profiles_environment() {
    use intent_core::WorkspaceApi as _;
    let (f, mut link, _machine) = fixture().await;
    let created = intent_core::caller::with_caller(
        intent_core::caller::Caller::Daemon,
        f.services.provider_profiles_create(json!({
            "baseProviderId": "codex",
            "name": "Work",
            "env": [
                { "key": "CODEX_ACCESS_TOKEN", "kind": "set", "value": "canary-head-secret" },
                { "key": "OPENAI_BASE_URL", "kind": "unset" },
            ],
        })),
    )
    .await
    .expect("create profile");
    let reference = created["profile"]["providerRef"].as_str().unwrap();
    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let agent = f.agent_with(&view, reference).await;
    f.port()
        .launch(
            &f.services,
            RemoteLaunchRequest {
                workspace_id: workspace(),
                agent_id: agent.clone(),
                view,
            },
        )
        .await
        .unwrap();
    let runtime = f.port().runtime(&f.services, &agent).await.unwrap();
    let launch = link
        .expect(|frame| match frame {
            LinkFrame::Launch(command) => Some(command),
            _ => None,
        })
        .await;
    assert_eq!(launch.provider, "codex");
    let wire = launch.profile_env.expect("the profile's overlay").0;
    assert_eq!(wire["providerRef"], reference);
    assert_eq!(
        wire["env"],
        json!([
            { "key": "CODEX_ACCESS_TOKEN", "value": "canary-head-secret" },
            { "key": "OPENAI_BASE_URL", "value": null },
        ])
    );
    assert!(runtime.is_alive());
    f.node.shutdown();
}

/// A profile unmarked for remote machines after placement fails the next
/// start: its settings are not sent, and the node never runs it on its own
/// login.
#[tokio::test]
async fn a_profile_unmarked_after_placement_fails_the_start() {
    let (f, mut link, _machine) = fixture().await;
    let created = intent_core::caller::with_caller(
        intent_core::caller::Caller::Daemon,
        f.services.provider_profiles_create(json!({
            "baseProviderId": "codex",
            "name": "Work",
            "env": [{ "key": "CODEX_ACCESS_TOKEN", "kind": "set", "value": "canary-head-secret" }],
        })),
    )
    .await
    .expect("create profile");
    let reference = created["profile"]["providerRef"].as_str().unwrap();
    let id = created["profile"]["id"].as_str().unwrap().to_owned();
    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let agent = f.agent_with(&view, reference).await;
    intent_core::caller::with_caller(
        intent_core::caller::Caller::Daemon,
        f.services
            .provider_profiles_update(id, json!({ "remoteCompatible": false })),
    )
    .await
    .expect("unmark");
    f.port()
        .launch(
            &f.services,
            RemoteLaunchRequest {
                workspace_id: workspace(),
                agent_id: agent.clone(),
                view,
            },
        )
        .await
        .unwrap();
    let Err(error) = f.port().runtime(&f.services, &agent).await else {
        panic!("an unmarked profile must fail the start");
    };
    assert!(
        matches!(&error, Error::ProviderProfile(failure)
            if failure.data["code"] == "profile-not-remote-compatible"
                && failure.data["reason"] == "not-marked"),
        "{error:?}"
    );
    assert!(
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(200)),
            link.expect(|frame| match frame {
                LinkFrame::Launch(command) => Some(command),
                _ => None,
            })
        )
        .await
        .is_err(),
        "no launch is sent for an unmarked profile"
    );
    f.node.shutdown();
}

/// A selected profile that no longer resolves fails the start: nothing
/// is sent, so the node never runs it on its own login.
#[tokio::test]
async fn an_unresolved_profile_fails_the_start_without_launching() {
    let (f, mut link, _machine) = fixture().await;
    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let agent = f.agent_with(&view, "codex@gone").await;
    f.port()
        .launch(
            &f.services,
            RemoteLaunchRequest {
                workspace_id: workspace(),
                agent_id: agent.clone(),
                view,
            },
        )
        .await
        .unwrap();
    let Err(error) = f.port().runtime(&f.services, &agent).await else {
        panic!("an unresolved profile must fail the start");
    };
    assert!(
        matches!(&error, Error::ProviderProfile(failure)
            if failure.data["code"] == "provider-profile-replacement-required"),
        "{error:?}"
    );
    assert!(
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(200)),
            link.expect(|frame| match frame {
                LinkFrame::Launch(command) => Some(command),
                _ => None,
            })
        )
        .await
        .is_err(),
        "no launch is sent for an unresolved profile"
    );
    f.node.shutdown();
}

#[tokio::test]
async fn a_start_failure_is_the_agents_placement_error() {
    let (f, mut link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let runtime = f.port().runtime(&f.services, &agent).await.unwrap();
    link.journal(JournalRecord {
        seq: NodeCounter(1),
        owner: agent.clone().into(),
        workspace_id: workspace(),
        turn_id: None,
        recorded_at: intent_core::now_iso(),
        body: JournalBody::Exited {
            exit_code: None,
            error: Some("node-provider-unavailable: provider \"mock\" is not configured on this node (configured: codex)".into()),
            failure: None,
        },
    })
    .await;
    link.acked(1).await;
    let view = f.view(&agent).await;
    assert_eq!(view.effective_isolation, EffectiveIsolation::Pending);
    let error = view.placement_error.unwrap();
    assert_eq!(error.code, "node-provider-unavailable");
    assert!(
        error.detail.contains("not configured on this node"),
        "{}",
        error.detail
    );
    assert!(!runtime.is_alive());
    f.node.shutdown();
}

#[tokio::test]
async fn relaunching_after_a_start_failure_clears_the_placement_error() {
    let (f, mut link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let first = f.port().runtime(&f.services, &agent).await.unwrap();
    link.expect(|frame| match frame {
        LinkFrame::Launch(command) => Some(command),
        _ => None,
    })
    .await;
    link.journal(JournalRecord {
        seq: NodeCounter(1),
        owner: agent.clone().into(),
        workspace_id: workspace(),
        turn_id: None,
        recorded_at: intent_core::now_iso(),
        body: JournalBody::Exited {
            exit_code: None,
            error: Some("node-agent-start-failed: request `initialize` timed out".into()),
            failure: None,
        },
    })
    .await;
    link.acked(1).await;
    assert!(f.view(&agent).await.placement_error.is_some());
    assert!(!first.is_alive());

    let mut sub = f
        .backend
        .bus
        .subscribe(intent_services::feature_api::SubscriptionFilter {
            event_types: vec![intent_core::events::AGENT_UPDATED.to_owned()],
            ..Default::default()
        });

    let _second = f.port().runtime(&f.services, &agent).await.unwrap();
    link.expect(|frame| match frame {
        LinkFrame::Launch(command) => Some(command),
        _ => None,
    })
    .await;

    // Cleared as soon as the fresh launch starts, before Started arrives.
    assert_eq!(f.view(&agent).await.placement_error, None);
    let announced = tokio::time::timeout(wait(), async {
        loop {
            let events = sub.recv().await.expect("subscription open");
            if let Some(event) = events
                .into_iter()
                .find(|e| e.session_id.as_deref() == Some(agent.as_str()))
            {
                return event;
            }
        }
    })
    .await
    .expect("agent:updated announces the cleared placement error");
    assert_eq!(announced.data["agentId"], agent.as_str());

    // A failure on the new launch still records its own placement error.
    link.journal(JournalRecord {
        seq: NodeCounter(2),
        owner: agent.clone().into(),
        workspace_id: workspace(),
        turn_id: None,
        recorded_at: intent_core::now_iso(),
        body: JournalBody::Exited {
            exit_code: None,
            error: Some("node-agent-start-failed: second attempt timed out".into()),
            failure: None,
        },
    })
    .await;
    link.acked(2).await;
    let second_error = f
        .view(&agent)
        .await
        .placement_error
        .expect("new error recorded");
    assert_eq!(second_error.code, "node-agent-start-failed");
    assert!(second_error.detail.contains("second attempt timed out"));
    f.node.shutdown();
}

#[tokio::test]
async fn an_agent_never_placed_has_no_remote_runtime() {
    let (f, _link, _machine) = fixture().await;
    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let unplaced = f.agent(&view).await;
    let result = f.port().runtime(&f.services, &unplaced).await;
    assert!(
        matches!(&result, Err(Error::InvalidParams(m)) if m.starts_with("node-agent-unplaced")),
        "{:?}",
        result.err()
    );
    f.node.shutdown();
}

/// At bind, an agent the node runs that head has no record of is
/// stopped; one head placed keeps running, and its output reaches the
/// runtime head later takes for it, with no second launch.
#[tokio::test]
async fn binding_stops_unclaimed_agents_and_keeps_claimed_ones() {
    let (f, link, mut machine) = fixture().await;
    let (claimed, _) = f.placed().await;
    let config = f.node.status();
    let feature = f.services.remote_feature().unwrap();
    feature.take_node(&machine.id()).unwrap().shutdown();
    drop(link);

    // A backend restart: a new connector on the same store binds on its
    // own, since an agent is recorded on its lease, and claims it.
    let stray = AgentId::new();
    *machine.host.running.lock().unwrap() = vec![claimed.clone(), stray.clone()];
    let node = f.backend.node(&machine.id()).await;
    assert_eq!(node.status().lease_id, config.lease_id);
    let mut link = machine.accept().await;
    let stopped = link
        .expect(|frame| match frame {
            LinkFrame::Stop { agent_id, .. } => Some(agent_id),
            _ => None,
        })
        .await;
    assert_eq!(stopped, stray);
    link.replay_complete(0).await;
    link.journal(note(1, &claimed, "still working")).await;
    link.acked(1).await;
    let runtime = f.port().runtime(&f.services, &claimed).await.unwrap();
    let notes = runtime.notifications();
    let received = tokio::time::timeout(wait(), async { notes.lock().await.recv().await })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        received.params["update"]["content"]["text"],
        "still working"
    );
    node.shutdown();
}

/// Head serves an agent's refs only on the current binding and only for
/// an agent recorded on that binding's lease.
#[tokio::test]
async fn git_sessions_are_confined_to_the_leases_agents() {
    let (f, link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let unplaced = f.agent(&view).await;
    let access = crate::git::HeadGitAccess::new(f.node.shared());
    let binding = link.hello.binding.clone();
    let remote = |agent: &AgentId| AgentRemote::new(workspace().as_str(), agent.as_str()).unwrap();

    let path = access
        .repository(&binding, &remote(&agent), GitService::UploadPack)
        .await
        .unwrap();
    assert_eq!(path, f.repo.path());
    assert!(matches!(
        access
            .repository(&binding, &remote(&unplaced), GitService::UploadPack)
            .await,
        Err(Error::Forbidden(_))
    ));
    let other_workspace = AgentRemote::new("ws-other", agent.as_str()).unwrap();
    assert!(matches!(
        access
            .repository(&binding, &other_workspace, GitService::UploadPack)
            .await,
        Err(Error::Forbidden(_))
    ));
    let mut stale = binding.clone();
    stale.generation = NodeCounter(binding.generation.0 - 1);
    assert!(access
        .repository(&stale, &remote(&agent), GitService::UploadPack)
        .await
        .is_err());
    let _ = GitService::UploadPack;
    f.node.shutdown();
}

/// A final stop admits the agent's last push. Below nodeProtocol 9 the
/// machine may acknowledge before pushing, so the push stays admitted for
/// the grace after the ack, then is refused.
#[tokio::test]
async fn a_final_push_is_admitted_through_the_grace_after_a_below_9_ack() {
    let (f, mut link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let access = crate::git::HeadGitAccess::new(f.node.shared());
    let binding = link.hello.binding.clone();
    let remote = AgentRemote::new(workspace().as_str(), agent.as_str()).unwrap();
    f.node
        .shared_ref()
        .set_protocol_for_test(intent_core::node_link::FINAL_STOP_PROTOCOL - 1);
    let stop_id = f
        .node
        .final_stop(
            &agent,
            intent_core::remote_launch::FinalStopReason::AgentDeleted,
        )
        .await;
    assert_eq!(link.stop_for(&agent).await, stop_id);
    link.ack_stop(stop_id, &agent, StopOutcome::Stopped).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        access
            .repository(&binding, &remote, GitService::ReceivePack)
            .await
            .unwrap(),
        f.repo.path(),
        "a push inside the grace is admitted"
    );
    tokio::time::timeout(wait(), async {
        while f
            .backend
            .store()
            .get_final_stop(&agent)
            .await
            .unwrap()
            .is_some()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the grace ends");
    assert!(
        matches!(
            access
                .repository(&binding, &remote, GitService::ReceivePack)
                .await,
            Err(Error::Forbidden(_))
        ),
        "a push after the grace is refused"
    );
    f.node.shutdown();
}

/// A final-stop record admits receive-pack only, never upload-pack; when
/// the workspace's repository is gone the push is unavailable, not denied.
#[tokio::test]
async fn a_final_stop_admits_only_the_push_and_reports_a_missing_repository() {
    let (f, mut link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let access = crate::git::HeadGitAccess::new(f.node.shared());
    let binding = link.hello.binding.clone();
    let remote = AgentRemote::new(workspace().as_str(), agent.as_str()).unwrap();
    let stop_id = f
        .node
        .final_stop(
            &agent,
            intent_core::remote_launch::FinalStopReason::AgentDeleted,
        )
        .await;
    assert_eq!(link.stop_for(&agent).await, stop_id);
    assert_eq!(
        access
            .repository(&binding, &remote, GitService::ReceivePack)
            .await
            .unwrap(),
        f.repo.path()
    );
    assert!(matches!(
        access
            .repository(&binding, &remote, GitService::UploadPack)
            .await,
        Err(Error::Forbidden(_))
    ));
    sqlx::query(
        "UPDATE remote_final_stop SET repo_path = '/nonexistent/intent-repo' WHERE agent_id = ?",
    )
    .bind(agent.as_str())
    .execute(f.backend.store().write_pool())
    .await
    .unwrap();
    match access
        .repository(&binding, &remote, GitService::ReceivePack)
        .await
    {
        Err(Error::Internal(message)) => assert!(
            message.starts_with(intent_transport::node_link::git_codes::UNAVAILABLE),
            "{message}"
        ),
        other => panic!("expected node-git-unavailable, got {other:?}"),
    }
    f.node.shutdown();
}

/// Forward one `workspace_api` frame for `agent` over the node's link.
async fn forward(link: &NodeEnd, agent: &AgentId, method: &str, args: Value) -> LinkOutcome {
    link.link
        .call(
            agent.clone(),
            intent_core::remote_launch::workspace_api::CALL_METHOD,
            json!({ "method": method, "args": args }),
            wait(),
        )
        .await
        .unwrap()
}

fn refused(outcome: LinkOutcome) -> intent_core::node_link::LinkRpcError {
    match outcome {
        LinkOutcome::Err(error) => error,
        LinkOutcome::Ok(value) => panic!("expected a refusal, got {value}"),
    }
}

/// A placed agent's forwarded frame runs on head as that agent, in its
/// workspace.
#[tokio::test]
async fn a_lease_agents_forwarded_call_runs_on_head_as_the_agent() {
    let (f, link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let created = match forward(
        &link,
        &agent,
        "note.create",
        json!({ "title": "From the node", "content": "remote body" }),
    )
    .await
    {
        LinkOutcome::Ok(value) => value,
        LinkOutcome::Err(error) => panic!("forwarded call failed: {error:?}"),
    };
    let notes = f.services.store().list_notes(&workspace()).await.unwrap();
    let note = notes
        .iter()
        .find(|note| note.title == "From the node")
        .unwrap_or_else(|| panic!("note created on head: {created}"));
    assert_eq!(created["id"], json!(note.id.as_str()), "{created}");
    f.node.shutdown();
}

/// Head refuses what the node must not get: an agent not on the lease,
/// a frame head does not forward (even if the node sends it), a
/// malformed call and an unknown link method.
#[tokio::test]
async fn forwarded_calls_are_confined_to_the_leases_agents_and_the_allowlist() {
    let (f, link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let unplaced = f.agent(&view).await;

    let other = refused(forward(&link, &unplaced, "note.list", json!({})).await);
    assert!(other.message.starts_with("node-agent-denied"), "{other:?}");
    let unknown = refused(forward(&link, &AgentId::new(), "note.list", json!({})).await);
    assert!(
        unknown.message.starts_with("node-agent-denied"),
        "{unknown:?}"
    );

    // `script.*` is forwarded by a protocol-8 machine, but this backend
    // does not run machine runs yet, so it refuses them too.
    for method in [
        "script.list",
        "script.start",
        "file.read",
        "secret.provide",
        "workspace.info",
    ] {
        let error = refused(forward(&link, &agent, method, json!({})).await);
        assert!(
            error.message.starts_with("remote-agent-unsupported"),
            "{method}: {error:?}"
        );
    }
    let malformed = refused(
        link.link
            .call(
                agent.clone(),
                intent_core::remote_launch::workspace_api::CALL_METHOD,
                json!({ "args": {} }),
                wait(),
            )
            .await
            .unwrap(),
    );
    assert_eq!(malformed.code, -32602, "{malformed:?}");
    let method = refused(
        link.link
            .call(agent.clone(), "note.list", json!({}), wait())
            .await
            .unwrap(),
    );
    assert_eq!(method.code, -32601, "{method:?}");
    assert!(f
        .services
        .store()
        .list_notes(&workspace())
        .await
        .unwrap()
        .is_empty());
    f.node.shutdown();
}

/// A request that arrived on a replaced binding is refused.
#[tokio::test]
async fn a_forwarded_call_on_a_replaced_binding_is_refused() {
    let (f, link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let calls = crate::rpc::HeadCalls::new(f.services.clone());
    let shared = f.node.shared();
    let current = link.hello.binding.clone();
    let mut stale = current.clone();
    stale.generation = NodeCounter(current.generation.0 - 1);
    let request = intent_core::node_link::LinkRequest {
        request_id: uuid::Uuid::new_v4(),
        agent_id: agent.clone(),
        method: intent_core::remote_launch::workspace_api::CALL_METHOD.into(),
        params: json!({ "method": "note.list", "args": {} }),
        timeout_ms: 5_000,
    };
    for current in [Some(&current), None] {
        let error = refused(
            calls
                .outcome(shared.as_ref(), current, &stale, &request)
                .await,
        );
        assert!(error.message.starts_with("node-link-stale"), "{error:?}");
    }
    let fresh = calls
        .outcome(shared.as_ref(), Some(&current), &current, &request)
        .await;
    assert!(matches!(fresh, LinkOutcome::Ok(_)), "{fresh:?}");
    f.node.shutdown();
}

/// Review of intentd#2786: the node reads the workspace's auto-commit
/// policy before an agent-initiated commit; head answers it only for a
/// lease agent, from the workspace's own setting.
#[tokio::test]
async fn the_commit_policy_is_the_workspaces_and_only_for_lease_agents() {
    use intent_core::remote_launch::workspace_api::COMMIT_POLICY_METHOD;
    let (f, link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    for enabled in [false, true] {
        f.services
            .store()
            .set_workspace_auto_commit(&workspace(), enabled)
            .await
            .unwrap();
        match forward(&link, &agent, COMMIT_POLICY_METHOD, Value::Null).await {
            LinkOutcome::Ok(value) => assert_eq!(value, json!({ "autoCommit": enabled })),
            LinkOutcome::Err(error) => panic!("policy read failed: {error:?}"),
        }
    }
    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let unplaced = f.agent(&view).await;
    let denied = refused(forward(&link, &unplaced, COMMIT_POLICY_METHOD, Value::Null).await);
    assert!(
        denied.message.starts_with("node-agent-denied"),
        "{denied:?}"
    );
    f.node.shutdown();
}

/// intent-hq/intent#8593: a lease agent sets its workspace's title and
/// status message on head, as itself.
#[tokio::test]
async fn a_lease_agent_sets_the_workspace_title_and_status() {
    let (f, link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let store = f.services.store();
    sqlx::query("UPDATE workspace SET title = '' WHERE id = ?")
        .bind(workspace().as_str())
        .execute(f.backend.store().write_pool())
        .await
        .unwrap();

    let set = answered(
        forward(
            &link,
            &agent,
            "workspace.setTitle",
            json!({ "title": "Remote naming" }),
        )
        .await,
    );
    assert_eq!(set["title"], json!("Remote naming"), "{set}");
    let status = answered(
        forward(
            &link,
            &agent,
            "workspace.setStatusMessage",
            json!({ "statusMessage": "Working remotely." }),
        )
        .await,
    );
    assert_eq!(
        status["statusMessage"],
        json!("Working remotely."),
        "{status}"
    );
    let row = store.get_workspace(&workspace()).await.unwrap();
    assert_eq!(row.title, "Remote naming");
    assert_eq!(row.status_message.as_deref(), Some("Working remotely."));

    sqlx::query("UPDATE workspace SET status_image_asset_id = 'asset-1' WHERE id = ?")
        .bind(workspace().as_str())
        .execute(f.backend.store().write_pool())
        .await
        .unwrap();
    let cleared = answered(
        forward(
            &link,
            &agent,
            "workspace.setStatusImage",
            json!({ "image": null }),
        )
        .await,
    );
    assert_eq!(cleared["statusImageAssetId"], Value::Null, "{cleared}");
    let row = store.get_workspace(&workspace()).await.unwrap();
    assert_eq!(row.status_image_asset_id, None);

    let skipped = answered(
        forward(
            &link,
            &agent,
            "workspace.setTitle",
            json!({ "title": "Second title" }),
        )
        .await,
    );
    assert_eq!(skipped["skipped"], json!(true), "{skipped}");
    let details = answered(forward(&link, &agent, "workspace.details", json!({})).await);
    assert_eq!(details["title"], json!("Remote naming"), "{details}");
    // An explicit user request reaches head and replaces the title.
    let renamed = answered(
        forward(
            &link,
            &agent,
            "workspace.setTitle",
            json!({ "title": "Asked for", "userRequested": true }),
        )
        .await,
    );
    assert_eq!(renamed.get("skipped"), None, "{renamed}");
    assert_eq!(renamed["title"], json!("Asked for"), "{renamed}");
    f.node.shutdown();
}

/// intent-hq/intent#8593: `setAgentName` renames the calling agent only;
/// an `agentId` in its args names nobody else.
#[tokio::test]
async fn a_lease_agent_renames_itself_and_no_other_agent() {
    let (f, link, _machine) = fixture().await;
    let (agent, view) = f.placed().await;
    let other = f.agent(&view).await;
    let store = f.services.store();

    answered(
        forward(
            &link,
            &agent,
            "workspace.setAgentName",
            json!({ "name": "Remote namer", "agentId": other.as_str() }),
        )
        .await,
    );
    let renamed = store
        .get_agent_session_without_messages(&agent)
        .await
        .unwrap();
    assert_eq!(renamed.name, "Remote namer");
    let untouched = store
        .get_agent_session_without_messages(&other)
        .await
        .unwrap();
    assert_eq!(untouched.name, "remote");
    f.node.shutdown();
}

/// intent-hq/intent#8593: a lease agent proposes a sibling workspace on
/// head; the answer carries the proposal card, which the machine publishes
/// back as one batch for the agent's transcript. A remote sub-agent may not
/// propose, as locally.
#[tokio::test]
async fn a_lease_agent_proposes_a_sibling_workspace() {
    use intent_core::remote_launch::workspace_api::ATTACHMENTS_METHOD;
    let (f, link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let params = json!({ "title": "Follow-up", "initialPrompt": "Do the follow-up." });

    let proposed =
        answered(forward(&link, &agent, "workspace.proposeSibling", params.clone()).await);
    assert!(
        proposed["proposalId"]
            .as_str()
            .is_some_and(|id| id.starts_with("workspace-create-")),
        "{proposed}"
    );
    let card = proposed["__mcpContentItems"]
        .as_array()
        .and_then(|items| {
            items.iter().find_map(|item| {
                (item["type"] == "resource")
                    .then(|| item["resource"]["text"].as_str())
                    .flatten()
            })
        })
        .map_or_else(
            || panic!("a proposal resource: {proposed}"),
            |text| serde_json::from_str::<Value>(text).unwrap(),
        );
    assert_eq!(card["kind"], json!("workspace-create"), "{card}");
    assert!(
        card.get(intent_core::turn_attachments::ATTACHMENT_ID_KEY)
            .is_none(),
        "the machine stamps and publishes cards, not head: {card}"
    );
    assert_eq!(
        card["payload"]["params"]["title"],
        json!("Follow-up"),
        "{card}"
    );

    // The machine publishes the call's cards as one batch: a nonce in the
    // tool output claims them all, for this agent only.
    let first = intent_core::new_attachment_id();
    let second = intent_core::new_attachment_id();
    let attachment = |id: &str| json!({ "id": id, "mimeType": "application/vnd.intent.proposal+json", "uri": "intent-proposal://x", "name": "Card", "text": "{}" });
    let published = answered(
        forward(
            &link,
            &agent,
            ATTACHMENTS_METHOD,
            json!({ "attachments": [attachment(&first), attachment(&second)] }),
        )
        .await,
    );
    assert_eq!(published, json!({}));
    let registry = f.services.turn_attachments();
    let claimed = registry.claim_at_tool_result(
        &agent,
        Some(&json!([{ "type": "text", "text": first }])),
        "workspace_api",
        None,
    );
    let ids: Vec<&str> = claimed.iter().map(|card| card.id.as_str()).collect();
    assert_eq!(ids, [first.as_str(), second.as_str()]);
    for (args, wanted) in [
        (
            json!({ "attachments": [attachment("")] }),
            "not an attachment id",
        ),
        (
            json!({ "attachments": [attachment("tar-1")] }),
            "not an attachment id",
        ),
        (
            json!({ "attachments": vec![attachment(&first); 33] }),
            "at most 32",
        ),
        (json!({}), "needs an `attachments` array"),
    ] {
        let error = refused(forward(&link, &agent, ATTACHMENTS_METHOD, args).await);
        assert!(error.message.contains(wanted), "{error:?}");
    }
    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let unplaced = f.agent(&view).await;
    let denied = refused(
        forward(
            &link,
            &unplaced,
            ATTACHMENTS_METHOD,
            json!({ "attachments": [attachment(&first)] }),
        )
        .await,
    );
    assert!(
        denied.message.starts_with("node-agent-denied"),
        "{denied:?}"
    );
    assert_eq!(
        registry.pending_count_by_mime(&unplaced, "application/vnd.intent.proposal+json"),
        0
    );

    sqlx::query("UPDATE agent_session SET parent_agent_id = ? WHERE id = ?")
        .bind(AgentId::new().as_str())
        .bind(agent.as_str())
        .execute(f.backend.store().write_pool())
        .await
        .unwrap();
    let error = refused(forward(&link, &agent, "workspace.proposeSibling", params).await);
    assert!(error.message.contains("proposeSibling"), "{error:?}");
    f.node.shutdown();
}

/// intent-hq/intent#8593: the setters stay confined to the lease's agents
/// and to the four setters; a refused one changes nothing.
#[tokio::test]
async fn workspace_setters_are_refused_off_the_lease() {
    let (f, link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let unplaced = f.agent(&view).await;
    let title = |title: &str| json!({ "title": title });

    let denied = refused(forward(&link, &unplaced, "workspace.setTitle", title("Nope")).await);
    assert!(
        denied.message.starts_with("node-agent-denied"),
        "{denied:?}"
    );
    let renamed = refused(
        forward(
            &link,
            &unplaced,
            "workspace.setAgentName",
            json!({ "name": "Nope" }),
        )
        .await,
    );
    assert!(
        renamed.message.starts_with("node-agent-denied"),
        "{renamed:?}"
    );
    let proposed = refused(
        forward(
            &link,
            &unplaced,
            "workspace.proposeSibling",
            json!({ "title": "Nope", "initialPrompt": "Nope" }),
        )
        .await,
    );
    assert!(
        proposed.message.starts_with("node-agent-denied"),
        "{proposed:?}"
    );
    for method in ["app.agents.list", "git.registerRoot", "workspace.bogus"] {
        let error = refused(forward(&link, &agent, method, json!({})).await);
        assert!(
            error.message.starts_with("remote-agent-unsupported"),
            "{method}: {error:?}"
        );
    }

    let row = f
        .services
        .store()
        .get_workspace(&workspace())
        .await
        .unwrap();
    assert_eq!(row.title, "Remote");
    assert_eq!(row.status_message, None);
    let name = f
        .services
        .store()
        .get_agent_session_without_messages(&agent)
        .await
        .unwrap()
        .name;
    assert_eq!(name, "remote");
    f.node.shutdown();
}

/// Remote parity S2: the backend-data calls run on head as the lease agent,
/// with a local agent's checks and results; none is refused by the routing
/// table, and an agent off the lease still gets nothing.
#[tokio::test]
async fn a_lease_agents_backend_data_calls_run_on_head() {
    let (f, link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let note = answered(
        forward(
            &link,
            &agent,
            "note.create",
            json!({ "title": "Primitives", "content": "body" }),
        )
        .await,
    );
    let note_id = note["id"].as_str().unwrap().to_owned();
    let cli = answered(
        forward(
            &link,
            &agent,
            "primitive.addCli",
            json!({ "noteId": note_id, "command": "make check", "description": "Gate" }),
        )
        .await,
    );
    assert_eq!(cli["ok"], json!(true), "{cli}");
    let siblings = answered(forward(&link, &agent, "crossWorkspace.listSiblings", json!({})).await);
    assert!(siblings.is_array(), "{siblings}");
    let roots = answered(forward(&link, &agent, "git.listRoots", json!({})).await);
    assert!(roots.is_array(), "{roots}");

    // These reach head's own bindings: whatever they answer is a local
    // agent's answer, never the routing table's refusal.
    for (method, args) in [
        ("terminal.list", json!({})),
        ("terminal.readOutput", json!({ "terminalId": "t-none" })),
        ("discussion.conversations", json!({})),
        ("workspace.context", json!({})),
        ("workspace.referenceDocs", json!({})),
        ("workspace.timeline", json!({})),
        ("workspace.emitNotification", json!({})),
        ("workspace.applyProposal", json!({ "proposalId": "p-none" })),
    ] {
        if let LinkOutcome::Err(error) = forward(&link, &agent, method, args).await {
            assert!(
                !error.message.starts_with("remote-agent-unsupported")
                    && !error.message.starts_with("node-agent-denied"),
                "{method}: {error:?}"
            );
        }
    }
    let applied = refused(
        forward(
            &link,
            &agent,
            "workspace.applyProposal",
            json!({ "proposalId": "p-none" }),
        )
        .await,
    );
    assert!(applied.message.contains("userRequested"), "{applied:?}");

    let archived = answered(forward(&link, &agent, "workspace.archive", json!({})).await);
    assert_eq!(archived["ok"], json!(true), "{archived}");
    let unarchived = answered(forward(&link, &agent, "workspace.unarchive", json!({})).await);
    assert_eq!(unarchived["ok"], json!(true), "{unarchived}");

    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let unplaced = f.agent(&view).await;
    for method in ["primitive.addCli", "git.listRoots", "workspace.archive"] {
        let denied = refused(forward(&link, &unplaced, method, json!({})).await);
        assert!(
            denied.message.starts_with("node-agent-denied"),
            "{method}: {denied:?}"
        );
    }
    f.node.shutdown();
}

/// Remote parity S3: hooks, structured questions, the browser and the
/// desktop run on head as the lease agent. A question is registered for the
/// agent's turn on head, so it drains onto that turn's message there.
#[tokio::test]
async fn a_lease_agents_hooks_questions_and_client_calls_run_on_head() {
    let (f, link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let asked = answered(
        forward(
            &link,
            &agent,
            "app.question.ask",
            json!({ "question": {
                "header": "Pick",
                "question": "Which one?",
                "options": [{ "label": "Left" }, { "label": "Right" }],
            } }),
        )
        .await,
    );
    assert_eq!(asked["ok"], json!(true), "{asked}");
    let drained = f.services.turn_attachments().finish_turn(&agent);
    assert_eq!(drained.len(), 1, "{drained:?}");
    assert_eq!(drained[0].id, asked["attachmentId"].as_str().unwrap());
    assert_eq!(drained[0].mime_type, "application/vnd.intent.question+json");
    let docs = answered(
        forward(
            &link,
            &agent,
            "browser.docs",
            json!({ "topic": "overview" }),
        )
        .await,
    );
    assert!(docs.as_str().is_some_and(|text| !text.is_empty()), "{docs}");

    // These reach head's own bindings: whatever they answer is a local
    // agent's answer, never the routing table's refusal.
    for (method, args) in [
        ("hook.list", json!({})),
        ("hook.cancel", json!({ "hookId": "h-none" })),
        ("browser.listTabs", json!({})),
        ("desktop.listDisplay", json!({})),
    ] {
        if let LinkOutcome::Err(error) = forward(&link, &agent, method, args).await {
            assert!(
                !error.message.starts_with("remote-agent-unsupported")
                    && !error.message.starts_with("node-agent-denied"),
                "{method}: {error:?}"
            );
        }
    }

    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let unplaced = f.agent(&view).await;
    for method in [
        "hook.list",
        "app.question.ask",
        "browser.docs",
        "desktop.listDisplay",
    ] {
        let denied = refused(forward(&link, &unplaced, method, json!({})).await);
        assert!(
            denied.message.starts_with("node-agent-denied"),
            "{method}: {denied:?}"
        );
    }
    let other_app = refused(forward(&link, &agent, "app.agents.list", json!({})).await);
    assert!(
        other_app.message.starts_with("remote-agent-unsupported"),
        "{other_app:?}"
    );
    f.node.shutdown();
}

/// Remote parity G1: the machine asks head for the machine-placement text a
/// local agent sees; head answers it only for a lease agent.
#[tokio::test]
async fn head_answers_placement_help_for_lease_agents() {
    use intent_core::remote_launch::workspace_api::PLACEMENT_HELP_METHOD;
    let (f, link, machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let expected = f
        .port()
        .placement_help(
            &f.services,
            &intent_core::WorkspaceId::from("ws-help"),
            intent_core::machine_selection::exposed_machines_help,
        )
        .await
        .unwrap();
    let answer = answered(forward(&link, &agent, PLACEMENT_HELP_METHOD, Value::Null).await);
    assert_eq!(answer, json!({ "help": expected }));
    assert!(
        answer["help"]
            .as_str()
            .unwrap()
            .contains(&format!("nodeId `{}`", machine.id())),
        "{answer}"
    );
    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let unplaced = f.agent(&view).await;
    let denied = refused(forward(&link, &unplaced, PLACEMENT_HELP_METHOD, Value::Null).await);
    assert!(
        denied.message.starts_with("node-agent-denied"),
        "{denied:?}"
    );
    f.node.shutdown();
}

/// Remote parity S6: the machine fetches an attachment's bytes for
/// `ws.file.getAttachment` with the internal `file.attachmentData` frame.
/// Head answers only for a lease agent, only for an attachment of that
/// agent's workspace, only when the bytes fit the link, and never for an
/// attachment over the 200 MiB `ws.file.getAttachment` cap.
#[tokio::test]
async fn head_serves_attachment_bytes_to_lease_agents_of_the_workspace() {
    use base64::Engine as _;
    use intent_core::remote_launch::workspace_api::{
        ATTACHMENT_DATA_METHOD, MAX_LINK_ATTACHMENT_BYTES, MAX_LINK_ATTACHMENT_CHUNK_BYTES,
    };
    use sha2::Digest as _;
    let (f, link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let store = f.services.store();
    let root = std::path::PathBuf::from(intent_services::feature_api::file_ops::workspace_root(
        &store.get_workspace(&workspace()).await.unwrap(),
    ));
    std::fs::create_dir_all(root.join(".intent/attachments")).unwrap();
    let record = |id: &str, workspace_id: WorkspaceId, name: &str, size: usize| {
        std::fs::write(
            root.join(".intent/attachments").join(name),
            vec![b'x'; size],
        )
        .unwrap();
        intent_store::AttachmentRecord {
            id: id.into(),
            workspace_id,
            file_name: name.into(),
            mime_type: Some("text/plain".into()),
            size: i64::try_from(size).unwrap(),
            uploaded_at: "2026-11-05T00:00:00Z".into(),
            stored_path: format!(".intent/attachments/{name}"),
            object_key: None,
            sha256: None,
        }
    };
    let now = intent_core::now_iso();
    store
        .insert_workspace(&Workspace {
            id: WorkspaceId::from("ws-other"),
            title: "Other".into(),
            branch: "main".into(),
            created_at: now.clone(),
            updated_at: now,
            ..Default::default()
        })
        .await
        .unwrap();
    for record in [
        record("att-1", workspace(), "notes.txt", 5),
        record("att-other", WorkspaceId::from("ws-other"), "other.txt", 1),
        record(
            "att-big",
            workspace(),
            "big.bin",
            usize::try_from(MAX_LINK_ATTACHMENT_BYTES).unwrap() + 1,
        ),
        record("att-gone", workspace(), "gone.txt", 1),
    ] {
        store.insert_attachment(&record).await.unwrap();
    }
    std::fs::remove_file(root.join(".intent/attachments/gone.txt")).unwrap();
    let cap = intent_services::feature_api::file_ops::ATTACHMENT_COPY_MAX_BYTES;
    let huge = record("att-huge", workspace(), "huge.bin", 0);
    std::fs::File::options()
        .write(true)
        .open(root.join(".intent/attachments/huge.bin"))
        .unwrap()
        .set_len(cap + 1)
        .unwrap();
    store.insert_attachment(&huge).await.unwrap();
    for args in [
        json!({ "attachmentId": "att-huge" }),
        json!({ "attachmentId": "att-huge", "offset": 0, "length": MAX_LINK_ATTACHMENT_CHUNK_BYTES }),
    ] {
        let over = refused(forward(&link, &agent, ATTACHMENT_DATA_METHOD, args.clone()).await);
        assert_eq!(over.code, -32602, "{args}: {over:?}");
        assert_eq!(
            over.message,
            format!("attachment-exceeds-cap: {} bytes; limit 209715200", cap + 1),
            "{args}"
        );
    }

    let answer = answered(
        forward(
            &link,
            &agent,
            ATTACHMENT_DATA_METHOD,
            json!({ "attachmentId": "att-1" }),
        )
        .await,
    );
    assert_eq!(
        answer,
        json!({
            "fileName": "notes.txt",
            "mimeType": "text/plain",
            "size": 5,
            "uploadedAt": "2026-11-05T00:00:00Z",
            "data": base64::engine::general_purpose::STANDARD.encode(b"xxxxx"),
        })
    );
    for (id, expected) in [
        ("att-other", "unknown attachment id: att-other"),
        ("att-missing", "unknown attachment id: att-missing"),
        ("att-big", "attachment-too-large-for-link"),
        ("att-gone", "Continue without this file"),
    ] {
        let error = refused(
            forward(
                &link,
                &agent,
                ATTACHMENT_DATA_METHOD,
                json!({ "attachmentId": id }),
            )
            .await,
        );
        assert!(error.message.contains(expected), "{id}: {error:?}");
    }
    let malformed = refused(forward(&link, &agent, ATTACHMENT_DATA_METHOD, json!({})).await);
    assert_eq!(malformed.code, -32602, "{malformed:?}");

    // In pieces: a range of a file of any size, the whole file's sha256 on
    // the first piece, each piece at most one chunk.
    let big = usize::try_from(MAX_LINK_ATTACHMENT_BYTES).unwrap() + 1;
    let chunk = usize::try_from(MAX_LINK_ATTACHMENT_CHUNK_BYTES).unwrap();
    let piece = |offset: usize, length: usize| json!({ "attachmentId": "att-big", "offset": offset, "length": length });
    let first = answered(forward(&link, &agent, ATTACHMENT_DATA_METHOD, piece(0, chunk)).await);
    let bytes = |answer: &Value| {
        base64::engine::general_purpose::STANDARD
            .decode(answer["data"].as_str().unwrap())
            .unwrap()
    };
    assert_eq!(bytes(&first), vec![b'x'; chunk]);
    assert_eq!(first["offset"], 0, "{}", first["offset"]);
    assert_eq!(first["size"], big);
    assert_eq!(first["fileName"], "big.bin");
    assert_eq!(
        first["sha256"],
        sha2::Sha256::digest(vec![b'x'; big])
            .iter()
            .fold(String::new(), |mut hex, byte| {
                let _ = std::fmt::Write::write_fmt(&mut hex, format_args!("{byte:02x}"));
                hex
            }),
    );
    let rest = answered(
        forward(
            &link,
            &agent,
            ATTACHMENT_DATA_METHOD,
            piece(chunk, 4 * chunk),
        )
        .await,
    );
    assert_eq!(
        bytes(&rest),
        vec![b'x'; big - chunk],
        "clamped to the file's end"
    );
    assert_eq!(rest["offset"], chunk);
    assert!(rest.get("sha256").is_none(), "{}", rest["size"]);
    for args in [
        piece(big + 1, chunk),
        piece(0, 0),
        json!({ "attachmentId": "att-big", "offset": "0", "length": chunk }),
        json!({ "attachmentId": "att-big", "offset": 0 }),
    ] {
        let bad = refused(forward(&link, &agent, ATTACHMENT_DATA_METHOD, args.clone()).await);
        assert_eq!(bad.code, -32602, "{args}: {bad:?}");
    }

    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let unplaced = f.agent(&view).await;
    let denied = refused(
        forward(
            &link,
            &unplaced,
            ATTACHMENT_DATA_METHOD,
            json!({ "attachmentId": "att-1" }),
        )
        .await,
    );
    assert!(
        denied.message.starts_with("node-agent-denied"),
        "{denied:?}"
    );
    f.node.shutdown();
}

/// A TCP proxy on `ip`:`port` to 127.0.0.1:`port` that reports each
/// accepted connection and holds it until `release` fires.
#[cfg(target_os = "linux")]
async fn held_proxy(
    ip: [u8; 4],
    port: u16,
) -> (
    tokio::sync::mpsc::UnboundedReceiver<()>,
    tokio::sync::watch::Sender<bool>,
) {
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::from(ip), port))
        .await
        .unwrap();
    let (accepted_tx, accepted) = tokio::sync::mpsc::unbounded_channel();
    let (release, released) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        while let Ok((mut inbound, _)) = listener.accept().await {
            let _ = accepted_tx.send(());
            let mut released = released.clone();
            tokio::spawn(async move {
                let _ = released.wait_for(|go| *go).await;
                let Ok(mut outbound) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await
                else {
                    return;
                };
                let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
            });
        }
    });
    (accepted, release)
}

/// Review of intentd#2872: a credential replacement whose probe is slow
/// must not let an agent start under the old credential meanwhile, only to
/// abandon it when the replacement lands. The start waits for the
/// replacement and is then refused, since its lease is gone.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_start_during_a_credential_replacement_waits_and_is_refused() {
    // The proxy holds the probe's dial on purpose, so one connect attempt
    // must outlast the hold plus a slow runner's handshake.
    let mut tuning = super::tuning();
    tuning.connect.attempt = wait();
    let backend = Backend::with_tuning(tuning).await;
    let mut machine = backend.machine().await;
    let (f, _link) = Fixture::start_on(backend, &mut machine).await;
    let view = f.admit(r#"{"target":"remote"}"#).await.unwrap();
    let agent = f.agent(&view).await;
    f.port()
        .launch(
            &f.services,
            RemoteLaunchRequest {
                workspace_id: workspace(),
                agent_id: agent.clone(),
                view: view.clone(),
            },
        )
        .await
        .unwrap();

    let (mut accepted, release) = held_proxy([127, 0, 0, 2], machine.port).await;
    let token = "b".repeat(64);
    let credential = Machine::mint(machine.services.store(), &f.backend.id().await, &token).await;
    let mut params = machine.add_params();
    params["credentialId"] = json!(credential.id);
    params["token"] = json!(token);
    params["hosts"] = json!(["127.0.0.2"]);
    let services = f.services.clone();
    let add = tokio::spawn(async move {
        with_caller(Caller::Daemon, services.remote_machines("add", params)).await
    });
    // The replacement is past its in-use check and probing.
    tokio::time::timeout(wait(), accepted.recv())
        .await
        .expect("the probe dials the proxy");

    let services = f.services.clone();
    let start_agent = agent.clone();
    let start = tokio::spawn(async move {
        services
            .feature_remote_launch_port()
            .runtime(&services, &start_agent)
            .await
            .map(|_| ())
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    release.send_replace(true);

    let added = tokio::time::timeout(wait(), add).await.unwrap().unwrap();
    let started = tokio::time::timeout(wait(), start).await.unwrap().unwrap();
    let added = added.expect("the replacement lands");
    assert_eq!(added["replacedCredentialId"], json!(machine.credential.id));
    let error = started.expect_err("the start under the old lease is refused");
    assert!(
        error.to_string().contains("node-agent-unplaced"),
        "{error:?}"
    );
}

/// The connected-machine count is the exposed machines holding a live link
/// now: one while the link is bound, none once the machine closes it.
#[tokio::test]
async fn connected_machines_count_live_links() {
    let (fixture, link, _machine) = fixture().await;
    let feature = fixture.services.remote_feature().unwrap();
    assert_eq!(feature.connected_machines(), 1);
    link.link.close();
    disconnected(&fixture.node).await;
    assert_eq!(feature.connected_machines(), 0);
}

/// A forwarded call's value, or a panic with its refusal.
fn answered(outcome: LinkOutcome) -> Value {
    match outcome {
        LinkOutcome::Ok(value) => value,
        LinkOutcome::Err(error) => panic!("forwarded call failed: {error:?}"),
    }
}

/// A sub-agent `create` frame with the mock provider the machine offers.
fn child(extra: Value) -> Value {
    let mut args = json!({
        "name": "child",
        "message": "hello",
        "provider": "mock",
        "model": "mock-model",
    });
    if let (Some(args), Value::Object(extra)) = (args.as_object_mut(), extra) {
        args.extend(extra);
    }
    args
}

/// The remote placement of `agent`, if it has one.
async fn placement_of(f: &Fixture, agent: &str) -> Option<RemotePlacementView> {
    let session = f
        .services
        .store()
        .get_agent_session_with_transcript(&AgentId::from(agent))
        .await
        .unwrap();
    RemotePlacementView::from_metadata(session.metadata.as_ref())
}

/// A remote agent's sub-agent with no placement runs on the same machine,
/// launched like an explicit placement, as the parent's child.
#[tokio::test]
async fn a_remote_agents_sub_agent_defaults_to_its_machine() {
    let (f, link, machine) = fixture().await;
    let (parent, _) = f.placed().await;
    let created = answered(forward(&link, &parent, "agent.create", child(json!({}))).await);
    let id = created["agentId"].as_str().unwrap();
    let view = placement_of(&f, id).await.expect("the child is placed");
    assert_eq!(view.node_id, machine.id());
    assert_eq!(view.placement_error, None);
    assert_eq!(created["nodeId"], json!(machine.id()), "{created}");
    assert!(
        created["notice"]
            .as_str()
            .is_some_and(|n| n.contains("Test machine")),
        "{created}"
    );
    let session = f
        .services
        .store()
        .get_agent_session_with_transcript(&AgentId::from(id))
        .await
        .unwrap();
    assert_eq!(session.parent_agent_id, Some(parent.clone()));

    // agent.delegate inherits the machine the same way.
    let delegated = answered(
        forward(
            &link,
            &parent,
            "agent.delegate",
            json!({ "taskText": "do it", "provider": "mock", "model": "mock-model" }),
        )
        .await,
    );
    let id = delegated["agentId"].as_str().unwrap();
    assert_eq!(
        placement_of(&f, id).await.expect("placed").node_id,
        machine.id()
    );
    f.node.shutdown();
}

/// A remote agent's open sub-agent prefers the parent's machine; when that
/// machine refuses it (here: both of its slots in use), the backend walks
/// the ordered list instead of failing, and "This computer" takes it.
#[tokio::test]
async fn an_inherited_placement_falls_back_to_the_list() {
    let (f, link, _machine) = fixture().await;
    let (parent, _) = f.placed().await;
    // A link older than `pushWip` is not asked for the parent's work, which
    // nothing on this test link would answer.
    f.node
        .shared_ref()
        .set_protocol_for_test(intent_core::node_link::SHARED_CHECKOUT_PROTOCOL - 1);
    let _one = f.node.attach(&AgentId::new(), &workspace());
    let _two = f.node.attach(&AgentId::new(), &workspace());
    let created = answered(forward(&link, &parent, "agent.create", child(json!({}))).await);
    let id = created["agentId"].as_str().unwrap();
    assert!(
        placement_of(&f, id).await.is_none(),
        "the full machine was passed over: {created}"
    );
    assert!(created.get("nodeId").is_none(), "{created}");
    f.node.shutdown();
}

/// `placement: { target: "local" }` runs a remote agent's sub-agent on the
/// backend; with isolation it may combine on delegate, while isolation on
/// an inherited placement is refused. A link older than `pushWip` is not
/// asked to push; a parent with no saved work gets the notice naming where
/// its work will be.
#[tokio::test]
async fn target_local_runs_a_remote_agents_sub_agent_on_the_backend() {
    let (f, link, _machine) = fixture().await;
    let (parent, _) = f.placed().await;
    f.node
        .shared_ref()
        .set_protocol_for_test(intent_core::node_link::SHARED_CHECKOUT_PROTOCOL - 1);
    let created = answered(
        forward(
            &link,
            &parent,
            "agent.create",
            child(json!({ "placement": { "target": "local" } })),
        )
        .await,
    );
    let id = created["agentId"].as_str().unwrap();
    assert!(placement_of(&f, id).await.is_none(), "{created}");
    assert!(created.get("nodeId").is_none(), "{created}");
    let notice = created["notice"].as_str().unwrap_or_default();
    assert!(
        notice.contains("has saved no work yet")
            && notice.contains(&format!("agents/{parent}/head")),
        "{created}"
    );

    let mixed = refused(
        forward(
            &link,
            &parent,
            "agent.create",
            child(json!({ "placement": { "target": "local", "os": "macos" } })),
        )
        .await,
    );
    assert!(
        mixed.message.contains(
            "placement.target \"local\" runs the agent on the backend; omit os, arch, nodeId, checkout and exclusive"
        ),
        "{mixed:?}"
    );

    let isolated = refused(
        forward(
            &link,
            &parent,
            "agent.delegate",
            json!({ "taskText": "do it", "provider": "mock", "isolation": "shared" }),
        )
        .await,
    );
    assert!(
        isolated.message.contains(
            "agent.delegate: a remote agent's sub-agents run on its machine, so isolation does not apply"
        ),
        "{isolated:?}"
    );
    let batch = refused(
        forward(
            &link,
            &parent,
            "agent.delegate",
            json!({ "tasks": ["note-1"], "isolation": "shared" }),
        )
        .await,
    );
    assert!(
        batch.message.contains("so isolation does not apply"),
        "{batch:?}"
    );
    f.node.shutdown();
}

/// Creates by the user and by a local agent are unchanged: no placement
/// means the backend.
#[tokio::test]
async fn user_and_local_agent_creates_stay_on_the_backend() {
    let (f, _link, _machine) = fixture().await;
    let local = AgentId::new();
    let now = intent_core::now_iso();
    sqlx::query("INSERT INTO agent_session (id, workspace_id, name, status, provider, created_at, updated_at) VALUES (?, ?, 'local', 'idle', 'mock', ?, ?)")
        .bind(local.as_str())
        .bind(workspace().as_str())
        .bind(&now)
        .bind(&now)
        .execute(f.services.store().write_pool())
        .await
        .unwrap();
    let session = f
        .services
        .store()
        .get_agent_session_with_transcript(&local)
        .await
        .unwrap();
    let host = intent_acp::make_workspace_host_for_bridge(
        std::sync::Arc::new(f.services.clone()),
        workspace(),
        local.clone(),
        None,
        f.services.session_agent_features(&session),
        false,
        wait(),
    );
    let created = host(json!({ "method": "agent.create", "args": child(json!({})) }))
        .await
        .expect("a local agent's create");
    let id = created["agentId"].as_str().unwrap();
    assert!(placement_of(&f, id).await.is_none(), "{created}");

    let created = with_caller(
        Caller::Daemon,
        f.services.agent_create(
            workspace(),
            Some("user".into()),
            Some("mock-model".into()),
            None,
            None,
            None,
            intent_core::AgentCreateExtra {
                provider: Some("mock".into()),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("a user's create");
    let id = created["agent"]["id"].as_str().unwrap();
    assert!(placement_of(&f, id).await.is_none(), "{created}");
    f.node.shutdown();
}

/// A remote agent reads its workspace's details through head;
/// `workspace.info` (answered on the machine) is refused on head.
#[tokio::test]
async fn a_remote_agent_reads_workspace_details_but_not_heads_workspace_info() {
    let (f, link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let details = answered(forward(&link, &agent, "workspace.details", json!({})).await);
    assert_eq!(details["id"], json!(workspace().as_str()), "{details}");
    assert_eq!(details["title"], json!("Remote"), "{details}");
    // `workspace.info` names the agent's checkout, so it runs on the machine
    // and head never answers it.
    let error = refused(forward(&link, &agent, "workspace.info", json!({})).await);
    assert!(
        error.message.starts_with("remote-agent-unsupported"),
        "{error:?}"
    );
    let workspace = f
        .services
        .store()
        .get_workspace(&workspace())
        .await
        .unwrap();
    assert_eq!(workspace.title, "Remote");
    f.node.shutdown();
}

/// A not-started task note in the fixture's workspace.
async fn seed_task(f: &Fixture, title: &str) -> String {
    intent_core::caller::with_caller(
        intent_core::caller::Caller::Daemon,
        seed_task_as_daemon(f, title),
    )
    .await
}

async fn seed_task_as_daemon(f: &Fixture, title: &str) -> String {
    use intent_core::WorkspaceApi as _;
    let note = f
        .services
        .create_note(
            workspace(),
            intent_core::NoteCreate {
                title: title.into(),
                content: Some(format!("{title} body")),
                tags: None,
                parent_id: None,
            },
            None,
            None,
        )
        .await
        .unwrap()
        .note;
    f.services
        .mark_as_task(
            workspace(),
            note.id.clone(),
            "not_started".into(),
            vec![],
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    note.id.0
}

/// The batch row for `task` in an `agent.delegate` `tasks` response.
fn batch_row<'a>(response: &'a Value, task: &str) -> &'a Value {
    response["tasks"]
        .as_array()
        .and_then(|rows| rows.iter().find(|row| row["taskNoteId"] == json!(task)))
        .unwrap_or_else(|| panic!("row for {task} in {response}"))
}

/// A remote agent's batch delegate starts its children on its machine even
/// when the provider is not available on the backend ("mock" is not
/// runnable here, only on the machine).
#[tokio::test]
async fn a_remote_agents_batch_delegate_needs_the_provider_only_on_its_machine() {
    let (f, link, machine) = fixture().await;
    let (parent, _) = f.placed().await;
    let first = seed_task(&f, "First").await;
    let second = seed_task(&f, "Second").await;
    let response = answered(
        forward(
            &link,
            &parent,
            "agent.delegate",
            json!({ "tasks": [first, second], "provider": "mock", "model": "mock-model" }),
        )
        .await,
    );
    for task in [&first, &second] {
        let row = batch_row(&response, task);
        assert_eq!(row["disposition"], "started", "{response}");
        let id = row["agentId"].as_str().unwrap();
        assert_eq!(
            placement_of(&f, id).await.expect("placed").node_id,
            machine.id()
        );
    }
    f.node.shutdown();
}

/// One batch child the machine refuses fails in its own row; another
/// eligible task still starts on the machine.
#[tokio::test]
async fn a_batch_child_the_machine_refuses_does_not_stop_the_others() {
    let (f, link, machine) = fixture().await;
    let (parent, _) = f.placed().await;
    let refused_task = seed_task(&f, "Refused").await;
    let eligible = seed_task(&f, "Eligible").await;
    let response = answered(
        forward(
            &link,
            &parent,
            "agent.delegate",
            json!({
                "tasks": [
                    {
                        "taskNoteId": refused_task,
                        "model": "no-such-model",
                        "placement": { "target": "remote", "nodeId": machine.id() },
                    },
                    eligible,
                ],
                "provider": "mock",
                "model": "mock-model",
            }),
        )
        .await,
    );
    let row = batch_row(&response, &refused_task);
    assert_eq!(row["disposition"], "error", "{response}");
    assert!(
        row["reason"].as_str().is_some_and(
            |reason| reason.contains("model-unavailable") || reason.contains("isn't available")
        ),
        "{response}"
    );
    let row = batch_row(&response, &eligible);
    assert_eq!(row["disposition"], "started", "{response}");
    let id = row["agentId"].as_str().unwrap();
    assert_eq!(
        placement_of(&f, id).await.expect("placed").node_id,
        machine.id()
    );
    f.node.shutdown();
}

/// Drain the workspace's `agents` for a purge, on a task, so the test can
/// play the machine meanwhile.
fn spawn_purge_drain(
    f: &Fixture,
    agents: Vec<AgentId>,
) -> tokio::task::JoinHandle<intent_core::Result<intent_core::remote_launch::RemoteDrain>> {
    let services = f.services.clone();
    tokio::spawn(async move {
        services
            .feature_remote_launch_port()
            .drain_for_purge(&services, &workspace(), &agents)
            .await
    })
}

/// Before a standalone folder is purged, each remote agent of the workspace
/// gets a final stop; the drain returns once the machine acknowledges them
/// (after its last push), with no hold, and keeps the placements so a
/// revive can bring the agents back (intent#10664).
#[tokio::test]
async fn a_purge_drain_final_stops_the_agents_and_waits_for_the_acks() {
    let (f, mut link, _machine) = fixture().await;
    let (first, _) = f.placed().await;
    let (second, _) = f.placed().await;
    let drain = spawn_purge_drain(&f, vec![first.clone(), second.clone()]);
    for agent in [&first, &second] {
        let stop_id = link
            .expect(|frame| match frame {
                LinkFrame::Stop {
                    agent_id,
                    stop_id,
                    final_stop: true,
                } if agent_id == *agent => Some(stop_id),
                _ => None,
            })
            .await;
        link.ack_stop(stop_id, agent, StopOutcome::Stopped).await;
    }
    let drained = tokio::time::timeout(wait(), drain)
        .await
        .expect("the drain returns once acknowledged")
        .unwrap()
        .unwrap();
    assert_eq!(drained.stopped, vec![first.clone(), second.clone()]);
    assert_eq!(drained.holds, Vec::new());
    let store = f.backend.store();
    assert!(store
        .list_workspace_final_stops(&workspace())
        .await
        .unwrap()
        .is_empty());
    for agent in [&first, &second] {
        assert!(
            store.get_remote_agent(agent).await.unwrap().is_some(),
            "a workspace-retired final stop keeps the placement"
        );
    }
    f.node.shutdown();
}

/// A machine that does not acknowledge within the removal budget leaves a
/// hold naming it; the final stop stays recorded and is acknowledged later.
#[tokio::test]
async fn a_purge_drain_reports_an_unacknowledged_final_stop_as_a_hold() {
    let (f, mut link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let drain = spawn_purge_drain(&f, vec![agent.clone()]);
    let stop_id = link.stop_for(&agent).await;
    let drained = drain.await.unwrap().unwrap();
    assert_eq!(drained.stopped, vec![agent.clone()]);
    assert_eq!(
        drained.holds,
        vec![intent_core::remote_launch::RemoteDrainHold {
            agent_id: agent.clone(),
            machine_id: f.node.status().node_id,
            machine_name: f.node.status().node_name,
            online: true,
        }]
    );
    assert!(f
        .backend
        .store()
        .get_final_stop(&agent)
        .await
        .unwrap()
        .is_some());
    link.ack_stop(stop_id, &agent, StopOutcome::Stopped).await;
    f.node.shutdown();
}

/// An unacknowledged final stop holds the purge even when its record is
/// gone (a stop whose record could not be written is queued in memory
/// only): the drain reports the agents the machine did not acknowledge.
#[tokio::test]
async fn a_purge_drain_holds_an_unacknowledged_stop_without_a_record() {
    let (f, mut link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let drain = spawn_purge_drain(&f, vec![agent.clone()]);
    let stop_id = link.stop_for(&agent).await;
    sqlx::query("DELETE FROM remote_final_stop WHERE agent_id = ?")
        .bind(agent.as_str())
        .execute(f.backend.store().write_pool())
        .await
        .unwrap();
    let drained = drain.await.unwrap().unwrap();
    assert_eq!(
        drained
            .holds
            .iter()
            .map(|h| &h.agent_id)
            .collect::<Vec<_>>(),
        vec![&agent]
    );
    link.ack_stop(stop_id, &agent, StopOutcome::Stopped).await;
    f.node.shutdown();
}

/// A machine removed while it still had an idle agent of the workspace can
/// no longer push into the folder: the drain neither stops nor holds that
/// agent, though its placement record stays (intent#10664 review).
#[tokio::test]
async fn a_purge_drain_skips_agents_of_a_removed_machine() {
    let (f, _link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let machine_id = f.node.status().node_id;
    f.backend
        .call("remove", serde_json::json!({ "machineId": machine_id }))
        .await
        .expect("remove");
    assert!(
        f.backend
            .store()
            .get_remote_agent(&agent)
            .await
            .unwrap()
            .is_some(),
        "removing a machine keeps its agents' placement records"
    );
    let drained = spawn_purge_drain(&f, vec![agent.clone()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(drained, intent_core::remote_launch::RemoteDrain::default());
}

/// Late final pushes for a deleted workspace, or for a retired workspace that
/// has already been revived, land in a disposable sink rather than recreating
/// refs in the canonical repository — while a real pre-retire CoW/Direct drain
/// (archived workspace before the retire flip) and a retired workspace still
/// preserve remote pushes in `repo_path`.
#[tokio::test]
async fn a_final_stop_discards_late_push_into_a_sink_for_deleted_or_revived_workspace() {
    let (f, mut link, _machine) = fixture().await;
    let store = f.backend.store();
    let access = crate::git::HeadGitAccess::new(f.node.shared());
    let binding = link.hello.binding.clone();

    // 1. Real pre-retire drain-before-flip on an Archived workspace (the exact
    // CoW/Direct purge path): `purge_drain::drain` issues `WorkspaceRetired`
    // while the workspace is still Archived, and the push MUST land in
    // `f.repo.path()` so unsaved remote work is preserved before the purge check.
    let (agent_drain, _) = f.placed().await;
    let remote_drain = AgentRemote::new(workspace().as_str(), agent_drain.as_str()).unwrap();
    store
        .archive_workspace_detaching_guests(&workspace(), &intent_core::now_iso())
        .await
        .unwrap();
    let drain_task = spawn_purge_drain(&f, vec![agent_drain.clone()]);
    let stop_drain = link.stop_for(&agent_drain).await;
    let drain_repo = access
        .repository(&binding, &remote_drain, GitService::ReceivePack)
        .await
        .unwrap();
    assert_eq!(
        drain_repo,
        f.repo.path(),
        "pre-retire drain on an archived workspace must preserve remote pushes in repo_path"
    );
    // Simulate the draining node pushing an unsaved commit into `drain_repo`
    // before acknowledging the stop, proving it survives in the real repo.
    let pushed_oid = git2::Oid::from_str(&f.base).unwrap();
    intent_git::node_git::write_agent_ref(
        &intent_git::ref_storage::LocalGitStorage,
        &drain_repo,
        &remote_drain,
        intent_git::hub::AgentRef::Head,
        pushed_oid,
    )
    .unwrap();
    link.ack_stop(stop_drain, &agent_drain, StopOutcome::Stopped)
        .await;
    let drain_result = drain_task.await.unwrap().unwrap();
    assert!(drain_result.holds.is_empty());
    assert_eq!(
        intent_git::node_git::read_agent_ref(
            &intent_git::ref_storage::LocalGitStorage,
            f.repo.path(),
            &remote_drain,
            intent_git::hub::AgentRef::Head,
        )
        .unwrap(),
        Some(pushed_oid),
        "drained remote work must stay visible in the canonical repo"
    );

    // 2. Pending WorkspaceRetired stop while Retired (offline machine): keeps
    // targeting `f.repo.path()` until revive flips the workspace.
    let (agent_revive, _) = f.placed().await;
    let remote_revive = AgentRemote::new(workspace().as_str(), agent_revive.as_str()).unwrap();
    let stop_revive = f
        .node
        .final_stop(
            &agent_revive,
            intent_core::remote_launch::FinalStopReason::WorkspaceRetired,
        )
        .await;
    assert_eq!(link.stop_for(&agent_revive).await, stop_revive);
    assert!(store
        .retire_workspace_if_archived(&workspace(), &intent_core::now_iso())
        .await
        .unwrap());
    assert_eq!(
        access
            .repository(&binding, &remote_revive, GitService::ReceivePack)
            .await
            .unwrap(),
        f.repo.path(),
        "retired workspace keeps preserving pending final push until revived or deleted"
    );

    // 3. Confirmed post-revive (`revive_workspace_if_retired` atomically clears
    // `repo_path` on pending `WorkspaceRetired` stops): late push routes to a
    // disposable sink and stays sunk even if the revived workspace is re-archived.
    assert!(store
        .revive_workspace_if_retired(
            &workspace(),
            "revived-main",
            Some(&f.base),
            &intent_core::now_iso(),
        )
        .await
        .unwrap());
    let sink_revived = access
        .repository(&binding, &remote_revive, GitService::ReceivePack)
        .await
        .unwrap();
    assert_ne!(sink_revived, f.repo.path());
    assert!(sink_revived.is_dir());
    let hold_revived = access
        .before_receive(&binding, &remote_revive, &sink_revived)
        .await
        .unwrap();
    drop(hold_revived);
    assert!(
        !sink_revived.exists(),
        "sink is removed once receive-pack ends"
    );

    store
        .archive_workspace_detaching_guests(&workspace(), &intent_core::now_iso())
        .await
        .unwrap();
    let sink_rearchived = access
        .repository(&binding, &remote_revive, GitService::ReceivePack)
        .await
        .unwrap();
    assert_ne!(
        sink_rearchived,
        f.repo.path(),
        "pre-revive final stop stays sunk even after re-archiving the revived workspace"
    );
    let hold_rearchived = access
        .before_receive(&binding, &remote_revive, &sink_rearchived)
        .await
        .unwrap();
    drop(hold_rearchived);
    assert!(!sink_rearchived.exists());
    link.ack_stop(stop_revive, &agent_revive, StopOutcome::Stopped)
        .await;

    // 4. WorkspaceDeleted always routes to a disposable sink.
    let (agent_del, _) = f.placed().await;
    let remote_del = AgentRemote::new(workspace().as_str(), agent_del.as_str()).unwrap();
    let stop_del = f
        .node
        .final_stop(
            &agent_del,
            intent_core::remote_launch::FinalStopReason::WorkspaceDeleted,
        )
        .await;
    assert_eq!(link.stop_for(&agent_del).await, stop_del);
    let sink_del = access
        .repository(&binding, &remote_del, GitService::ReceivePack)
        .await
        .unwrap();
    assert_ne!(sink_del, f.repo.path());
    let hold_del = access
        .before_receive(&binding, &remote_del, &sink_del)
        .await
        .unwrap();
    drop(hold_del);
    assert!(!sink_del.exists());
    link.ack_stop(stop_del, &agent_del, StopOutcome::Stopped)
        .await;

    // 5. Any other final stop (e.g. AgentDeleted) also routes to a sink once
    // its workspace has been deleted.
    let (agent_other, _) = f.placed().await;
    let remote_other = AgentRemote::new(workspace().as_str(), agent_other.as_str()).unwrap();
    let stop_other = f
        .node
        .final_stop(
            &agent_other,
            intent_core::remote_launch::FinalStopReason::AgentDeleted,
        )
        .await;
    assert_eq!(link.stop_for(&agent_other).await, stop_other);
    store.delete_workspace(&workspace()).await.unwrap();
    let sink_other = access
        .repository(&binding, &remote_other, GitService::ReceivePack)
        .await
        .unwrap();
    assert_ne!(sink_other, f.repo.path());
    let hold_other = access
        .before_receive(&binding, &remote_other, &sink_other)
        .await
        .unwrap();
    drop(hold_other);
    assert!(!sink_other.exists());
    f.node.shutdown();
}

/// Real CoW/Direct drain-before-flip path: `workspace.retire` on an Archived
/// standalone workspace drains remote agents via `WorkspaceRetired` final stops
/// BEFORE `retire_workspace_if_archived`. The node's final push must land in
/// the standalone folder (never a disposable sink) so `refuse_standalone_work`
/// sees unsaved remote commits and refuses the purge without losing work.
#[tokio::test]
async fn standalone_retire_preserves_drained_remote_work_and_refuses_purge() {
    use intent_core::WorkspaceApi;

    let workspaces_root = tempfile::tempdir().unwrap();
    let backend = Backend::with_workspaces_root(workspaces_root.path().to_path_buf()).await;
    let mut machine = backend.machine().await;

    let upstream = tempfile::tempdir().unwrap();
    git(upstream.path(), &["init", "--bare", "-b", "main"]);

    let ws_id = WorkspaceId::from("ws-direct-drain");
    let checkout = workspaces_root.path().join(ws_id.as_str()).join("repo");
    std::fs::create_dir_all(&checkout).unwrap();
    git(&checkout, &["init", "-b", "main"]);
    std::fs::write(checkout.join("README.md"), "base\n").unwrap();
    git(&checkout, &["add", "README.md"]);
    git(&checkout, &["commit", "--quiet", "-m", "base"]);
    git(
        &checkout,
        &["remote", "add", "origin", upstream.path().to_str().unwrap()],
    );
    git(&checkout, &["push", "--quiet", "-u", "origin", "main"]);
    let base = git(&checkout, &["rev-parse", "HEAD"]);

    let now = intent_core::now_iso();
    let checkout_str = checkout.to_string_lossy().into_owned();
    let store = backend.store().clone();
    store
        .insert_workspace(&Workspace {
            id: ws_id.clone(),
            title: "Direct Drain".into(),
            branch: "main".into(),
            checkout_mode: Some(intent_core::CheckoutMode::Direct),
            repository_path: Some(checkout_str.clone()),
            worktree_path: Some(checkout_str),
            created_at: now.clone(),
            updated_at: now.clone(),
            ..Default::default()
        })
        .await
        .unwrap();

    let node = backend.expose(&mut machine).await;
    node.connect().await.unwrap();
    let mut link = machine.accept().await;
    link.replay_complete(0).await;
    tokio::time::timeout(wait(), async {
        while !node.status().connected {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the link binds");

    let port = backend.services.feature_remote_launch_port();
    let placement: AgentPlacement = serde_json::from_str(r#"{"target":"remote"}"#).unwrap();
    let needs = RemoteLaunchNeeds {
        provider: "mock".into(),
        ..RemoteLaunchNeeds::default()
    };
    let view = port
        .admit(&backend.services, &ws_id, &placement, &needs)
        .await
        .unwrap();
    let agent = AgentId::new();
    sqlx::query("INSERT INTO agent_session (id, workspace_id, name, status, provider, created_at, updated_at) VALUES (?, ?, 'remote', 'idle', 'mock', ?, ?)")
        .bind(agent.as_str())
        .bind(ws_id.as_str())
        .bind(&now)
        .bind(&now)
        .execute(store.write_pool())
        .await
        .unwrap();
    store
        .set_agent_session_metadata_key_json(
            &ws_id,
            &agent,
            REMOTE_PLACEMENT_METADATA_KEY,
            &serde_json::to_string(&view).unwrap(),
            &now,
        )
        .await
        .unwrap();
    port.launch(
        &backend.services,
        RemoteLaunchRequest {
            workspace_id: ws_id.clone(),
            agent_id: agent.clone(),
            view,
        },
    )
    .await
    .unwrap();
    store
        .archive_workspace_detaching_guests(&ws_id, &intent_core::now_iso())
        .await
        .unwrap();

    let services = backend.services.clone();
    let ws_for_retire = ws_id.clone();
    let retire_task = tokio::spawn(async move {
        with_caller(
            Caller::Daemon,
            services.retire_workspace(ws_for_retire, None),
        )
        .await
    });

    // The pre-retire drain issues a WorkspaceRetired final stop before flipping
    // the workspace to Retired. Verify ReceivePack targets the real standalone
    // checkout rather than a disposable sink.
    let stop_id = link.stop_for(&agent).await;
    let access = crate::git::HeadGitAccess::new(node.shared());
    let binding = link.hello.binding.clone();
    let remote = AgentRemote::new(ws_id.as_str(), agent.as_str()).unwrap();
    let drain_repo = access
        .repository(&binding, &remote, GitService::ReceivePack)
        .await
        .unwrap();
    assert_eq!(
        drain_repo, checkout,
        "CoW/Direct pre-retire drain must push into the standalone folder, not a sink"
    );

    // Push an unsaved remote WIP commit into `drain_repo`, then ack the stop.
    let tree = git(&drain_repo, &["rev-parse", "HEAD^{tree}"]);
    let wip_sha = git(
        &drain_repo,
        &[
            "commit-tree",
            &tree,
            "-p",
            &base,
            "-m",
            "unsaved remote wip",
        ],
    );
    let wip_oid = git2::Oid::from_str(&wip_sha).unwrap();
    intent_git::node_git::write_agent_ref(
        &intent_git::ref_storage::LocalGitStorage,
        &drain_repo,
        &remote,
        intent_git::hub::AgentRef::Wip,
        wip_oid,
    )
    .unwrap();
    link.ack_stop(stop_id, &agent, StopOutcome::Stopped).await;

    let err = tokio::time::timeout(wait(), retire_task)
        .await
        .expect("retire_workspace completes after stop ack")
        .unwrap()
        .unwrap_err();
    match err {
        Error::RetireRefused(refusal) => assert_eq!(
            refusal.reason,
            intent_core::RetireRefusalReason::LocalWork {
                work: intent_core::RetireLocalWork::Unpushed
            }
        ),
        other => panic!("expected retire-refused for unpushed remote wip, got {other:?}"),
    }
    assert!(
        !store.get_workspace(&ws_id).await.unwrap().is_retired(),
        "workspace must stay archived when drained remote work blocks the purge"
    );
    assert!(
        checkout.join("README.md").is_file(),
        "standalone folder must not be deleted"
    );
    assert_eq!(
        intent_git::node_git::read_agent_ref(
            &intent_git::ref_storage::LocalGitStorage,
            &checkout,
            &remote,
            intent_git::hub::AgentRef::Wip,
        )
        .unwrap(),
        Some(wip_oid),
        "unsaved remote work must survive in the standalone folder"
    );
    node.shutdown();
}

/// Reviving a retired workspace resets every remote agent's stored placement
/// view (`base_commit`, `setup`, `parent_work`) and head refs (drops old
/// `head`/`wip`, points `base` at the revived commit).
#[tokio::test]
async fn reset_revived_workspace_updates_placement_view_and_head_refs() {
    use intent_services::feature_api::feature_ports::RemoteLaunchPort;

    let (f, _link, _machine) = fixture().await;
    let (agent, _) = f.placed().await;
    let remote = AgentRemote::new(workspace().as_str(), agent.as_str()).unwrap();
    let old_base = git2::Oid::from_str(&f.base).unwrap();
    intent_git::node_git::write_agent_ref(
        &intent_git::ref_storage::LocalGitStorage,
        f.repo.path(),
        &remote,
        intent_git::hub::AgentRef::Head,
        old_base,
    )
    .unwrap();
    intent_git::node_git::write_agent_ref(
        &intent_git::ref_storage::LocalGitStorage,
        f.repo.path(),
        &remote,
        intent_git::hub::AgentRef::Wip,
        old_base,
    )
    .unwrap();
    crate::view::update(f.backend.store(), &workspace(), &agent, |view| {
        view.setup = Some(intent_core::remote_launch::RemoteSetupStatus {
            state: intent_core::remote_launch::RemoteSetupState::Completed,
            exit_code: Some(0),
            error: None,
            started_at: None,
            finished_at: None,
            output: None,
            output_truncated: None,
        });
        view.parent_work = Some(intent_core::remote_launch::ParentWork {
            agent_id: AgentId::from("parent"),
            copied: Some(intent_core::remote_launch::ParentWorkCopy::Pushed),
            workspace: false,
            home: None,
        });
    })
    .await
    .unwrap();

    // Advance HEAD to simulate a revived fresh checkout commit.
    std::fs::write(f.repo.path().join("revived.txt"), "fresh\n").unwrap();
    git(f.repo.path(), &["add", "revived.txt"]);
    git(f.repo.path(), &["commit", "-m", "revived checkout"]);
    let revived = intent_git::node_git::head_commit(f.repo.path()).unwrap();
    let port = crate::launch::RemoteLaunch;
    port.reset_revived_workspace(&f.backend.services, &workspace(), f.repo.path(), &revived)
        .await
        .unwrap();

    let updated = f.view(&agent).await;
    assert_eq!(updated.base_commit, revived);
    assert!(updated.setup.is_none());
    assert!(updated.parent_work.is_none());
    assert!(updated.placement_error.is_none());
    assert_eq!(
        intent_git::node_git::read_agent_ref(
            &intent_git::ref_storage::LocalGitStorage,
            f.repo.path(),
            &remote,
            intent_git::hub::AgentRef::Base,
        )
        .unwrap(),
        Some(git2::Oid::from_str(&revived).unwrap())
    );
    assert_eq!(
        intent_git::node_git::read_agent_ref(
            &intent_git::ref_storage::LocalGitStorage,
            f.repo.path(),
            &remote,
            intent_git::hub::AgentRef::Head,
        )
        .unwrap(),
        None
    );
    assert_eq!(
        intent_git::node_git::read_agent_ref(
            &intent_git::ref_storage::LocalGitStorage,
            f.repo.path(),
            &remote,
            intent_git::hub::AgentRef::Wip,
        )
        .unwrap(),
        None
    );
    f.node.shutdown();
}

/// Older remote nodes deserialize `LaunchCommand.agent_features` into
/// `AgentFeaturesSettings` with `#[serde(deny_unknown_fields)]` and have no
/// `crossWorkspaceSearch` field. Encoding for remote launch must omit it even
/// when enabled so upgraded heads keep launching agents on older nodes.
#[test]
fn remote_launch_omits_cross_workspace_search_for_older_nodes() {
    #[expect(clippy::struct_excessive_bools)]
    #[derive(Debug, serde::Deserialize)]
    #[serde(default, deny_unknown_fields, rename_all = "camelCase")]
    #[derive(Default)]
    struct PriorNodeAgentFeatures {
        background_hooks: bool,
        host_exec: bool,
        scripts: bool,
        terminal_access: bool,
        browser_automation: bool,
        desktop_control: bool,
        rich_chat_blocks: bool,
        structured_questions: bool,
        secret_requests: bool,
        attention_requests: bool,
        state_snapshot: bool,
        pr_monitor: bool,
        task_graph: bool,
        peer_agents: bool,
        mcp_tools: bool,
    }

    for enabled in [false, true] {
        let features = intent_core::settings_file::AgentFeaturesSettings {
            cross_workspace_search: enabled,
            ..Default::default()
        };
        let encoded = crate::launch::remote_launch_agent_features(&features).unwrap();
        assert!(
            encoded.get("crossWorkspaceSearch").is_none(),
            "encoded features for enabled={enabled} leaked crossWorkspaceSearch: {encoded}"
        );
        let decoded: PriorNodeAgentFeatures = serde_json::from_value(encoded)
            .expect("prior-release node must accept remote Launch.agent_features");
        assert!(decoded.mcp_tools);
        assert!(decoded.background_hooks);
    }
}
