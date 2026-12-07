//! One matrix over every caller kind and the entry points that start an
//! agent's first turn (intentd#3890): each first user row carries the full
//! sender — a person's principal stamp plus, for a host member or guest,
//! the sender preamble; an agent's `fromAgentId` / `fromAgentName` tag and
//! no person stamp. A new entry point that attaches only half fails here.

use intent_core::{
    now_iso, with_caller, AgentDelegateInput, AgentId, Caller, HostRole, MessageOrigin, Principal,
    PrincipalId, WorkspaceApi, WorkspaceCreate, WorkspaceCreateInitialAgent, WorkspaceId,
    WorkspaceRole,
};
use intent_store::Store;
use serde_json::Value;

use crate::test_support::fixtures::{
    test_registry_with_default_provider, workspace, TempDb, WorkspacesRoot,
};
use crate::{Error, Services};

#[derive(Clone, Copy, Debug)]
enum Who {
    Owner,
    Member,
    Guest,
    Agent,
}

const EVERY_CALLER: [Who; 4] = [Who::Owner, Who::Member, Who::Guest, Who::Agent];

#[derive(Clone, Copy, Debug)]
enum EntryPoint {
    WorkspaceCreate,
    Delegate,
    AgentCreate,
}

/// Every entry point that starts or steers a turn: the three that start
/// an agent, then the ones that steer a running one.
#[derive(Clone, Copy, Debug)]
enum Steer {
    Start,
    SendToTask,
    WakeOrCreate,
    Queue,
    EditAndRegenerate,
    Append,
}

impl From<EntryPoint> for Steer {
    fn from(_: EntryPoint) -> Self {
        Steer::Start
    }
}

struct Fixture {
    _tmp: TempDb,
    _root: WorkspacesRoot,
    svc: Services,
    ws: WorkspaceId,
    owner: PrincipalId,
    member: PrincipalId,
    guest: PrincipalId,
    sender: AgentId,
}

const SENDER_NAME: &str = "Coordinator";

async fn fixture() -> Fixture {
    let tmp = TempDb::new();
    let root = WorkspacesRoot::new();
    let store = Store::open(&tmp.path).await.unwrap();
    let owner = store.get_primary_principal().await.unwrap().id;
    let person = |login: &str| Principal {
        id: PrincipalId::new(),
        identity: None,
        github_user_id: None,
        login: Some(login.into()),
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: now_iso(),
        updated_at: now_iso(),
    };
    let member = person("member");
    let guest = person("guest");
    store.upsert_principal(&member).await.unwrap();
    store.upsert_principal(&guest).await.unwrap();
    sqlx::query("INSERT INTO host_member (principal_id, added_at) VALUES (?, ?)")
        .bind(&member.id.0)
        .bind(now_iso())
        .execute(store.write_pool())
        .await
        .unwrap();
    let ws = WorkspaceId::new();
    store.insert_workspace(&workspace(&ws)).await.unwrap();
    store
        .add_workspace_member(&ws, &guest.id, WorkspaceRole::Manager)
        .await
        .unwrap();
    let svc = Services::new_isolated(store)
        .with_settings_registry(test_registry_with_default_provider(&tmp))
        .with_workspaces_root(root.path().to_path_buf());
    let created = svc
        .agent_create_op(
            ws.clone(),
            Some(SENDER_NAME.into()),
            None,
            None,
            None,
            None,
            false,
            intent_core::AgentCreateExtra {
                provider: Some("auggie".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let sender = AgentId::from(created["agent"]["id"].as_str().unwrap());
    Fixture {
        _tmp: tmp,
        _root: root,
        svc,
        ws,
        owner,
        member: member.id,
        guest: guest.id,
        sender,
    }
}

impl Fixture {
    fn caller(&self, who: Who) -> Caller {
        let wire = |principal_id: &PrincipalId, host_role| Caller::Wire {
            principal_id: principal_id.clone(),
            host_role,
        };
        match who {
            Who::Owner => wire(&self.owner, HostRole::Owner),
            Who::Member => wire(&self.member, HostRole::Member),
            Who::Guest => wire(&self.guest, HostRole::Guest),
            Who::Agent => Caller::Agent {
                agent_id: self.sender.clone(),
            },
        }
    }

    /// The agent the entry point started, or `None` when `who` may not
    /// call it at all (a guest cannot create workspaces).
    async fn start(&self, entry: EntryPoint, who: Who, text: &str) -> Option<(AgentId, String)> {
        let svc = &self.svc;
        let agent_parent = matches!(who, Who::Agent).then(|| self.sender.clone());
        let run = async {
            match entry {
                EntryPoint::WorkspaceCreate => {
                    let created = svc
                        .create_workspace(
                            WorkspaceCreate {
                                skip_isolation: Some(true),
                                initial_agent: Some(WorkspaceCreateInitialAgent {
                                    prompt: Some(text.into()),
                                    provider: Some("auggie".into()),
                                    ..Default::default()
                                }),
                                ..Default::default()
                            },
                            None,
                        )
                        .await?;
                    let agent = created.initial_agent.expect("initial agent")["id"]
                        .as_str()
                        .map(AgentId::from)
                        .expect("initial agent id");
                    Ok(agent)
                }
                EntryPoint::Delegate => {
                    let out = svc
                        .agent_delegate(
                            self.ws.clone(),
                            AgentDelegateInput {
                                agent_instructions: Some(text.into()),
                                ..Default::default()
                            },
                            agent_parent,
                        )
                        .await?;
                    Ok(AgentId::from(out["agentId"].as_str().expect("agentId")))
                }
                // `agent.create` starts no turn itself: the app sends the
                // kickoff as a user message, an agent's binding as an
                // automatic one. The agent's kickoff carries no metadata
                // here, so the services step alone must name the sender.
                EntryPoint::AgentCreate => {
                    let created = svc
                        .agent_create(
                            self.ws.clone(),
                            Some("Child".into()),
                            None,
                            None,
                            agent_parent,
                            None,
                            intent_core::AgentCreateExtra {
                                provider: Some("auggie".into()),
                                ..Default::default()
                            },
                        )
                        .await?;
                    let child = AgentId::from(created["agent"]["id"].as_str().expect("id"));
                    let origin = if matches!(who, Who::Agent) {
                        MessageOrigin::Automatic
                    } else {
                        MessageOrigin::User
                    };
                    svc.agent_send_message(
                        self.ws.clone(),
                        child.clone(),
                        text.into(),
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        origin,
                    )
                    .await?;
                    Ok(child)
                }
            }
        };
        let started: crate::Result<AgentId> = with_caller(self.caller(who), run).await;
        let agent = match (entry, who, started) {
            (EntryPoint::WorkspaceCreate, Who::Guest, Err(Error::Forbidden(_))) => return None,
            (_, _, Ok(agent)) => agent,
            (_, _, Err(e)) => panic!("{entry:?} by {who:?}: {e:?}"),
        };
        let session = svc
            .store
            .get_agent_session_with_transcript(&agent)
            .await
            .unwrap();
        let workspace_id = session.workspace_id.clone();
        let row = session
            .messages
            .into_iter()
            .find(|m| m.role == "user")
            .unwrap_or_else(|| panic!("{entry:?} by {who:?}: no first user row"));
        let metadata = row.metadata.clone().unwrap_or(Value::Null);
        let text = crate::search_ops::message_text(&row.content);
        // The preamble the same caller gets in the same workspace.
        let preamble = with_caller(self.caller(who), async {
            svc.collaborator_sender_preamble_for_test(&workspace_id)
                .await
        })
        .await
        .unwrap();
        self.assert_sender(entry, who, &metadata, &text, preamble.as_deref());
        Some((agent, text))
    }

    /// The metadata and text of the row or queue entry carrying `text`.
    async fn find(&self, agent: &AgentId, text: &str) -> (Value, String) {
        let row = self
            .svc
            .store
            .get_agent_session_with_transcript(agent)
            .await
            .unwrap()
            .messages
            .into_iter()
            .rev()
            .find(|m| {
                m.role == "user" && crate::search_ops::message_text(&m.content).ends_with(text)
            });
        if let Some(row) = row {
            return (
                row.metadata.unwrap_or(Value::Null),
                crate::search_ops::message_text(&row.content),
            );
        }
        let queues = self.svc.agent_queues.lock().unwrap();
        let entry = queues
            .get(agent)
            .and_then(|q| q.iter().find(|e| e.content.ends_with(text)))
            .unwrap_or_else(|| panic!("{text:?} was not delivered"));
        (
            entry.message_metadata.clone().unwrap_or(Value::Null),
            entry.content.clone(),
        )
    }

    async fn task_note(&self, title: &str) -> intent_core::NoteId {
        let note = self
            .svc
            .create_note(
                self.ws.clone(),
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
        self.svc
            .mark_as_task(
                self.ws.clone(),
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
        note.id
    }

    fn assert_sender(
        &self,
        entry: impl Into<Steer> + std::fmt::Debug + Copy,
        who: Who,
        metadata: &Value,
        text: &str,
        preamble: Option<&str>,
    ) {
        let at = format!("{entry:?} by {who:?}: {metadata} / {text:?}");
        let entry: Steer = entry.into();
        let person = match who {
            Who::Owner => Some(&self.owner),
            Who::Member => Some(&self.member),
            Who::Guest => Some(&self.guest),
            Who::Agent => None,
        };
        let Some(principal) = person else {
            assert_eq!(metadata["fromAgentId"], self.sender.0, "{at}");
            assert_eq!(metadata["fromAgentName"], SENDER_NAME, "{at}");
            assert!(metadata.get("fromPrincipalId").is_none(), "{at}");
            assert_eq!(preamble, None, "{at}");
            if !matches!(entry, Steer::Queue | Steer::Append) {
                let header =
                    crate::harness::latest().a2a_sender_note(Some(SENDER_NAME), &self.sender.0);
                assert!(text.starts_with(&format!("{header}\n\n")), "{at}");
            }
            return;
        };
        assert_eq!(metadata["fromPrincipalId"], principal.0, "{at}");
        assert!(metadata.get("fromAgentId").is_none(), "{at}");
        if matches!(who, Who::Owner) {
            assert_eq!(preamble, None, "{at}");
        } else {
            let preamble = preamble.unwrap_or_else(|| panic!("{at}: no sender preamble"));
            assert!(text.starts_with(&format!("{preamble}\n\n")), "{at}");
        }
    }
}

#[intent_test_macros::daemon_test]
async fn every_turn_entry_point_attributes_its_full_sender() {
    let f = fixture().await;
    for entry in [
        EntryPoint::WorkspaceCreate,
        EntryPoint::Delegate,
        EntryPoint::AgentCreate,
    ] {
        for who in EVERY_CALLER {
            let text = format!("{entry:?} kickoff by {who:?}");
            let started = f.start(entry, who, &text).await;
            match (entry, who, started) {
                (EntryPoint::WorkspaceCreate, Who::Guest, None) => {}
                (_, Who::Owner, Some((_, served))) => {
                    assert_eq!(served, text, "the owner's text stays byte-identical");
                }
                (_, _, Some((_, served))) => {
                    assert!(served.ends_with(&text), "{entry:?} by {who:?}: {served:?}");
                }
                (_, _, None) => panic!("{entry:?} by {who:?} was refused"),
            }
        }
    }
}

/// A delegation whose text is the task note (no caller text) is still from
/// whoever delegated: a person's stamp (the note body gets no preamble, as
/// it is not their words) or an agent's tag.
#[intent_test_macros::daemon_test]
async fn delegate_note_fallback_is_attributed_to_the_delegating_sender() {
    let f = fixture().await;
    for who in EVERY_CALLER {
        let note = f.task_note(&format!("fallback {who:?}")).await;
        let parent = matches!(who, Who::Agent).then(|| f.sender.clone());
        let out = with_caller(f.caller(who), async {
            f.svc
                .agent_delegate(
                    f.ws.clone(),
                    AgentDelegateInput {
                        task_note_id: Some(note.clone()),
                        ..Default::default()
                    },
                    parent,
                )
                .await
        })
        .await
        .unwrap_or_else(|e| panic!("{who:?}: {e:?}"));
        let child = AgentId::from(out["agentId"].as_str().unwrap());
        let row = f
            .svc
            .store
            .get_agent_session_with_transcript(&child)
            .await
            .unwrap()
            .messages
            .into_iter()
            .find(|m| m.role == "user")
            .unwrap();
        let metadata = row.metadata.unwrap_or(Value::Null);
        let text = crate::search_ops::message_text(&row.content);
        assert!(
            text.contains(&format!("fallback {who:?} body")),
            "{who:?}: {text:?}"
        );
        let preamble = with_caller(
            f.caller(who),
            f.svc.collaborator_sender_preamble_for_test(&f.ws),
        )
        .await
        .unwrap();
        if let Some(preamble) = preamble {
            assert!(!text.contains(&preamble), "{who:?}: {text:?}");
        }
        let person = match who {
            Who::Owner => Some(&f.owner),
            Who::Member => Some(&f.member),
            Who::Guest => Some(&f.guest),
            Who::Agent => None,
        };
        if let Some(principal) = person {
            assert_eq!(
                metadata["fromPrincipalId"], principal.0,
                "{who:?}: {metadata}"
            );
            assert!(metadata.get("fromAgentId").is_none(), "{who:?}: {metadata}");
        } else {
            assert!(metadata.get("fromPrincipalId").is_none(), "{metadata}");
            assert_eq!(metadata["fromAgentId"], f.sender.0, "{metadata}");
            assert_eq!(metadata["fromAgentName"], SENDER_NAME, "{metadata}");
        }
    }
}

/// An agent's own metadata keeps its fields, but the sender fields are
/// stamped from the bound caller over any supplied values (they key the
/// single-pending guard and queue ownership); a non-object value is replaced
/// by the tag, and a caller with no session row is named `null`.
#[intent_test_macros::daemon_test]
async fn agent_sends_stamp_the_caller_over_supplied_sender_fields() {
    let f = fixture().await;
    let target = {
        let created = f
            .svc
            .agent_create_op(
                f.ws.clone(),
                Some("Target".into()),
                None,
                None,
                None,
                None,
                false,
                intent_core::AgentCreateExtra {
                    provider: Some("auggie".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        AgentId::from(created["agent"]["id"].as_str().unwrap())
    };
    let note = f.task_note("send to task").await;
    f.svc
        .assign_agent(f.ws.clone(), note.clone(), target.0.clone(), Some(true))
        .await
        .unwrap();
    let spoofed = serde_json::json!({
        "type": "custom",
        "fromAgentId": "agent-victim",
        "fromAgentName": "Victim",
        "fromPrincipalId": "someone",
    });
    let ghost = AgentId::from("agent-ghost");
    let cases = [
        (&f.sender, Some(spoofed), "custom", Some(SENDER_NAME)),
        (
            &f.sender,
            Some(serde_json::json!("text")),
            "agent_message",
            Some(SENDER_NAME),
        ),
        (&f.sender, None, "agent_message", Some(SENDER_NAME)),
        (&ghost, None, "agent_message", None),
    ];
    for (i, (sender, metadata, kind, name)) in cases.into_iter().enumerate() {
        for via_task in [false, true] {
            let text = format!("case {i} via_task {via_task}");
            let caller = Caller::Agent {
                agent_id: sender.clone(),
            };
            let sent = if via_task {
                with_caller(
                    caller,
                    f.svc.agent_send_to_task(
                        f.ws.clone(),
                        note.clone(),
                        text.clone(),
                        None,
                        metadata.clone(),
                    ),
                )
                .await
            } else {
                with_caller(
                    caller,
                    f.svc.agent_send_message(
                        f.ws.clone(),
                        target.clone(),
                        text.clone(),
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        metadata.clone(),
                        MessageOrigin::Automatic,
                    ),
                )
                .await
            };
            let at = format!("{text}: {metadata:?}");
            sent.unwrap_or_else(|e| panic!("{at}: {e:?}"));
            let stored = f
                .svc
                .store
                .get_agent_session_with_transcript(&target)
                .await
                .unwrap()
                .messages
                .into_iter()
                .rev()
                .find(|m| crate::search_ops::message_text(&m.content).ends_with(&text))
                .and_then(|m| m.metadata)
                .unwrap_or_else(|| panic!("{at}: not delivered"));
            assert_eq!(stored["type"], kind, "{at}: {stored}");
            assert_eq!(stored["fromAgentId"], sender.0, "{at}: {stored}");
            assert_eq!(
                stored["fromAgentName"],
                name.map_or(Value::Null, Value::from),
                "{at}: {stored}"
            );
            assert!(stored.get("fromPrincipalId").is_none(), "{at}: {stored}");
        }
    }
}

/// The entry points that steer an existing agent attribute the same way:
/// a person's stamp plus, for a member or guest, the preamble; an agent's
/// tag. A person's automatic delivery credits nobody.
#[intent_test_macros::daemon_test]
async fn every_steering_entry_point_attributes_its_full_sender() {
    let f = fixture().await;
    let target = {
        let created = f
            .svc
            .agent_create_op(
                f.ws.clone(),
                Some("Target".into()),
                None,
                None,
                None,
                None,
                false,
                intent_core::AgentCreateExtra {
                    provider: Some("auggie".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        AgentId::from(created["agent"]["id"].as_str().unwrap())
    };
    let note = f.task_note("steer").await;
    f.svc
        .assign_agent(f.ws.clone(), note.clone(), target.0.clone(), Some(true))
        .await
        .unwrap();
    for entry in [
        Steer::SendToTask,
        Steer::WakeOrCreate,
        Steer::Queue,
        Steer::EditAndRegenerate,
        Steer::Append,
    ] {
        for who in EVERY_CALLER {
            let text = format!("{entry:?} by {who:?}");
            let seed = match entry {
                Steer::EditAndRegenerate => Some(
                    f.svc
                        .agent_send_message_op(
                            target.clone(),
                            "seed".into(),
                            None,
                            None,
                            None,
                            None,
                        )
                        .await
                        .unwrap()["messageId"]
                        .as_str()
                        .unwrap()
                        .to_string(),
                ),
                _ => None,
            };
            let svc = &f.svc;
            let run = async {
                match entry {
                    Steer::SendToTask => {
                        svc.agent_send_to_task(f.ws.clone(), note.clone(), text.clone(), None, None)
                            .await
                    }
                    Steer::WakeOrCreate => {
                        svc.agent_wake_or_create(
                            f.ws.clone(),
                            note.clone(),
                            text.clone(),
                            intent_core::AgentWakeOrCreateInput::default(),
                        )
                        .await
                    }
                    Steer::Queue => {
                        svc.agent_queue_submission(
                            target.clone(),
                            None,
                            text.clone(),
                            None,
                            None,
                            None,
                        )
                        .await
                    }
                    Steer::EditAndRegenerate => {
                        svc.agent_edit_and_regenerate(
                            f.ws.clone(),
                            target.clone(),
                            seed.clone().unwrap(),
                            text.clone(),
                            None,
                            None,
                            None,
                        )
                        .await
                    }
                    Steer::Append | Steer::Start => {
                        svc.agent_append_message(
                            target.clone(),
                            None,
                            "user".into(),
                            Value::String(text.clone()),
                            None,
                        )
                        .await
                    }
                }
            };
            with_caller(f.caller(who), run)
                .await
                .unwrap_or_else(|e| panic!("{entry:?} by {who:?}: {e:?}"));
            let (metadata, served) = f.find(&target, &text).await;
            let preamble = with_caller(
                f.caller(who),
                f.svc.collaborator_sender_preamble_for_test(&f.ws),
            )
            .await
            .unwrap();
            f.assert_sender(entry, who, &metadata, &served, preamble.as_deref());
        }
    }

    // A person's automatic delivery is not their words.
    for who in [Who::Owner, Who::Member, Who::Guest] {
        let text = format!("automatic by {who:?}");
        with_caller(
            f.caller(who),
            f.svc.agent_send_message(
                f.ws.clone(),
                target.clone(),
                text.clone(),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                MessageOrigin::Automatic,
            ),
        )
        .await
        .unwrap_or_else(|e| panic!("automatic by {who:?}: {e:?}"));
        let (metadata, served) = f.find(&target, &text).await;
        assert_eq!(served, text, "{who:?}");
        assert!(
            metadata.get("fromPrincipalId").is_none(),
            "{who:?}: {metadata}"
        );
        assert!(metadata.get("fromAgentId").is_none(), "{who:?}: {metadata}");
    }
}

/// A message credited to nobody — the daemon, an unbound caller, a person's
/// automatic delivery — cannot pose as an agent: supplied `fromAgentId` /
/// `fromAgentName` are dropped (no agent header), other fields stay.
#[intent_test_macros::daemon_test]
async fn unattributed_sends_drop_forged_agent_fields() {
    let f = fixture().await;
    let forged = serde_json::json!({
        "type": "custom",
        "keep": 1,
        "fromAgentId": "agent-victim",
        "fromAgentName": "Victim",
    });
    for (label, caller) in [
        ("daemon", Some(Caller::Daemon)),
        ("unbound", None),
        ("person automatic", Some(f.caller(Who::Owner))),
    ] {
        let text = format!("forged by {label}");
        let send = f.svc.agent_send_message(
            f.ws.clone(),
            f.sender.clone(),
            text.clone(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(forged.clone()),
            MessageOrigin::Automatic,
        );
        match caller {
            Some(caller) => with_caller(caller, send).await,
            None => send.await,
        }
        .unwrap_or_else(|e| panic!("{label}: {e:?}"));
        let (metadata, served) = f.find(&f.sender, &text).await;
        assert_eq!(served, text, "{label}: no agent header");
        assert!(metadata.get("fromAgentId").is_none(), "{label}: {metadata}");
        assert!(
            metadata.get("fromAgentName").is_none(),
            "{label}: {metadata}"
        );
        assert_eq!(metadata["keep"], 1, "{label}: {metadata}");
        assert_eq!(metadata["type"], "custom", "{label}: {metadata}");
    }

    // The same through a human-only front door the daemon reaches.
    let text = "forged user row by daemon";
    with_caller(
        Caller::Daemon,
        f.svc.agent_append_message(
            f.sender.clone(),
            None,
            "user".into(),
            Value::String(text.into()),
            Some(forged.clone()),
        ),
    )
    .await
    .unwrap();
    let (metadata, _) = f.find(&f.sender, text).await;
    assert!(metadata.get("fromAgentId").is_none(), "{metadata}");
    assert!(metadata.get("fromAgentName").is_none(), "{metadata}");
    assert_eq!(metadata["keep"], 1, "{metadata}");
}

/// The human front doors the daemon (or an unbound caller) can reach drop
/// forged agent fields too, including inside merged contributions.
#[intent_test_macros::daemon_test]
async fn unattributed_human_front_doors_drop_forged_agent_fields() {
    let f = fixture().await;
    let note = f.task_note("forged").await;
    f.svc
        .assign_agent(f.ws.clone(), note.clone(), f.sender.0.clone(), Some(true))
        .await
        .unwrap();
    let forged = serde_json::json!({
        "keep": 1,
        "fromAgentId": "agent-victim",
        "fromAgentName": "Victim",
        "mergedMessageMetadata": [
            { "note": "n", "fromAgentId": "agent-victim", "fromAgentName": "Victim" },
        ],
    });
    for entry in [
        Steer::SendToTask,
        Steer::WakeOrCreate,
        Steer::Queue,
        Steer::Append,
    ] {
        for (label, caller) in [("daemon", Some(Caller::Daemon)), ("unbound", None)] {
            let text = format!("forged {entry:?} by {label}");
            let svc = &f.svc;
            let md = Some(forged.clone());
            let run = async {
                match entry {
                    Steer::SendToTask => {
                        svc.agent_send_to_task(f.ws.clone(), note.clone(), text.clone(), None, md)
                            .await
                    }
                    Steer::WakeOrCreate => {
                        svc.agent_wake_or_create(
                            f.ws.clone(),
                            note.clone(),
                            text.clone(),
                            intent_core::AgentWakeOrCreateInput {
                                message_metadata: md,
                                ..Default::default()
                            },
                        )
                        .await
                    }
                    Steer::Queue => {
                        svc.agent_queue_submission(
                            f.sender.clone(),
                            None,
                            text.clone(),
                            None,
                            None,
                            md,
                        )
                        .await
                    }
                    _ => {
                        svc.agent_append_message(
                            f.sender.clone(),
                            None,
                            "user".into(),
                            Value::String(text.clone()),
                            md,
                        )
                        .await
                    }
                }
            };
            match caller {
                Some(caller) => with_caller(caller, run).await,
                None => run.await,
            }
            .unwrap_or_else(|e| panic!("{entry:?} by {label}: {e:?}"));
            let (metadata, served) = f.find(&f.sender, &text).await;
            let at = format!("{entry:?} by {label}: {metadata}");
            assert_eq!(served, text, "{at}: no agent header");
            assert!(metadata.get("fromAgentId").is_none(), "{at}");
            assert!(metadata.get("fromAgentName").is_none(), "{at}");
            assert_eq!(metadata["keep"], 1, "{at}");
            for contribution in metadata[crate::agent_ops::MERGED_MESSAGE_METADATA_KEY]
                .as_array()
                .into_iter()
                .flatten()
            {
                assert!(contribution.get("fromAgentId").is_none(), "{at}");
                assert!(contribution.get("fromAgentName").is_none(), "{at}");
            }
        }
    }
}

/// The composed-sender scope keeps only the composing agent's own sender,
/// and ends with the send it wraps.
#[intent_test_macros::daemon_test]
async fn composed_sender_scope_keeps_only_the_callers_own_sender() {
    let f = fixture().await;
    let target = AgentId::from(
        f.svc
            .agent_create_op(
                f.ws.clone(),
                Some("Target".into()),
                None,
                None,
                None,
                None,
                false,
                intent_core::AgentCreateExtra {
                    provider: Some("auggie".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()["agent"]["id"]
            .as_str()
            .unwrap(),
    );
    let send = |text: &str, md: Value| {
        f.svc.agent_send_message(
            f.ws.clone(),
            target.clone(),
            text.into(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(md),
            MessageOrigin::Automatic,
        )
    };
    let as_sender = || Caller::Agent {
        agent_id: f.sender.clone(),
    };
    let own = serde_json::json!({ "fromAgentId": f.sender.0, "fromAgentName": "Composed" });
    let other = serde_json::json!({ "fromAgentId": "agent-victim", "fromAgentName": "Victim" });

    with_caller(
        as_sender(),
        crate::principal_ops::with_composed_sender(send("composed own", own.clone())),
    )
    .await
    .unwrap();
    let (md, _) = f.find(&target, "composed own").await;
    assert_eq!(md["fromAgentName"], "Composed", "{md}");

    with_caller(
        as_sender(),
        crate::principal_ops::with_composed_sender(send("composed other", other)),
    )
    .await
    .unwrap();
    let (md, _) = f.find(&target, "composed other").await;
    assert_eq!(md["fromAgentId"], f.sender.0, "{md}");
    assert_eq!(md["fromAgentName"], SENDER_NAME, "{md}");

    // After the scope ends, the same agent's supplied name is stamped over.
    with_caller(as_sender(), send("after scope", own))
        .await
        .unwrap();
    let (md, _) = f.find(&target, "after scope").await;
    assert_eq!(md["fromAgentName"], SENDER_NAME, "{md}");
}

/// Every path that takes caller-supplied message metadata. A new path gets a
/// row here, so the daemon-only list covers it.
#[derive(Clone, Copy, Debug)]
enum Ingress {
    SendUser,
    SendAutomatic,
    SendToTask,
    WakeOrCreate,
    Queue,
    AppendUser,
    AppendAssistant,
    /// An agent's send inside the composed scope whose supplied
    /// `fromAgentId` is another agent: not the daemon's composed sender.
    ComposedForOtherAgent,
    /// The administrator's transcript swap stores caller history.
    ReplaceMessages,
}

const EVERY_INGRESS: [Ingress; 9] = [
    Ingress::SendUser,
    Ingress::SendAutomatic,
    Ingress::SendToTask,
    Ingress::WakeOrCreate,
    Ingress::Queue,
    Ingress::AppendUser,
    Ingress::AppendAssistant,
    Ingress::ComposedForOtherAgent,
    Ingress::ReplaceMessages,
];

/// A forged copy of every daemon-only field (`intent_core::daemon_only_metadata`)
/// goes through every ingress as every caller kind. No forged value survives
/// a caller's send; stored history loses only the composed provenance; and
/// only the daemon's composed send keeps its composed sender.
#[intent_test_macros::daemon_test]
async fn forged_daemon_only_metadata_survives_only_composed_sends() {
    use intent_core::daemon_only_metadata::{testing, MetadataSource};

    let f = fixture().await;
    let target = AgentId::from(
        f.svc
            .agent_create_op(
                f.ws.clone(),
                Some("Target".into()),
                None,
                None,
                None,
                None,
                false,
                intent_core::AgentCreateExtra {
                    provider: Some("auggie".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()["agent"]["id"]
            .as_str()
            .unwrap(),
    );
    let note = f.task_note("forged metadata").await;
    f.svc
        .assign_agent(f.ws.clone(), note.clone(), target.0.clone(), Some(true))
        .await
        .unwrap();
    let callers = [
        ("owner", Some(f.caller(Who::Owner))),
        ("member", Some(f.caller(Who::Member))),
        ("guest", Some(f.caller(Who::Guest))),
        ("agent", Some(f.caller(Who::Agent))),
        ("daemon", Some(Caller::Daemon)),
        ("unbound", None),
    ];
    let stored = |text: String| {
        let svc = &f.svc;
        let target = &target;
        async move {
            let row = svc
                .store
                .get_agent_session_with_transcript(target)
                .await
                .unwrap()
                .messages
                .into_iter()
                .rev()
                .find(|m| crate::search_ops::message_text(&m.content).ends_with(&text));
            if let Some(row) = row {
                return row.metadata.unwrap_or(Value::Null);
            }
            let queues = svc.agent_queues.lock().unwrap();
            queues
                .get(target)
                .and_then(|q| q.iter().find(|e| e.content.ends_with(&text)))
                .and_then(|e| e.message_metadata.clone())
                .unwrap_or_else(|| panic!("{text:?} was not stored"))
        }
    };

    for kind in intent_core::daemon_only_metadata::COMPOSED_SENDER_TYPES {
        for ingress in EVERY_INGRESS {
            for (label, caller) in &callers {
                let text = format!("{ingress:?} by {label} as {kind}");
                let md = Some(testing::forged(kind));
                let svc = &f.svc;
                let run = async {
                    match ingress {
                        Ingress::SendUser
                        | Ingress::SendAutomatic
                        | Ingress::ComposedForOtherAgent => {
                            let origin = match ingress {
                                Ingress::SendUser => MessageOrigin::User,
                                _ => MessageOrigin::Automatic,
                            };
                            let send = svc.agent_send_message(
                                f.ws.clone(),
                                target.clone(),
                                text.clone(),
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                None,
                                md,
                                origin,
                            );
                            if matches!(ingress, Ingress::ComposedForOtherAgent) {
                                crate::principal_ops::with_composed_sender(send).await
                            } else {
                                send.await
                            }
                        }
                        Ingress::SendToTask => {
                            svc.agent_send_to_task(
                                f.ws.clone(),
                                note.clone(),
                                text.clone(),
                                None,
                                md,
                            )
                            .await
                        }
                        Ingress::WakeOrCreate => {
                            svc.agent_wake_or_create(
                                f.ws.clone(),
                                note.clone(),
                                text.clone(),
                                intent_core::AgentWakeOrCreateInput {
                                    message_metadata: md,
                                    ..Default::default()
                                },
                            )
                            .await
                        }
                        Ingress::Queue => {
                            svc.agent_queue_submission(
                                target.clone(),
                                None,
                                text.clone(),
                                None,
                                None,
                                md,
                            )
                            .await
                        }
                        Ingress::AppendUser | Ingress::AppendAssistant => {
                            let role = match ingress {
                                Ingress::AppendUser => "user",
                                _ => "assistant",
                            };
                            svc.agent_append_message(
                                target.clone(),
                                None,
                                role.into(),
                                Value::String(text.clone()),
                                md,
                            )
                            .await
                        }
                        Ingress::ReplaceMessages => {
                            svc.agent_replace_messages(
                                target.clone(),
                                None,
                                serde_json::json!([{
                                    "role": "user",
                                    "contentBlocks": [{ "type": "text", "text": text }],
                                    "metadata": md,
                                }]),
                            )
                            .await
                        }
                    }
                };
                let sent = match caller.clone() {
                    Some(caller) => with_caller(caller, run).await,
                    None => run.await,
                };
                let at = format!("{ingress:?} by {label} as {kind}");
                match (ingress, label, sent) {
                    (Ingress::ReplaceMessages, &("member" | "guest"), Err(Error::Forbidden(_))) => {
                        continue
                    }
                    (_, _, Ok(_)) => {}
                    (_, _, Err(e)) => panic!("{at}: {e:?}"),
                }
                let metadata = stored(text).await;
                let source = match ingress {
                    Ingress::ReplaceMessages => MetadataSource::History,
                    _ => MetadataSource::Caller,
                };
                let survivors = testing::survivors(&metadata, source);
                assert!(survivors.is_empty(), "{at}: {survivors:?} in {metadata}");
                assert_eq!(metadata["keep"], 1, "{at}: {metadata}");
            }
        }

        // The daemon's composed send: the composing agent's own sender.
        let text = format!("composed as {kind}");
        let mut md = testing::forged(kind);
        md["fromAgentId"] = Value::from(f.sender.0.clone());
        with_caller(
            f.caller(Who::Agent),
            crate::principal_ops::with_composed_sender(f.svc.agent_send_message(
                f.ws.clone(),
                target.clone(),
                text.clone(),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                Some(md),
                MessageOrigin::Automatic,
            )),
        )
        .await
        .unwrap();
        let metadata = stored(text).await;
        let lost = testing::lost_by_composed_send(&metadata, kind);
        assert!(
            lost.is_empty(),
            "composed {kind}: lost {lost:?} in {metadata}"
        );
    }
}
