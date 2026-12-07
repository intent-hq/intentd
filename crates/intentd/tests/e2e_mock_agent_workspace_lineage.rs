//! Hermetic ACP E2E for workspace lineage (PROTOCOL §5.1 "Workspace
//! lineage", §5.11 "Lineage access").
//!
//! A child workspace is created through `workspace.create
//! { parentWorkspaceId }`. A mock agent in the child then drives real
//! `workspace_api` calls: `ws.workspace.details()` names the parent, and
//! `ws.crossWorkspace.*` reads the parent's notes and agent conversation
//! and messages a parent agent across repositories. An unrelated workspace
//! is refused. Results are checked through Services reads.

use crate::common;

use std::collections::BTreeMap;
use std::sync::Arc;

use intent_acp::{EventSink, SpawnOptions};
use intent_core::{
    now_iso, AgentId, Error, NoteCreate, Workspace, WorkspaceApi, WorkspaceCreate, WorkspaceId,
    WorkspaceUpdate,
};
use intent_providers::ProviderConfig;
use intent_services::{AgentManager, BusEventSink, EventBus, Services};
use intent_store::Store;

fn workspace(id: &WorkspaceId, title: &str, repo: &str) -> Workspace {
    let ts = now_iso();
    Workspace {
        id: id.clone(),
        title: title.to_string(),
        branch: "main".to_string(),
        repository_owner: Some("intent-hq".into()),
        repository_name: Some(repo.into()),
        created_at: ts.clone(),
        updated_at: ts,
        ..Default::default()
    }
}

fn gate() -> Option<String> {
    let script = std::env::var("MOCK_AGENT_SCRIPT_PATH").unwrap_or_else(|_| {
        format!(
            "{}/tests/fixtures/mock-acp-agent.mjs",
            env!("CARGO_MANIFEST_DIR")
        )
    });
    if intent_providers::resolve_on_path("node").is_none() {
        eprintln!("skipping workspace lineage e2e: node not on PATH");
        return None;
    }
    if !std::path::Path::new(&script).exists() {
        eprintln!("skipping workspace lineage e2e: script missing");
        return None;
    }
    Some(script)
}

#[intent_test_macros::daemon_test]
async fn child_reads_and_messages_its_parent_and_lineage_is_persisted() {
    let Some(script) = gate() else { return };

    let db_dir = common::test_tempdir("intentd-e2e-lineage-");
    let db = db_dir.path().join("intentd.db");
    let store = Store::open(&db).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let ws_root = common::hermetic_workspaces_root();
    let services = Services::new_isolated(store.clone())
        .with_workspaces_root(ws_root.path().to_path_buf())
        .with_settings_registry(common::registry_with_default_provider(ws_root.path()))
        .with_event_bus(bus.clone());

    // The parent and an unrelated workspace live in other repositories, so
    // only lineage can admit the child's reads.
    let parent_id = WorkspaceId::new();
    store
        .insert_workspace(&workspace(&parent_id, "Parent plan", "parent-repo"))
        .await
        .expect("insert parent");
    let other_id = WorkspaceId::new();
    store
        .insert_workspace(&workspace(&other_id, "Unrelated", "other-repo"))
        .await
        .expect("insert other");

    // Create-time validation runs before any side effect.
    for bad in ["", "   "] {
        let err = services
            .create_workspace(
                WorkspaceCreate {
                    title: Some("Blank parent".into()),
                    parent_workspace_id: Some(bad.into()),
                    ..Default::default()
                },
                None,
            )
            .await
            .expect_err("blank parent is refused");
        assert!(matches!(err, Error::InvalidParams(_)), "{bad:?}: {err:?}");
    }
    for missing in ["ws-missing".to_string(), WorkspaceId::new_home_record().0] {
        let err = services
            .create_workspace(
                WorkspaceCreate {
                    title: Some("Missing parent".into()),
                    parent_workspace_id: Some(missing.clone()),
                    ..Default::default()
                },
                None,
            )
            .await
            .expect_err("unknown parent is refused");
        assert!(
            matches!(
                &err,
                Error::ParentWorkspaceNotFound { parent_workspace_id } if *parent_workspace_id == missing
            ),
            "{missing}: {err:?}"
        );
    }
    let before = store
        .list_workspace_children(&parent_id)
        .await
        .expect("children before");
    assert!(before.is_empty(), "refused creates wrote nothing");

    // The Assistant workspace is hidden from the user, so naming it as the
    // parent creates the workspace without lineage instead of failing.
    let from_assistant = services
        .create_workspace(
            WorkspaceCreate {
                title: Some("From the Assistant".into()),
                parent_workspace_id: Some(WorkspaceId::chief().0),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("an Assistant parent does not block the create");
    assert_eq!(from_assistant.workspace.parent_workspace_id, None);
    let assistant_wire = serde_json::to_value(&from_assistant.workspace).unwrap();
    assert!(assistant_wire.get("parentWorkspaceId").is_none());

    let created = services
        .create_workspace(
            WorkspaceCreate {
                title: Some("Child follow-up".into()),
                repository_owner: Some("intent-hq".into()),
                repository_name: Some("child-repo".into()),
                parent_workspace_id: Some(format!("  {}  ", parent_id.0)),
                ..Default::default()
            },
            None,
        )
        .await
        .expect("create child");
    let child_id = created.workspace.id.clone();
    assert_eq!(
        created.workspace.parent_workspace_id.as_ref(),
        Some(&parent_id)
    );
    let wire = serde_json::to_value(&created.workspace).expect("serialize child");
    assert_eq!(wire["parentWorkspaceId"], parent_id.0);
    let parent_wire = serde_json::to_value(store.get_workspace(&parent_id).await.unwrap()).unwrap();
    assert!(
        parent_wire.get("parentWorkspaceId").is_none(),
        "omitted when unset"
    );
    let listed = store
        .list_workspace_children(&parent_id)
        .await
        .expect("children");
    assert_eq!(
        listed.iter().map(|w| w.id.clone()).collect::<Vec<_>>(),
        vec![child_id.clone()]
    );

    // A replay returns the stored child even after its parent is gone: the
    // parent check runs only when the create actually executes.
    let doomed_id = WorkspaceId::from_string("ws-lineage-doomed");
    store
        .insert_workspace(&workspace(&doomed_id, "Short-lived parent", "parent-repo"))
        .await
        .expect("insert doomed parent");
    let replay_request = || WorkspaceCreate {
        title: Some("Replayed child".into()),
        parent_workspace_id: Some(doomed_id.0.clone()),
        ..Default::default()
    };
    let first = services
        .create_workspace(replay_request(), Some("lineage-replay-key".into()))
        .await
        .expect("create child of the doomed parent");
    store
        .delete_workspace(&doomed_id)
        .await
        .expect("delete the parent");
    let replayed = services
        .create_workspace(replay_request(), Some("lineage-replay-key".into()))
        .await
        .expect("a replay returns the stored child after the parent is deleted");
    assert_eq!(replayed.workspace.id, first.workspace.id);
    assert_eq!(
        replayed.workspace.parent_workspace_id.as_ref(),
        Some(&doomed_id)
    );

    // workspace.update never writes the parent.
    let update: Result<WorkspaceUpdate, _> =
        serde_json::from_value(serde_json::json!({ "parentWorkspaceId": other_id.0 }));
    assert!(
        update.is_err(),
        "update carrying parentWorkspaceId is rejected"
    );

    let parent_note = services
        .create_note(
            parent_id.clone(),
            NoteCreate {
                title: "Parent spec".into(),
                content: Some("parent decisions".into()),
                tags: None,
                parent_id: None,
            },
            None,
            None,
        )
        .await
        .expect("parent note")
        .note;
    let new_agent = |target: WorkspaceId, name: &str| {
        let services = services.clone();
        let name = name.to_string();
        async move {
            let val = services
                .agent_create(
                    target,
                    Some(name),
                    None,
                    None,
                    None,
                    None,
                    intent_core::AgentCreateExtra::default(),
                )
                .await
                .expect("create agent");
            AgentId::from(val["agent"]["id"].as_str().unwrap())
        }
    };
    let parent_agent = new_agent(parent_id.clone(), "Parent coordinator").await;
    let other_agent = new_agent(other_id.clone(), "Other coordinator").await;
    store
        .append_agent_message(
            &parent_agent,
            "assistant",
            &serde_json::json!("parent finished the schema"),
            &now_iso(),
        )
        .await
        .expect("seed parent conversation");
    let child_agent = new_agent(child_id.clone(), "Child coordinator").await;
    let child_note = services
        .create_note(
            child_id.clone(),
            NoteCreate {
                title: "Child results".into(),
                content: Some(String::new()),
                tags: None,
                parent_id: None,
            },
            None,
            None,
        )
        .await
        .expect("child note")
        .note;

    let script_static: &'static str = Box::leak(script.into_boxed_str());
    let base_args: &'static [&'static str] = Box::leak(vec![script_static].into_boxed_slice());
    let provider = ProviderConfig {
        command: "node",
        base_args,
        supports_authenticate: true,
        supports_mcp_config: true,
        mcp_config_flag: Some("--mcp-config"),
        ..*intent_providers::find_provider("mock").unwrap()
    };

    let js = format!(
        r"
        const fail = (what, value) => {{ throw new Error(what + ': ' + JSON.stringify(value)); }};
        try {{
        const me = await ws.workspace.details();
        if (me.parent?.id !== '{parent}' || me.parent.title !== 'Parent plan'
            || me.parent.markdownLink !== '[Parent plan](intent://local/workspace/{parent})'
            || me.children.length !== 0) fail('details lineage', me);
        const notes = await ws.crossWorkspace.listNotes('{parent}');
        if (!notes.some(n => n.id === '{parent_note}')) fail('parent notes', notes);
        const note = await ws.crossWorkspace.readNote('{parent}', '{parent_note}');
        if (note.content !== 'parent decisions') fail('parent note', note);
        const agents = await ws.crossWorkspace.listAgents('{parent}');
        if (agents.workspaceTitle !== 'Parent plan'
            || !agents.agents.some(a => a.id === '{parent_agent}')) fail('parent agents', agents);
        const convo = await ws.crossWorkspace.readConversation('{parent}', '{parent_agent}');
        if (!JSON.stringify(convo.messages).includes('parent finished the schema')) fail('parent conversation', convo);
        const sent = await ws.crossWorkspace.send('{parent}', '{parent_agent}', 'hello from the child');
        if (!sent.ok || sent.workspaceId !== '{parent}') fail('send', sent);
        const denied = async (label, expected, call) => {{
            let error = null;
            try {{ await call(); }} catch (e) {{ error = String(e); }}
            if (error === null) fail(label + ' was not denied', null);
            if (!error.includes(expected)) fail(label + ' wrong error', error);
        }};
        await denied('foreign note', 'same repository', () => ws.crossWorkspace.readNote('{other}', '{parent_note}'));
        await denied('foreign agents', 'lineage', () => ws.crossWorkspace.listAgents('{other}'));
        await denied('foreign conversation', 'lineage', () => ws.crossWorkspace.readConversation('{other}', '{other_agent}'));
        await denied('foreign send', 'lineage', () => ws.crossWorkspace.send('{other}', '{other_agent}', 'nope'));
        await denied('agent outside target', 'not found', () => ws.crossWorkspace.readConversation('{parent}', '{other_agent}'));
        await denied('send to own workspace', 'lineage', () => ws.crossWorkspace.send('{child}', '{child_agent}', 'nope'));
        await ws.note.add('{child_note}', {{ content: 'lineage checks passed' }});
        }} catch (e) {{
            await ws.note.add('{child_note}', {{ content: 'FAILED ' + String(e) }});
        }}
        return 'ok';
        ",
        parent = parent_id.0,
        parent_note = parent_note.id.0,
        parent_agent = parent_agent.0,
        other = other_id.0,
        other_agent = other_agent.0,
        child_note = child_note.id.0,
        child = child_id.0,
        child_agent = child_agent.0,
    );
    let behavior = serde_json::json!({
        "toolCall": {
            "name": "workspace_api",
            "arguments": { "code": js, "summary": "workspace lineage e2e" }
        },
        "response": "lineage checked",
    })
    .to_string();

    let mut extra_env = BTreeMap::new();
    extra_env.insert("MOCK_AGENT_BEHAVIOR".to_string(), behavior);
    let cwd_dir = common::test_tempdir("itd-agent-cwd-");
    let cwd = cwd_dir.path().to_path_buf();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&cwd);
    opts.extra_env = extra_env;

    let sink: Arc<dyn EventSink> = Arc::new(BusEventSink::new(bus.clone()));
    let manager = AgentManager::new(services.clone(), sink, 8)
        .with_mcp_bridge_exe(env!("CARGO_BIN_EXE_intentd"));
    manager
        .create_agent(
            child_agent.clone(),
            child_id.clone(),
            "Child coordinator",
            "interactive",
            cwd.clone(),
            &opts,
        )
        .await
        .expect("create_agent");
    let acp_session = manager
        .start_session(&child_agent, cwd.clone(), &provider)
        .await
        .expect("start_session");
    let block: intent_acp::session::ContentBlock =
        serde_json::from_value(serde_json::json!({ "type": "text", "text": "check lineage" }))
            .unwrap();
    let stop = manager
        .run_turn(&child_agent, &child_id, &acp_session, vec![block], None)
        .await
        .expect("run_turn");
    assert_eq!(
        serde_json::to_value(stop).unwrap(),
        serde_json::json!("end_turn")
    );

    let results = services
        .get_note(child_id.clone(), child_note.id.clone())
        .await
        .expect("child note");
    assert!(
        results.content.contains("lineage checks passed"),
        "MCP lineage checks did not finish: {}",
        results.content
    );

    // The parent agent received an attributed agent-origin message.
    let parent_session = store
        .get_agent_session_with_transcript(&parent_agent)
        .await
        .expect("parent session");
    let delivered = parent_session
        .messages
        .iter()
        .find(|m| m.content.to_string().contains("hello from the child"))
        .expect("lineage message delivered to the parent agent");
    let metadata = delivered.metadata.clone().expect("metadata");
    assert_eq!(metadata["type"], "lineage_message");
    assert_eq!(metadata["fromAgentId"], child_agent.0);
    assert_eq!(metadata["fromWorkspaceId"], child_id.0);
    assert_eq!(metadata["senderVerified"], true);
    let header = format!(
        "[MESSAGE FROM AGENT Child coordinator, workspace {} \\\"Child follow-up\\\" ({})]",
        child_id.0, child_agent.0
    );
    assert!(
        delivered.content.to_string().contains(&header),
        "sender header {header} in {}",
        delivered.content
    );

    // The parent sees the child.
    let lineage = services
        .workspace_lineage(parent_id.clone())
        .await
        .expect("parent lineage");
    assert_eq!(lineage["parent"], serde_json::Value::Null);
    assert_eq!(lineage["children"][0]["id"], child_id.0);
    assert_eq!(lineage["children"][0]["title"], "Child follow-up");

    // Lineage access is off while the calling workspace has guests: agents
    // act for the owner, so a guest must not reach the parent through them.
    let guest = intent_core::Principal {
        id: intent_core::PrincipalId::new(),
        github_user_id: None,
        login: Some("lineage-guest".to_string()),
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: now_iso(),
        updated_at: now_iso(),
        identity: None,
    };
    store
        .upsert_principal(&guest)
        .await
        .expect("guest principal");
    store
        .add_workspace_member(
            &child_id,
            &guest.id,
            intent_core::WorkspaceRole::Collaborator,
        )
        .await
        .expect("seat a guest on the child");
    let refused = services
        .cross_workspace_lineage_target(child_id.clone(), parent_id.clone())
        .await
        .expect_err("lineage reads are refused while the child has guests");
    assert!(matches!(refused, Error::Forbidden(_)), "{refused:?}");
    let refused_note = services
        .cross_workspace_list_notes(child_id.clone(), parent_id.clone())
        .await
        .expect_err("cross-repository lineage note reads are refused too");
    assert!(
        matches!(refused_note, Error::Forbidden(_)),
        "{refused_note:?}"
    );
    manager.shutdown().await;
}

/// Siblings (other children of the same parent) read each other in any
/// repository, but cannot message each other. A sibling of a deleted parent
/// and a sibling of a workspace with guests are refused.
#[intent_test_macros::daemon_test]
async fn siblings_read_each_other_but_do_not_message() {
    let Some(script) = gate() else { return };

    let db_dir = common::test_tempdir("intentd-e2e-lineage-sib-");
    let db = db_dir.path().join("intentd.db");
    let store = Store::open(&db).await.expect("open store");
    let bus = EventBus::new(store.clone());
    let ws_root = common::hermetic_workspaces_root();
    let services = Services::new_isolated(store.clone())
        .with_workspaces_root(ws_root.path().to_path_buf())
        .with_settings_registry(common::registry_with_default_provider(ws_root.path()))
        .with_event_bus(bus.clone());

    let create_child = |parent: &WorkspaceId, title: &str, repo: &str| {
        let services = services.clone();
        let parent = parent.0.clone();
        let title = title.to_string();
        let repo = repo.to_string();
        async move {
            services
                .create_workspace(
                    WorkspaceCreate {
                        title: Some(title),
                        repository_owner: Some("intent-hq".into()),
                        repository_name: Some(repo),
                        parent_workspace_id: Some(parent),
                        ..Default::default()
                    },
                    None,
                )
                .await
                .expect("create child")
                .workspace
                .id
        }
    };

    // Every workspace is in its own repository, so only lineage can admit
    // the reads.
    let parent_id = WorkspaceId::new();
    store
        .insert_workspace(&workspace(&parent_id, "Parent plan", "parent-repo"))
        .await
        .expect("insert parent");
    let me_id = create_child(&parent_id, "Sibling A", "repo-a").await;
    let sibling_id = create_child(&parent_id, "Sibling B", "repo-b").await;
    let cousin_parent = create_child(&parent_id, "Sibling C", "repo-c").await;
    let cousin_id = create_child(&cousin_parent, "Cousin", "repo-d").await;

    let sibling_note = services
        .create_note(
            sibling_id.clone(),
            NoteCreate {
                title: "Sibling spec".into(),
                content: Some("sibling decisions".into()),
                tags: None,
                parent_id: None,
            },
            None,
            None,
        )
        .await
        .expect("sibling note")
        .note;
    let new_agent = |target: WorkspaceId, name: &str| {
        let services = services.clone();
        let name = name.to_string();
        async move {
            let val = services
                .agent_create(
                    target,
                    Some(name),
                    None,
                    None,
                    None,
                    None,
                    intent_core::AgentCreateExtra::default(),
                )
                .await
                .expect("create agent");
            AgentId::from(val["agent"]["id"].as_str().unwrap())
        }
    };
    let sibling_agent = new_agent(sibling_id.clone(), "Sibling coordinator").await;
    store
        .append_agent_message(
            &sibling_agent,
            "assistant",
            &serde_json::json!("sibling shipped the parser"),
            &now_iso(),
        )
        .await
        .expect("seed sibling conversation");
    let cousin_agent = new_agent(cousin_id.clone(), "Cousin coordinator").await;
    let my_agent = new_agent(me_id.clone(), "Sibling A coordinator").await;
    // A pending entry from the caller in the sibling agent's queue: the
    // refused sibling send must not reach the queue guard, which would echo
    // the sibling's queue back.
    let _ = services.enqueue_message_for_test(
        &sibling_agent,
        "SIBLING_QUEUE_SECRET".to_string(),
        None,
        None,
        Some(serde_json::json!({ "fromAgentId": my_agent.0 })),
        false,
        intent_core::MessageOrigin::Automatic,
    );
    let my_note = services
        .create_note(
            me_id.clone(),
            NoteCreate {
                title: "Sibling results".into(),
                content: Some(String::new()),
                tags: None,
                parent_id: None,
            },
            None,
            None,
        )
        .await
        .expect("my note")
        .note;

    let script_static: &'static str = Box::leak(script.into_boxed_str());
    let base_args: &'static [&'static str] = Box::leak(vec![script_static].into_boxed_slice());
    let provider = ProviderConfig {
        command: "node",
        base_args,
        supports_authenticate: true,
        supports_mcp_config: true,
        mcp_config_flag: Some("--mcp-config"),
        ..*intent_providers::find_provider("mock").unwrap()
    };

    let js = format!(
        r"
        const fail = (what, value) => {{ throw new Error(what + ': ' + JSON.stringify(value)); }};
        try {{
        const me = await ws.workspace.details();
        if (me.parent?.id !== '{parent}' || me.children.length !== 0) fail('details lineage', me);
        const ids = (me.siblings || []).map(s => s.id);
        if (JSON.stringify(ids) !== JSON.stringify(['{sibling}', '{cousin_parent}'])) fail('details siblings', me.siblings);
        if (me.siblings[0].title !== 'Sibling B'
            || me.siblings[0].markdownLink !== '[Sibling B](intent://local/workspace/{sibling})') fail('sibling row', me.siblings[0]);
        const notes = await ws.crossWorkspace.listNotes('{sibling}');
        if (!notes.some(n => n.id === '{sibling_note}')) fail('sibling notes', notes);
        const note = await ws.crossWorkspace.readNote('{sibling}', '{sibling_note}');
        if (note.content !== 'sibling decisions') fail('sibling note', note);
        const agents = await ws.crossWorkspace.listAgents('{sibling}');
        if (agents.workspaceTitle !== 'Sibling B'
            || !agents.agents.some(a => a.id === '{sibling_agent}')) fail('sibling agents', agents);
        const convo = await ws.crossWorkspace.readConversation('{sibling}', '{sibling_agent}');
        if (!JSON.stringify(convo.messages).includes('sibling shipped the parser')) fail('sibling conversation', convo);
        const denied = async (label, expected, call) => {{
            let error = null;
            try {{ await call(); }} catch (e) {{ error = String(e); }}
            if (error === null) fail(label + ' was not denied', null);
            if (!error.includes(expected)) fail(label + ' wrong error', error);
        }};
        let sendError = null;
        let sendResult = null;
        try {{ sendResult = await ws.crossWorkspace.send('{sibling}', '{sibling_agent}', 'nope'); }} catch (e) {{ sendError = String(e); }}
        if (sendResult !== null) fail('send to sibling was answered instead of refused', sendResult?.refused === true ? 'queue refusal' : 'result');
        if (!sendError.includes('lineage')) fail('send to sibling wrong error', sendError);
        if (sendError.includes('SIBLING_QUEUE_SECRET') || sendError.includes('pendingMessageId')) fail('send to sibling leaked the queue', null);
        await denied('cousin agents', 'lineage', () => ws.crossWorkspace.listAgents('{cousin}'));
        await denied('cousin note', 'same repository', () => ws.crossWorkspace.listNotes('{cousin}'));
        await denied('cousin conversation', 'lineage', () => ws.crossWorkspace.readConversation('{cousin}', '{cousin_agent}'));
        await ws.note.add('{my_note}', {{ content: 'sibling checks passed' }});
        }} catch (e) {{
            await ws.note.add('{my_note}', {{ content: 'FAILED ' + String(e) }});
        }}
        return 'ok';
        ",
        parent = parent_id.0,
        sibling = sibling_id.0,
        cousin_parent = cousin_parent.0,
        cousin = cousin_id.0,
        cousin_agent = cousin_agent.0,
        sibling_note = sibling_note.id.0,
        sibling_agent = sibling_agent.0,
        my_note = my_note.id.0,
    );
    let behavior = serde_json::json!({
        "toolCall": {
            "name": "workspace_api",
            "arguments": { "code": js, "summary": "workspace sibling e2e" }
        },
        "response": "siblings checked",
    })
    .to_string();

    let mut extra_env = BTreeMap::new();
    extra_env.insert("MOCK_AGENT_BEHAVIOR".to_string(), behavior);
    let cwd_dir = common::test_tempdir("itd-agent-cwd-");
    let cwd = cwd_dir.path().to_path_buf();
    let mut opts = SpawnOptions::new(&provider);
    opts.cwd = Some(&cwd);
    opts.extra_env = extra_env;

    let sink: Arc<dyn EventSink> = Arc::new(BusEventSink::new(bus.clone()));
    let manager = AgentManager::new(services.clone(), sink, 8)
        .with_mcp_bridge_exe(env!("CARGO_BIN_EXE_intentd"));
    manager
        .create_agent(
            my_agent.clone(),
            me_id.clone(),
            "Sibling A coordinator",
            "interactive",
            cwd.clone(),
            &opts,
        )
        .await
        .expect("create_agent");
    let acp_session = manager
        .start_session(&my_agent, cwd.clone(), &provider)
        .await
        .expect("start_session");
    let block: intent_acp::session::ContentBlock =
        serde_json::from_value(serde_json::json!({ "type": "text", "text": "check siblings" }))
            .unwrap();
    let stop = manager
        .run_turn(&my_agent, &me_id, &acp_session, vec![block], None)
        .await
        .expect("run_turn");
    assert_eq!(
        serde_json::to_value(stop).unwrap(),
        serde_json::json!("end_turn")
    );
    let results = services
        .get_note(me_id.clone(), my_note.id.clone())
        .await
        .expect("my note");
    assert!(
        results.content.contains("sibling checks passed"),
        "MCP sibling checks did not finish: {}",
        results.content
    );
    manager.shutdown().await;

    // Nothing reached the sibling agent.
    let sibling_session = store
        .get_agent_session_with_transcript(&sibling_agent)
        .await
        .expect("sibling session");
    assert!(
        !sibling_session
            .messages
            .iter()
            .any(|m| m.content.to_string().contains("nope")),
        "a sibling send must not deliver"
    );

    // Each sibling lists the others, oldest first; the parent has none.
    let lineage = services
        .workspace_lineage(sibling_id.clone())
        .await
        .expect("sibling lineage");
    let ids = |v: &serde_json::Value| {
        v.as_array()
            .expect("array")
            .iter()
            .map(|r| r["id"].as_str().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        ids(&lineage["siblings"]),
        vec![me_id.0.clone(), cousin_parent.0.clone()]
    );
    let parent_lineage = services
        .workspace_lineage(parent_id.clone())
        .await
        .expect("parent lineage");
    assert_eq!(parent_lineage["siblings"], serde_json::json!([]));

    // An unknown target gets the same read refusal as a visible stranger.
    let unknown = WorkspaceId::new();
    let unknown_refusal = services
        .cross_workspace_lineage_target(me_id.clone(), unknown.clone())
        .await
        .expect_err("an unknown target is refused");
    let stranger_refusal = services
        .cross_workspace_lineage_target(me_id.clone(), cousin_id.clone())
        .await
        .expect_err("a cousin is refused");
    match (&unknown_refusal, &stranger_refusal) {
        (Error::NotFound(unknown_msg), Error::NotFound(stranger_msg)) => assert_eq!(
            unknown_msg.replace(&unknown.0, "<id>"),
            stranger_msg.replace(&cousin_id.0, "<id>"),
            "reads must not tell an unknown workspace from an unrelated one"
        ),
        other => panic!("expected two NotFound refusals, got {other:?}"),
    }

    // Siblings of a deleted parent are no longer related.
    let doomed_id = WorkspaceId::new();
    store
        .insert_workspace(&workspace(&doomed_id, "Short-lived parent", "doomed-repo"))
        .await
        .expect("insert doomed parent");
    let orphan_a = create_child(&doomed_id, "Orphan A", "repo-oa").await;
    let orphan_b = create_child(&doomed_id, "Orphan B", "repo-ob").await;
    services
        .cross_workspace_lineage_target(orphan_a.clone(), orphan_b.clone())
        .await
        .expect("siblings of a live parent are readable");
    store
        .delete_workspace(&doomed_id)
        .await
        .expect("delete the parent");
    let refused = services
        .cross_workspace_lineage_target(orphan_a.clone(), orphan_b.clone())
        .await
        .expect_err("siblings of a deleted parent are refused");
    assert!(matches!(refused, Error::NotFound(_)), "{refused:?}");
    services
        .cross_workspace_list_notes(orphan_a.clone(), orphan_b.clone())
        .await
        .expect_err("note reads between orphans are refused too");
    let orphan_lineage = services
        .workspace_lineage(orphan_a.clone())
        .await
        .expect("orphan lineage");
    assert_eq!(orphan_lineage["siblings"], serde_json::json!([]));

    // Sibling access is off while the calling workspace has guests.
    let guest = intent_core::Principal {
        id: intent_core::PrincipalId::new(),
        github_user_id: None,
        login: Some("sibling-guest".to_string()),
        display_name: None,
        avatar_url: None,
        is_primary: false,
        created_at: now_iso(),
        updated_at: now_iso(),
        identity: None,
    };
    store
        .upsert_principal(&guest)
        .await
        .expect("guest principal");
    store
        .add_workspace_member(&me_id, &guest.id, intent_core::WorkspaceRole::Collaborator)
        .await
        .expect("seat a guest on sibling A");
    let refused = services
        .cross_workspace_lineage_target(me_id.clone(), sibling_id.clone())
        .await
        .expect_err("sibling reads are refused while the caller has guests");
    assert!(matches!(refused, Error::Forbidden(_)), "{refused:?}");
    let refused_note = services
        .cross_workspace_list_notes(me_id.clone(), sibling_id.clone())
        .await
        .expect_err("sibling note reads are refused too");
    assert!(
        matches!(refused_note, Error::Forbidden(_)),
        "{refused_note:?}"
    );
}
