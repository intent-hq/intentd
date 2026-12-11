//! Domain writes that append their events in their own transaction
//! ([`TxEvents`]), on both backends: the events commit with the row or not
//! at all, are built from the write's committed outcome, and only a commit
//! hands them off. Adopters: the browser tab writes, the agent session
//! metadata edit, the attention clears and surfacing.
use std::sync::{Arc, Mutex};

use intent_core::{
    AgentId, AgentSession, AgentStatus, BrowserTabInput, ClientId, Error, Event, EventActor,
    Workspace, WorkspaceId,
};
use intent_store::{
    AttentionRequestState, CommittedEvents, EventLink, EventSeq, MetadataEdit, NewEvent, Store,
    TxEvents,
};
use serde_json::{json, Value};

use crate::harness::parity_test;

const WS: &str = "ws-tx-events";

fn ws() -> WorkspaceId {
    WorkspaceId(WS.into())
}

fn event(event_type: &str, data: Value) -> NewEvent {
    NewEvent {
        workspace_id: ws(),
        timestamp: "2026-11-29T00:00:00Z".into(),
        event_type: event_type.into(),
        actor: EventActor::default(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data,
    }
}

async fn seed_workspace(store: &Store) {
    store
        .insert_workspace(&Workspace {
            id: ws(),
            title: "tx events".into(),
            branch: "main".into(),
            created_at: "2026-11-29T00:00:00Z".into(),
            updated_at: "2026-11-29T00:00:00Z".into(),
            ..Workspace::default()
        })
        .await
        .expect("seed the workspace");
}

async fn seed_agent(store: &Store, metadata: Option<Value>) -> AgentId {
    seed_workspace(store).await;
    let agent = AgentId("agent-tx".into());
    store
        .insert_agent_session(&AgentSession {
            id: agent.clone(),
            workspace_id: ws(),
            name: "tx".into(),
            status: AgentStatus::Idle,
            created_at: "2026-11-29T00:00:00Z".into(),
            updated_at: "2026-11-29T00:00:00Z".into(),
            metadata,
            ..AgentSession::default()
        })
        .await
        .expect("seed the agent");
    agent
}

/// Records every hand-off.
#[derive(Default)]
struct Recorder(Mutex<Vec<Vec<(Event, EventSeq)>>>);

impl CommittedEvents for Recorder {
    fn committed(&self, events: &[(Event, EventLink)]) {
        let seqs = events.iter().map(|(e, link)| (e.clone(), link.seq));
        self.0.lock().unwrap().push(seqs.collect());
    }
}

impl Recorder {
    fn types(&self) -> Vec<Vec<String>> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .map(|call| call.iter().map(|(e, _)| e.event_type.clone()).collect())
            .collect()
    }
}

/// The event types logged for the test workspace, in seq order.
async fn logged(store: &Store) -> Vec<String> {
    store
        .events_after(0, -1)
        .await
        .unwrap()
        .into_iter()
        .filter(|(e, _)| e.workspace_id == ws())
        .map(|(e, _)| e.event_type)
        .collect()
}

async fn client(store: &Store, id: &str) -> ClientId {
    let client = ClientId::from_string(id);
    store
        .upsert_client(
            &client,
            Some(id),
            None,
            &intent_core::ClientHostInfo::default(),
        )
        .await
        .expect("seed a client");
    client
}

fn tab(tab_id: &str, url: &str, owner: Option<&str>) -> BrowserTabInput {
    serde_json::from_value(json!({
        "tabId": tab_id,
        "workspaceId": WS,
        "url": url,
        "ownerAgentId": owner,
        "visibility": "visible",
    }))
    .unwrap()
}

parity_test!(a_tab_write_appends_events_built_from_its_outcome, |store| {
    seed_workspace(&store).await;
    let host = client(&store, "desktop-host").await;
    let recorder = Arc::new(Recorder::default());
    let build = |outcome: &intent_core::BrowserTabUpsertOutcome| {
        Ok(match outcome {
            intent_core::BrowserTabUpsertOutcome::Unchanged(_) => Vec::new(),
            other => vec![event("test:tab", json!({ "url": other.tab().url }))],
        })
    };
    store
        .upsert_browser_tab_with_events(
            &host,
            tab("t1", "https://one", None),
            TxEvents::new(&build, recorder.clone()),
        )
        .await
        .expect("open the tab");
    store
        .upsert_browser_tab_with_events(
            &host,
            tab("t1", "https://one", None),
            TxEvents::new(&build, recorder.clone()),
        )
        .await
        .expect("an unchanged report");
    assert_eq!(recorder.types(), vec![vec!["test:tab".to_string()]]);
    assert_eq!(
        logged(&store).await,
        ["test:tab"],
        "one event, for the change"
    );

    // A build error rolls the write back: no row change, no event.
    let refuse = |_: &intent_core::BrowserTabUpsertOutcome| -> intent_core::Result<Vec<NewEvent>> {
        Err(Error::InvalidParams("refused".into()))
    };
    let refused = store
        .upsert_browser_tab_with_events(
            &host,
            tab("t1", "https://two", None),
            TxEvents::new(&refuse, recorder.clone()),
        )
        .await;
    assert!(
        matches!(refused, Err(Error::InvalidParams(_))),
        "{refused:?}"
    );
    assert_eq!(
        store.get_browser_tab("t1").await.unwrap().unwrap().url,
        "https://one",
        "the refused write rolled back"
    );
    assert_eq!(logged(&store).await, ["test:tab"]);
});

parity_test!(
    claimed_tabs_move_only_while_the_target_is_the_pin,
    |store| {
        let agent = seed_agent(&store, None).await;
        let first = client(&store, "desktop-first").await;
        let pinned = client(&store, "desktop-pinned").await;
        let stale = client(&store, "desktop-stale").await;
        store
            .upsert_browser_tab(&first, tab("t-claimed", "https://c", Some(agent.as_str())))
            .await
            .unwrap();
        store
            .set_workspace_browser_client(&ws(), Some(&pinned))
            .await
            .unwrap();

        let moved = store
            .reassign_claimed_browser_tabs_to_pin(&ws(), &stale, None)
            .await
            .unwrap();
        assert!(moved.is_empty(), "a host that is not the pin moves nothing");
        let moved = store
            .reassign_claimed_browser_tabs_to_pin(&ws(), &pinned, None)
            .await
            .unwrap();
        assert_eq!(moved.len(), 1, "the pin takes the claimed tab");
        assert_eq!(
            store
                .get_browser_tab("t-claimed")
                .await
                .unwrap()
                .unwrap()
                .host_client_id,
            pinned
        );
    }
);

parity_test!(
    a_metadata_edit_reads_and_writes_in_one_transaction,
    |store| {
        let agent = seed_agent(&store, Some(json!({ "sibling": 1, "list": ["a"] }))).await;
        let recorder = Arc::new(Recorder::default());

        // Declined: nothing written, nothing appended.
        let declined = store
            .edit_agent_session_metadata(
                &ws(),
                &agent,
                "2026-11-29T01:00:00Z",
                &|_| Ok(None),
                Some(recorder.clone()),
            )
            .await
            .unwrap();
        assert!(declined.is_none());

        // An error from the edit rolls back.
        let failed = store
            .edit_agent_session_metadata(
                &ws(),
                &agent,
                "2026-11-29T01:00:00Z",
                &|_| Err(Error::InvalidParams("no".into())),
                Some(recorder.clone()),
            )
            .await;
        assert!(matches!(failed, Err(Error::InvalidParams(_))), "{failed:?}");

        // The edit sees the stored document and extends it; siblings stay.
        let append = |metadata: Option<&Value>| {
            let mut list = metadata.unwrap()["list"].as_array().unwrap().clone();
            list.push(json!("b"));
            Ok(Some(MetadataEdit {
                writes: vec![("list".into(), Value::Array(list.clone()))],
                events: vec![event("test:metadata", json!({ "list": list }))],
            }))
        };
        store
            .edit_agent_session_metadata(
                &ws(),
                &agent,
                "2026-11-29T01:00:00Z",
                &append,
                Some(recorder.clone()),
            )
            .await
            .unwrap()
            .expect("written");
        store
            .edit_agent_session_metadata(&ws(), &agent, "2026-11-29T01:00:01Z", &append, None)
            .await
            .unwrap()
            .expect("written without appending");
        let session = store.get_agent_session_summary(&agent).await.unwrap();
        assert_eq!(
            session.metadata,
            Some(json!({ "sibling": 1, "list": ["a", "b", "b"] })),
            "both edits applied to the stored document"
        );
        assert_eq!(recorder.types(), vec![vec!["test:metadata".to_string()]]);
        assert_eq!(
            logged(&store).await,
            ["test:metadata"],
            "only the appending edit logged"
        );

        let missing = store
            .edit_agent_session_metadata(&ws(), &AgentId("nobody".into()), "t", &append, None)
            .await;
        assert!(matches!(missing, Err(Error::NotFound(_))), "{missing:?}");
    }
);

parity_test!(
    attention_surfacing_appends_only_for_the_current_request,
    |store| {
        let agent = seed_agent(&store, None).await;
        let recorder = Arc::new(Recorder::default());
        let build = |state: &AttentionRequestState| {
            Ok(if *state == AttentionRequestState::Current {
                vec![event("test:surfaced", json!({}))]
            } else {
                Vec::new()
            })
        };
        let surface = |at: &'static str| {
            let (store, agent, recorder) = (store.clone(), agent.clone(), recorder.clone());
            async move {
                store
                    .surface_attention_request(&ws(), &agent, at, TxEvents::new(&build, recorder))
                    .await
                    .unwrap()
            }
        };
        assert_eq!(surface("t1").await, AttentionRequestState::Cleared);
        store
            .set_attention_request(&ws(), &agent, "blocker", "stuck", "t1")
            .await
            .unwrap();
        assert_eq!(surface("t1").await, AttentionRequestState::Current);
        store
            .set_attention_request(&ws(), &agent, "blocker", "stuck again", "t2")
            .await
            .unwrap();
        assert_eq!(surface("t1").await, AttentionRequestState::Superseded);
        assert_eq!(
            logged(&store).await,
            ["test:surfaced"],
            "only the current request surfaced"
        );

        // The clear appends its event only when it cleared something.
        let cleared = |cleared: &bool| {
            Ok(if *cleared {
                vec![event("test:cleared", json!({}))]
            } else {
                Vec::new()
            })
        };
        for _ in 0..2 {
            store
                .clear_attention_request_with_events(
                    &ws(),
                    &agent,
                    "t3",
                    TxEvents::new(&cleared, recorder.clone()),
                )
                .await
                .unwrap();
        }
        assert_eq!(surface("t2").await, AttentionRequestState::Cleared);
        assert_eq!(logged(&store).await, ["test:surfaced", "test:cleared"]);
    }
);

parity_test!(
    a_claim_refuses_a_pin_moved_since_it_chose_its_host,
    |store| {
        let agent = seed_agent(&store, None).await;
        let first = client(&store, "desktop-first").await;
        let old_pin = client(&store, "desktop-old").await;
        let new_pin = client(&store, "desktop-new").await;
        store
            .upsert_browser_tab(&first, tab("t-claim", "https://c", None))
            .await
            .unwrap();
        store
            .set_workspace_browser_client(&ws(), Some(&new_pin))
            .await
            .unwrap();
        let recorder = Arc::new(Recorder::default());
        let build = |moved: &Option<(intent_core::BrowserTab, Value)>| {
            Ok(moved
                .iter()
                .map(|_| event("test:claimed", json!({})))
                .collect())
        };

        // Chosen by the old pin: refused, nothing written or appended.
        let refused = store
            .reassign_browser_tab_host_with_events(
                "t-claim",
                &old_pin,
                Some(&agent),
                Some(&old_pin),
                TxEvents::new(&build, recorder.clone()),
            )
            .await;
        assert!(
            matches!(refused, Err(Error::Conflict { .. })),
            "{refused:?}"
        );
        let tab_now = store.get_browser_tab("t-claim").await.unwrap().unwrap();
        assert_eq!(
            tab_now.host_client_id, first,
            "the refused claim wrote nothing"
        );
        assert!(logged(&store).await.is_empty());

        // Chosen by the stored pin: the claim lands with its event.
        store
            .reassign_browser_tab_host_with_events(
                "t-claim",
                &new_pin,
                Some(&agent),
                Some(&new_pin),
                TxEvents::new(&build, recorder.clone()),
            )
            .await
            .unwrap()
            .expect("moved");
        let tab_now = store.get_browser_tab("t-claim").await.unwrap().unwrap();
        assert_eq!(tab_now.host_client_id, new_pin);
        assert_eq!(logged(&store).await, ["test:claimed"]);
    }
);
