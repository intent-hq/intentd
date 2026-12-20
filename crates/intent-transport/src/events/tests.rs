//! Unit tests for the pure `events.` fast-path helpers.

use super::*;
use intent_core::{ActorType, Event, EventActor, WorkspaceId};
use serde_json::json;

fn parse(s: &str) -> Value {
    serde_json::from_str(s).unwrap()
}

#[test]
fn classify_routes_subscribe_and_unsubscribe() {
    let sub = parse(
        r#"{"jsonrpc":"2.0","id":1,"method":"events.subscribe","params":{"eventTypes":["note:*"]}}"#,
    );
    assert!(matches!(classify(&sub), Some(FastPath::Subscribe { .. })));

    let unsub = parse(
        r#"{"jsonrpc":"2.0","id":2,"method":"events.unsubscribe","params":{"subscriptionId":"ws-sub-1"}}"#,
    );
    assert!(matches!(
        classify(&unsub),
        Some(FastPath::Unsubscribe { .. })
    ));
}

#[test]
fn classify_falls_through_for_non_events_and_bad_envelope() {
    // Non-events method.
    assert!(classify(&parse(r#"{"jsonrpc":"2.0","id":1,"method":"note.list"}"#)).is_none());
    // Wrong jsonrpc version.
    assert!(classify(&parse(
        r#"{"jsonrpc":"1.0","id":1,"method":"events.subscribe"}"#
    ))
    .is_none());
    // Bad id type (object) → fall through so the dispatcher returns -32600.
    assert!(classify(&parse(
        r#"{"jsonrpc":"2.0","id":{},"method":"events.subscribe"}"#
    ))
    .is_none());
    // Not an object.
    assert!(classify(&parse("[]")).is_none());
}

#[test]
fn classify_notification_has_no_id() {
    let notif =
        parse(r#"{"jsonrpc":"2.0","method":"events.subscribe","params":{"eventTypes":["a"]}}"#);
    match classify(&notif) {
        Some(FastPath::Subscribe { id, .. }) => {
            assert!(!id.present);
            assert_eq!(id.echo, Value::Null);
        }
        _ => panic!("expected subscribe"),
    }

    // Explicit null id is "present" and echoes null.
    let null_id = parse(
        r#"{"jsonrpc":"2.0","id":null,"method":"events.subscribe","params":{"eventTypes":["a"]}}"#,
    );
    match classify(&null_id) {
        Some(FastPath::Subscribe { id, .. }) => {
            assert!(id.present);
            assert_eq!(id.echo, Value::Null);
        }
        _ => panic!("expected subscribe"),
    }
}

#[test]
fn subscribe_params_validation() {
    let ok =
        parse(r#"{"eventTypes":["note:*","agent:idle"],"workspaceId":"ws-1","replaceGroup":"g"}"#);
    let p = parse_subscribe_params(ok.as_object().unwrap()).unwrap();
    assert_eq!(p.event_types, vec!["note:*", "agent:idle"]);
    assert_eq!(p.workspace_id.as_deref(), Some("ws-1"));
    assert_eq!(p.replace_group.as_deref(), Some("g"));

    // Empty / missing / non-array → error.
    for bad in [r#"{"eventTypes":[]}"#, r"{}", r#"{"eventTypes":"note:*"}"#] {
        let v = parse(bad);
        let err = parse_subscribe_params(v.as_object().unwrap()).unwrap_err();
        assert!(err.contains("non-empty array"));
    }
}

#[test]
fn unsubscribe_id_validation() {
    let ok = parse(r#"{"subscriptionId":"ws-sub-3"}"#);
    assert_eq!(
        parse_unsubscribe_id(ok.as_object().unwrap()).unwrap(),
        "ws-sub-3"
    );
    for bad in [r"{}", r#"{"subscriptionId":""}"#] {
        let v = parse(bad);
        let err = parse_unsubscribe_id(v.as_object().unwrap()).unwrap_err();
        assert!(err.contains("subscriptionId is required"));
    }
}

#[test]
fn next_subscription_id_is_monotonic_and_prefixed() {
    let a = next_subscription_id();
    let b = next_subscription_id();
    assert!(a.starts_with("ws-sub-"));
    assert!(b.starts_with("ws-sub-"));
    let na: u64 = a.trim_start_matches("ws-sub-").parse().unwrap();
    let nb: u64 = b.trim_start_matches("ws-sub-").parse().unwrap();
    assert_eq!(nb, na + 1);
}

#[test]
fn error_frame_tags_invalid_params_with_data_code() {
    // -32602 carries the machine-readable discriminator (PROTOCOL §3.3).
    let v = parse(&error_frame(
        &json!(7),
        -32602,
        "eventTypes must be a non-empty array",
    ));
    assert_eq!(v["error"]["code"], json!(-32602));
    assert_eq!(
        v["error"]["message"],
        "eventTypes must be a non-empty array"
    );
    assert_eq!(v["error"]["data"]["code"], "invalid-params");

    // Other codes stay data-less.
    for code in [-32600, -32601, -32603, -32001] {
        let v = parse(&error_frame(&json!(1), code, "boom"));
        assert_eq!(v["error"]["code"], json!(code));
        assert!(v["error"].get("data").is_none(), "no data for {code}: {v}");
    }
}

#[test]
fn event_notification_envelope_matches_protocol() {
    let event = Event {
        id: "evt-789".to_string(),
        workspace_id: WorkspaceId::from("ws-abc"),
        timestamp: "2026-06-17T04:35:04.055Z".to_string(),
        event_type: "note:updated".to_string(),
        actor: EventActor {
            actor_type: ActorType::Agent,
            id: Some("agent-123".to_string()),
            name: Some("Coordinator".to_string()),
            ..Default::default()
        },
        session_id: Some("sess-ignored".to_string()),
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: serde_json::json!({ "noteId": "spec", "action": "update" }),
    };
    let frame = build_event_notification("ws-sub-1", &event);
    let v: Value = serde_json::from_str(&frame).unwrap();
    assert_eq!(v["jsonrpc"], "2.0");
    assert_eq!(v["method"], "events.event");
    assert_eq!(v["params"]["subscriptionId"], "ws-sub-1");
    let ev = &v["params"]["event"];
    assert_eq!(ev["type"], "note:updated");
    assert_eq!(ev["workspaceId"], "ws-abc");
    assert_eq!(ev["id"], "evt-789");
    assert_eq!(ev["timestamp"], "2026-06-17T04:35:04.055Z");
    assert_eq!(ev["actor"]["type"], "agent");
    assert_eq!(ev["actor"]["id"], "agent-123");
    assert_eq!(ev["data"]["noteId"], "spec");
    // §6.3: the event object carries exactly type/workspaceId/id/timestamp/actor/data.
    assert!(ev.get("sessionId").is_none());
    let keys: Vec<&String> = ev.as_object().unwrap().keys().collect();
    assert_eq!(keys.len(), 6);
}

/// Multiplayer w3 fan-out: a REAL `events.subscribe` through
/// [`crate::conn::handle_fast_path`] under a non-administrator caller may
/// name owner-only patterns, but the forwarder only ever emits allowlisted
/// types — including the `client:*` pair the transport's reverse registry
/// publishes, which is why those two live in the taxonomy. The same frame
/// under the administrator delivers everything it named.
mod collaborator_fan_out {
    use std::collections::HashSet;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use futures::future::BoxFuture;
    use intent_core::events::{
        AGENT_QUEUE_PROCESSING, AGENT_QUEUE_UPDATED, CLIENT_CONNECTED, NOTE_UPDATED, TERMINAL_DATA,
        WORKSPACE_UPDATED,
    };
    use intent_core::{
        ActorType, AgentId, Caller, Error, EventActor, PrincipalId, Workspace, WorkspaceApi,
        WorkspaceId, FROM_PRINCIPAL_ID_KEY, QUEUE_AUTHOR_UNKNOWN_HUMAN_KEY,
    };
    use intent_services::EventBus;
    use intent_store::{NewEvent, Store};
    use serde_json::{json, Value};

    use crate::conn::{handle_fast_path, outbound_channel, ConnSubs, OutboundReceiver};
    use crate::events::classify;

    /// `workspace.get` stand-in: `Ok` for the workspaces in `members`,
    /// `NotFound` otherwise — the shape the service layer answers a
    /// collaborator with. Shared so a test can revoke membership mid-stream.
    struct MembershipApi {
        members: Arc<Mutex<HashSet<String>>>,
        /// The subscriber's durable host role; `None` answers as unavailable.
        role: Option<intent_core::HostRole>,
    }

    impl WorkspaceApi for MembershipApi {
        fn principal_host_role(
            &self,
            principal_id: PrincipalId,
        ) -> BoxFuture<'_, intent_core::Result<intent_core::HostRole>> {
            let _ = principal_id;
            let role = self.role;
            Box::pin(async move {
                role.ok_or_else(|| Error::Forbidden("host authority unavailable".into()))
            })
        }

        fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, intent_core::Result<Workspace>> {
            let allowed = self.members.lock().unwrap().contains(id.as_str());
            // `manage-*` and `view-*` workspaces report the caller's
            // management authority; others report no membership.
            let membership = ["manage-", "view-"]
                .iter()
                .position(|prefix| id.as_str().starts_with(prefix))
                .map(|kind| intent_core::WorkspaceMembership {
                    can_manage: kind == 0,
                    owner_principal_id: None,
                    my_role: Some(if kind == 0 {
                        intent_core::WorkspaceRole::Manager
                    } else {
                        intent_core::WorkspaceRole::Collaborator
                    }),
                    member_count: 2,
                    open_invite_count: 0,
                });
            Box::pin(async move {
                if allowed {
                    Ok(Workspace {
                        id,
                        membership,
                        ..intent_core::chief_workspace()
                    })
                } else {
                    Err(Error::NotFound(format!("workspace {id}")))
                }
            })
        }
    }

    fn event(event_type: &str, workspace_id: &str) -> NewEvent {
        event_with(event_type, workspace_id, json!({}))
    }

    fn event_with(event_type: &str, workspace_id: &str, data: Value) -> NewEvent {
        NewEvent {
            workspace_id: WorkspaceId::from(workspace_id),
            timestamp: intent_core::now_iso(),
            event_type: event_type.to_string(),
            actor: EventActor {
                actor_type: ActorType::System,
                id: Some("system".to_string()),
                ..Default::default()
            },
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data,
        }
    }

    /// Collect `(type, workspaceId)` of every `events.event` frame on the
    /// bulk lane until it stays quiet for a short window.
    async fn delivered(rx: &mut OutboundReceiver) -> Vec<(String, String)> {
        let mut out = Vec::new();
        while let Ok(Some(frame)) = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(300)),
            rx.bulk.recv(),
        )
        .await
        {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(v["method"], "events.event");
            let ev = &v["params"]["event"];
            out.push((
                ev["type"].as_str().unwrap().to_string(),
                ev["workspaceId"].as_str().unwrap_or_default().to_string(),
            ));
        }
        out
    }

    async fn delivered_types(rx: &mut OutboundReceiver) -> Vec<String> {
        delivered(rx).await.into_iter().map(|(t, _)| t).collect()
    }

    struct Harness {
        bus: EventBus,
        rx: OutboundReceiver,
        subs: ConnSubs,
        members: Arc<Mutex<HashSet<String>>>,
        subscription_id: String,
        _dir: tempfile::TempDir,
    }

    /// Subscribe through the real fast path under `caller`, with `members`
    /// as the caller's member workspaces.
    async fn subscribe(caller: Caller, members: &[&str], params: Value) -> Harness {
        subscribe_as(caller, None, members, params).await
    }

    /// [`subscribe`] with the durable host role the services report.
    async fn subscribe_as(
        caller: Caller,
        role: Option<intent_core::HostRole>,
        members: &[&str],
        params: Value,
    ) -> Harness {
        let dir = tempfile::Builder::new()
            .prefix("intent-transport-collab-fanout-")
            .tempdir()
            .unwrap();
        let store = Store::open(&dir.path().join("bus.db")).await.unwrap();
        let bus = EventBus::new(store);
        let members = Arc::new(Mutex::new(
            members
                .iter()
                .map(|s| (*s).to_string())
                .collect::<HashSet<_>>(),
        ));
        let api: Arc<dyn WorkspaceApi> = Arc::new(MembershipApi {
            members: Arc::clone(&members),
            role,
        });
        let (out_tx, mut rx) = outbound_channel();
        let mut subs = ConnSubs::default();

        let frame = json!({"jsonrpc":"2.0","id":1,"method":"events.subscribe", "params": params});
        let fast = classify(&frame).expect("classifies as events.subscribe");
        let bus_ref = &bus;
        let out_ref = &out_tx;
        let subs_ref = &mut subs;
        let api_ref = &api;
        let accepted = crate::context::with_request_context(true, Some(caller), async move {
            handle_fast_path(fast, api_ref, bus_ref, out_ref, subs_ref).await
        })
        .await;
        assert!(accepted);
        let reply: Value = serde_json::from_str(&rx.priority.recv().await.unwrap()).unwrap();
        let subscription_id = reply["result"]["subscriptionId"]
            .as_str()
            .unwrap_or_else(|| {
                panic!("a subscription id is returned whatever the patterns: {reply}")
            })
            .to_string();
        Harness {
            bus,
            rx,
            subs,
            members,
            subscription_id,
            _dir: dir,
        }
    }

    fn unshare(workspace_id: &str, principal_id: &str) -> NewEvent {
        event_with(
            WORKSPACE_UPDATED,
            workspace_id,
            json!({ "changes": { "members": true, "removedPrincipalId": principal_id } }),
        )
    }

    async fn subscribe_and_publish(caller: Caller) -> Vec<String> {
        let mut h = subscribe(
            caller,
            &["ws-1"],
            json!({"eventTypes":["client:*","terminal:data","note:*"]}),
        )
        .await;
        // The transport's own `client:*` emit is a transient global event;
        // the other two are persisted through the writer task.
        let _ = h.bus.publish_transient(&event(CLIENT_CONNECTED, ""));
        h.bus.publish(&event(TERMINAL_DATA, "ws-1")).await.unwrap();
        h.bus.publish(&event(NOTE_UPDATED, "ws-1")).await.unwrap();
        let types = delivered_types(&mut h.rx).await;
        drop(h.subs);
        types
    }

    /// Delivery-time membership: an unscoped `note:*` subscription under a
    /// guest who is a member of `ws-1` only never carries `ws-2` events; a
    /// mid-stream unshare of `ws-1` stops delivery even though the
    /// subscription's own patterns exclude `workspace:updated`.
    #[tokio::test]
    async fn non_member_workspaces_are_filtered_at_delivery_and_removal_tears_down() {
        let principal_id = PrincipalId::new();
        let guest = Caller::Wire {
            principal_id: principal_id.clone(),
            host_role: intent_core::HostRole::Guest,
        };
        let mut h = subscribe(guest, &["ws-1"], json!({"eventTypes":["note:*"]})).await;
        h.bus.publish(&event(NOTE_UPDATED, "ws-2")).await.unwrap();
        h.bus.publish(&event(NOTE_UPDATED, "ws-1")).await.unwrap();
        h.bus.publish(&event(NOTE_UPDATED, "ws-2")).await.unwrap();
        assert_eq!(
            delivered(&mut h.rx).await,
            vec![(NOTE_UPDATED.to_string(), "ws-1".to_string())]
        );

        // Owner removes the guest: the service layer drops the membership
        // row and publishes the unshare marker (`workspace_members_remove_op`).
        h.members.lock().unwrap().remove("ws-1");
        h.bus
            .publish(&event_with(
                WORKSPACE_UPDATED,
                "ws-1",
                json!({ "changes": { "members": true, "removedPrincipalId": principal_id.as_str() } }),
            ))
            .await
            .unwrap();
        // Let the side subscription observe the unshare before the next
        // matched event (the cached `ws-1` verdict would otherwise still be
        // within its TTL).
        tokio::time::sleep(Duration::from_millis(200)).await;
        h.bus.publish(&event(NOTE_UPDATED, "ws-1")).await.unwrap();
        assert!(
            delivered(&mut h.rx).await.is_empty(),
            "no delivery after removal"
        );
        drop(h.subs);
    }

    /// Own unshare ends a subscription scoped to that `workspaceId` (like
    /// the scoped collection channels), while a global subscription stays
    /// alive for the subscriber's other member workspaces.
    #[tokio::test]
    async fn own_unshare_ends_a_scoped_subscription_but_not_a_global_one() {
        let principal_id = PrincipalId::new();
        let guest = Caller::Wire {
            principal_id: principal_id.clone(),
            host_role: intent_core::HostRole::Guest,
        };
        let mut scoped = subscribe(
            guest.clone(),
            &["ws-1", "ws-2"],
            json!({"eventTypes":["note:*"], "workspaceId":"ws-1"}),
        )
        .await;
        scoped
            .bus
            .publish(&event(NOTE_UPDATED, "ws-1"))
            .await
            .unwrap();
        assert_eq!(
            delivered(&mut scoped.rx).await,
            vec![(NOTE_UPDATED.to_string(), "ws-1".to_string())]
        );
        scoped
            .bus
            .publish(&unshare("ws-1", "someone-else"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            scoped.subs.forwarder_finished(&scoped.subscription_id),
            Some(false),
            "another member's unshare leaves the scoped stream live"
        );
        scoped.members.lock().unwrap().remove("ws-1");
        scoped
            .bus
            .publish(&unshare("ws-1", principal_id.as_str()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            scoped.subs.forwarder_finished(&scoped.subscription_id),
            Some(true),
            "own unshare ends the scoped stream"
        );
        drop(scoped.subs);

        let mut global =
            subscribe(guest, &["ws-1", "ws-2"], json!({"eventTypes":["note:*"]})).await;
        global.members.lock().unwrap().remove("ws-1");
        global
            .bus
            .publish(&unshare("ws-1", principal_id.as_str()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        global
            .bus
            .publish(&event(NOTE_UPDATED, "ws-1"))
            .await
            .unwrap();
        global
            .bus
            .publish(&event(NOTE_UPDATED, "ws-2"))
            .await
            .unwrap();
        assert_eq!(
            delivered(&mut global.rx).await,
            vec![(NOTE_UPDATED.to_string(), "ws-2".to_string())],
            "the global stream keeps delivering the other member workspace"
        );
        assert_eq!(
            global.subs.forwarder_finished(&global.subscription_id),
            Some(false)
        );
        drop(global.subs);
    }

    /// The removed member's own unshare event is its final notification when
    /// its patterns include `workspace:updated`; another member's unshare
    /// of the same workspace is an ordinary update to a still-member.
    #[tokio::test]
    async fn unshare_event_is_the_removed_members_final_frame() {
        let principal_id = PrincipalId::new();
        let guest = Caller::Wire {
            principal_id: principal_id.clone(),
            host_role: intent_core::HostRole::Guest,
        };
        let mut h = subscribe(
            guest,
            &["ws-1"],
            json!({"eventTypes":["note:*", "workspace:updated"]}),
        )
        .await;
        h.bus
            .publish(&event_with(
                WORKSPACE_UPDATED,
                "ws-1",
                json!({ "changes": { "members": true, "removedPrincipalId": "someone-else" } }),
            ))
            .await
            .unwrap();
        h.members.lock().unwrap().remove("ws-1");
        h.bus
            .publish(&event_with(
                WORKSPACE_UPDATED,
                "ws-1",
                json!({ "changes": { "members": true, "removedPrincipalId": principal_id.as_str() } }),
            ))
            .await
            .unwrap();
        h.bus.publish(&event(NOTE_UPDATED, "ws-1")).await.unwrap();
        assert_eq!(
            delivered(&mut h.rx).await,
            vec![
                (WORKSPACE_UPDATED.to_string(), "ws-1".to_string()),
                (WORKSPACE_UPDATED.to_string(), "ws-1".to_string()),
            ]
        );
        drop(h.subs);
    }

    /// `cloudMachine:changed`: provider changes (global) reach every member;
    /// a machine's change carries its workspace and reaches only members who
    /// can manage it (not those who can only view it), as `cloudMachines.list`
    /// shows them; guests get neither.
    #[tokio::test]
    async fn cloud_machine_changes_reach_members_by_workspace_and_never_guests() {
        use intent_core::events::CLOUD_MACHINE_CHANGED;
        async fn run(role: intent_core::HostRole) -> Vec<(String, String)> {
            let caller = Caller::Wire {
                principal_id: PrincipalId::new(),
                host_role: role,
            };
            let mut h = subscribe_as(
                caller,
                Some(role),
                &["manage-1", "view-1"],
                json!({ "eventTypes": ["cloudMachine:changed"] }),
            )
            .await;
            for (workspace, data) in [
                ("", json!({ "provider": { "id": "e2b" } })),
                ("manage-1", json!({ "machine": { "id": "m-1" } })),
                ("view-1", json!({ "machine": { "id": "m-3" } })),
                ("view-1", json!({ "machineId": "m-3", "removed": true })),
                ("ws-2", json!({ "machine": { "id": "m-2" } })),
                ("ws-2", json!({ "machineId": "m-2", "removed": true })),
            ] {
                h.bus
                    .publish(&event_with(CLOUD_MACHINE_CHANGED, workspace, data))
                    .await
                    .unwrap();
            }
            let seen = delivered(&mut h.rx).await;
            drop(h.subs);
            seen
        }
        let cloud = CLOUD_MACHINE_CHANGED.to_string();
        assert_eq!(
            run(intent_core::HostRole::Member).await,
            vec![
                (cloud.clone(), String::new()),
                (cloud, "manage-1".to_owned())
            ],
            "a member sees the provider and the machines of workspaces it manages"
        );
        assert_eq!(run(intent_core::HostRole::Guest).await, Vec::new());
    }

    #[tokio::test]
    async fn non_administrator_receives_only_allowlisted_types() {
        let guest = Caller::Wire {
            principal_id: PrincipalId::new(),
            host_role: intent_core::HostRole::Guest,
        };
        assert_eq!(
            subscribe_and_publish(guest).await,
            vec![NOTE_UPDATED.to_string()]
        );
    }

    #[tokio::test]
    async fn administrator_receives_everything_named() {
        let owner = Caller::Wire {
            principal_id: PrincipalId::new(),
            host_role: intent_core::HostRole::Owner,
        };
        assert_eq!(
            subscribe_and_publish(owner).await,
            vec![
                CLIENT_CONNECTED.to_string(),
                TERMINAL_DATA.to_string(),
                NOTE_UPDATED.to_string()
            ]
        );
    }

    /// A mixed-author `agent:queue:updated` payload as the publisher emits
    /// it (`author` attached; a `null` author for an agent-sent entry whose
    /// `messageMetadata` names the agent, no `author` key and no metadata
    /// for a legacy human entry the workspace could not attribute).
    fn mixed_queue(own: &PrincipalId) -> Value {
        json!([
            { "id": "m-own", "content": "mine", "position": 0,
              "author": { "principalId": own.as_str(), "login": "me" } },
            { "id": "m-other", "content": "theirs", "position": 1,
              "author": { "principalId": "p-other", "login": "them" } },
            { "id": "m-agent", "content": "agent", "position": 2, "author": null,
              "messageMetadata": { "type": "agent_message", "fromAgentId": "agent-9" } },
            { "id": "m-legacy", "content": "legacy", "position": 3 },
        ])
    }

    /// Subscribe to `agent:queue:updated` under `caller`, publish one
    /// mixed-author queue event on `ws-1`, and return the `data` of every
    /// delivered frame.
    async fn queue_frames_for(caller: Caller, own: &PrincipalId) -> Vec<Value> {
        let mut h = subscribe(
            caller,
            &["ws-1"],
            json!({"eventTypes":[AGENT_QUEUE_UPDATED]}),
        )
        .await;
        h.bus
            .publish(&event_with(
                AGENT_QUEUE_UPDATED,
                "ws-1",
                json!({ "agentId": "agent-1", "queue": mixed_queue(own) }),
            ))
            .await
            .unwrap();
        let mut out = Vec::new();
        while let Ok(Some(frame)) = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(300)),
            h.rx.bulk.recv(),
        )
        .await
        {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(v["params"]["event"]["type"], AGENT_QUEUE_UPDATED);
            out.push(v["params"]["event"]["data"].clone());
        }
        drop(h.subs);
        out
    }

    /// Every workspace participant receives the shared queue in drain order.
    #[tokio::test]
    async fn guest_queue_updated_frames_are_projected_to_the_principal() {
        let principal_id = PrincipalId::new();
        let guest = Caller::Wire {
            principal_id: principal_id.clone(),
            host_role: intent_core::HostRole::Guest,
        };
        let frames = queue_frames_for(guest, &principal_id).await;
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert_eq!(frames[0]["agentId"], "agent-1");
        assert_eq!(frames[0]["queue"], mixed_queue(&principal_id));
        assert_eq!(frames[0]["queue"][1]["position"], 1, "no renumbering");
    }

    /// The administrator's and non-wire callers' frames are the publisher's
    /// payload, untouched.
    #[tokio::test]
    async fn administrator_and_internal_queue_updated_frames_are_unchanged() {
        let principal_id = PrincipalId::new();
        let owner = Caller::Wire {
            principal_id: principal_id.clone(),
            host_role: intent_core::HostRole::Owner,
        };
        let agent = Caller::Agent {
            agent_id: AgentId::from("agent-9"),
        };
        for caller in [owner, agent, Caller::Daemon] {
            let frames = queue_frames_for(caller.clone(), &principal_id).await;
            assert_eq!(frames.len(), 1, "{caller:?}: {frames:?}");
            assert_eq!(frames[0]["queue"], mixed_queue(&principal_id), "{caller:?}");
        }
    }

    /// The `messageId`s [`processing_frames_for`] publishes, in the order it
    /// returns them: stamped by the subscriber, stamped by another principal,
    /// an unattributable human entry (the unknown-human marker), unstamped.
    const PROCESSING_IDS: [&str; 4] = ["m-own", "m-other", "m-unknown", "m-agent"];

    /// Subscribe to `agent:queue:processing` under `caller`, publish one
    /// frame per attribution ([`PROCESSING_IDS`]), and return the delivered
    /// `data` payloads in that order.
    async fn processing_frames_for(caller: Caller, own: &PrincipalId) -> Vec<Value> {
        let mut h = subscribe(
            caller,
            &["ws-1"],
            json!({"eventTypes":[AGENT_QUEUE_PROCESSING]}),
        )
        .await;
        for (id, metadata) in [
            (
                "m-own",
                Some(json!({ FROM_PRINCIPAL_ID_KEY: own.as_str() })),
            ),
            ("m-other", Some(json!({ FROM_PRINCIPAL_ID_KEY: "p-other" }))),
            (
                "m-unknown",
                Some(json!({ QUEUE_AUTHOR_UNKNOWN_HUMAN_KEY: true })),
            ),
            ("m-agent", None),
        ] {
            let mut ev = event_with(
                AGENT_QUEUE_PROCESSING,
                "ws-1",
                json!({ "agentId": "agent-1", "messageId": id, "content": format!("text of {id}"), "turnId": id }),
            );
            ev.metadata = metadata;
            h.bus.publish(&ev).await.unwrap();
        }
        let mut out = Vec::new();
        while let Ok(Some(frame)) = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(300)),
            h.rx.bulk.recv(),
        )
        .await
        {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(v["params"]["event"]["type"], AGENT_QUEUE_PROCESSING);
            out.push(v["params"]["event"]["data"].clone());
        }
        drop(h.subs);
        let rank = |d: &Value| {
            PROCESSING_IDS
                .iter()
                .position(|id| Some(*id) == d["messageId"].as_str())
                .unwrap_or(PROCESSING_IDS.len())
        };
        out.sort_by_key(rank);
        out
    }

    /// Processing events carry shared content even for unknown authors.
    #[tokio::test]
    async fn guest_queue_processing_frames_include_shared_content() {
        let principal_id = PrincipalId::new();
        let guest = Caller::Wire {
            principal_id: principal_id.clone(),
            host_role: intent_core::HostRole::Guest,
        };
        let frames = processing_frames_for(guest, &principal_id).await;
        assert_eq!(frames.len(), 4, "{frames:?}");
        for (frame, id) in frames.iter().zip(PROCESSING_IDS) {
            assert_eq!(frame["content"], format!("text of {id}"));
        }
    }

    /// The administrator's and non-wire callers' processing frames carry the
    /// publisher's `content` whoever authored the entry.
    #[tokio::test]
    async fn administrator_and_internal_queue_processing_frames_are_unchanged() {
        let principal_id = PrincipalId::new();
        let owner = Caller::Wire {
            principal_id: principal_id.clone(),
            host_role: intent_core::HostRole::Owner,
        };
        let agent = Caller::Agent {
            agent_id: AgentId::from("agent-9"),
        };
        for caller in [owner, agent, Caller::Daemon] {
            let frames = processing_frames_for(caller.clone(), &principal_id).await;
            assert_eq!(frames.len(), 4, "{caller:?}: {frames:?}");
            for (frame, id) in frames.iter().zip(PROCESSING_IDS) {
                assert_eq!(frame["content"], format!("text of {id}"), "{caller:?}");
            }
        }
    }

    /// The reverse registry's transition → event-type mapping resolves to
    /// taxonomy members that support caller-filtered device delivery. The
    /// membership gate applies each guest's self-only audience separately.
    #[test]
    fn client_transitions_publish_taxonomy_types_with_scoped_audience() {
        use crate::reverse::{ClientTransition, ReverseClientIdentity};
        use intent_core::{ClientHostInfo, ClientId};

        let identity = ReverseClientIdentity {
            client_id: ClientId::from_string("c-1"),
            name: None,
            capabilities: json!({}),
            host: ClientHostInfo {
                hostname: None,
                pretty_hostname: None,
                device_kind: None,
            },
        };
        for transition in [
            ClientTransition::Connected(identity.clone()),
            ClientTransition::Disconnected(identity),
        ] {
            let ty = transition.event_type();
            assert!(intent_core::events::is_known_event_type(ty), "{ty}");
            assert!(intent_core::events::is_collaborator_event_type(ty), "{ty}");
        }
    }
    #[tokio::test]
    async fn recovery_loss_without_later_matching_event() {
        let mut h = subscribe(
            Caller::Wire {
                principal_id: PrincipalId::from("owner"),
                host_role: intent_core::HostRole::Owner,
            },
            &[],
            json!({"eventTypes":["file:*"],"workspaceId":"ws-a","lossRecovery":1}),
        )
        .await;
        for _ in 0..2048 {
            let _ = h.bus.publish_transient(&event("note:updated", "foreign"));
        }
        let frame = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            h.rx.bulk.recv(),
        )
        .await
        .expect("loss must wake a quiet filtered stream")
        .unwrap();
        let value: Value = serde_json::from_str(&frame).unwrap();
        assert_eq!(
            value,
            json!({"jsonrpc":"2.0","method":"events.lost","params":{
                "subscriptionId":h.subscription_id,"generation":"1","scope":{"workspaceId":"ws-a"}
            }})
        );
    }
}

/// The transport half of the per-user queue visibility contract
/// (`intent_core::queue_visibility_contract`): every `Harness::Transport`
/// cell — `agent:queue:updated` (`data.queue` projection) and
/// `agent:queue:processing` (`data.content` redaction) — is driven through
/// [`crate::events::project_queue_event_for_current_caller`] under the cell's
/// caller bound the way the forwarder spawn binds a subscriber's
/// (`with_request_context`), and its outcome checked against `expected`.
///
/// The `agent:queue:updated` fixture is the wire shape
/// `principal_ops::attach_queue` serves — `author` on EVERY entry: a stamped
/// entry's principal profile beside its `messageMetadata` stamp, an explicit
/// `null` for the author-less unknown-human legacy row (no metadata) and for
/// the agent-sent one (metadata naming the agent) — with one entry per tier
/// in the same snapshot, so a cell only passes when the projection picks its
/// entry apart from the neighbours. The `agent:queue:processing` fixture's
/// `metadata` is what the publisher stamps via
/// [`intent_core::queue_processing_event_metadata`] for the cell's
/// attribution.
///
/// Mutation check: removing the `data.remove("content")` branch of the
/// projection fails exactly the three guest `QueueProcessingEvent` cells
/// that expect `ContentRedacted` (`AuthorGuest` × `UnknownHuman`,
/// `ForeignGuest` × `PrincipalStamped` / `UnknownHuman`); dropping the
/// `project_queue_for_caller` call fails the `Hidden` cells.
mod queue_visibility_contract {
    use std::collections::HashSet;

    use intent_core::events::{AGENT_QUEUE_PROCESSING, AGENT_QUEUE_UPDATED};
    use intent_core::queue_visibility_contract::{
        AttributionTier, CallerClass, Cell, Expected, Harness, QueueSurface, AGENT_CALLER,
        QUEUE_VISIBILITY_CONTRACT,
    };
    use intent_core::{
        queue_entry_attribution, queue_processing_event_metadata, ActorType, Event, EventActor,
        QueueAttribution, WorkspaceId, FROM_PRINCIPAL_ID_KEY,
    };
    use serde_json::{json, Value};

    use crate::events::project_queue_event_for_current_caller;

    const AGENT_ID: &str = "agent-1";
    const MESSAGE_ID: &str = "q-drained";
    const TURN_ID: &str = "turn-1";

    fn event(event_type: &str, metadata: Option<Value>, data: Value) -> Event {
        Event {
            id: "evt-1".to_string(),
            workspace_id: WorkspaceId::from("ws-1"),
            timestamp: "2026-09-22T00:00:00.000Z".to_string(),
            event_type: event_type.to_string(),
            actor: EventActor {
                actor_type: ActorType::System,
                id: Some("system".to_string()),
                ..Default::default()
            },
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata,
            data,
        }
    }

    /// The `agent:queue:updated` entry id for `tier`.
    fn entry_id(tier: AttributionTier) -> &'static str {
        match tier {
            AttributionTier::PrincipalStamped => "q-stamped",
            AttributionTier::UnknownHuman => "q-unknown-human",
            AttributionTier::Unattributed => "q-agent",
        }
    }

    /// One wire-shaped queue entry per tier, as `attach_queue` renders it for
    /// the attribution the cell's caller class sees on that tier.
    fn queue_entry(tier: AttributionTier, caller: CallerClass) -> Value {
        let id = entry_id(tier);
        let position = AttributionTier::ALL
            .iter()
            .position(|t| *t == tier)
            .expect("tier is in ALL");
        match tier.attribution(caller) {
            QueueAttribution::Principal(author) => json!({
                "id": id, "content": "stamped text", "position": position,
                "queuedAt": "2026-09-22T00:00:00.000Z",
                "messageMetadata": { FROM_PRINCIPAL_ID_KEY: author.0 },
                "author": { "principalId": author.0, "login": "author",
                            "displayName": "Author", "avatarUrl": Value::Null },
            }),
            QueueAttribution::UnknownHuman => json!({
                "id": id, "content": "legacy text", "position": position,
                "queuedAt": "2026-09-22T00:00:00.000Z",
                "author": Value::Null,
            }),
            QueueAttribution::Unattributed => json!({
                "id": id, "content": "agent text", "position": position,
                "queuedAt": "2026-09-22T00:00:00.000Z",
                "messageMetadata": { "type": "agent_message", "fromAgentId": AGENT_CALLER },
                "author": Value::Null,
            }),
        }
    }

    /// The whole snapshot the publisher emits for `caller`'s view of the
    /// three tiers, in tier order.
    fn queue_snapshot(caller: CallerClass) -> Vec<Value> {
        AttributionTier::ALL
            .iter()
            .map(|tier| queue_entry(*tier, caller))
            .collect()
    }

    fn processing_data() -> Value {
        json!({
            "agentId": AGENT_ID,
            "messageId": MESSAGE_ID,
            "turnId": TURN_ID,
            "content": "drained text",
        })
    }

    /// Run the projection on `event` under the cell's caller, the way the
    /// forwarder spawn re-establishes a subscriber's context.
    async fn project_under(cell: &Cell, mut event: Event) -> Event {
        crate::context::with_request_context(true, cell.caller(), async move {
            project_queue_event_for_current_caller(&mut event);
            event
        })
        .await
    }

    /// Drive one cell; `Some(reason)` when the surface did not honour it.
    async fn drive(cell: &Cell) -> Option<String> {
        let name = cell.name();
        match cell.surface {
            QueueSurface::QueueUpdatedEvent => {
                let snapshot = queue_snapshot(cell.caller);
                let target = queue_entry(cell.tier, cell.caller);
                let fixture_attribution = queue_entry_attribution(&target);
                if fixture_attribution != cell.attribution() {
                    return Some(format!(
                        "{name}: fixture reads as {fixture_attribution:?}, cell expects {:?}",
                        cell.attribution()
                    ));
                }
                let projected = project_under(
                    cell,
                    event(
                        AGENT_QUEUE_UPDATED,
                        None,
                        json!({ "agentId": AGENT_ID, "queue": snapshot }),
                    ),
                )
                .await;
                if projected.data["agentId"] != AGENT_ID {
                    return Some(format!("{name}: agentId altered: {}", projected.data));
                }
                let Some(served) = projected.data["queue"].as_array() else {
                    return Some(format!(
                        "{name}: data.queue is not an array: {}",
                        projected.data
                    ));
                };
                let found = served.iter().find(|e| e["id"] == entry_id(cell.tier));
                match (cell.expected, found) {
                    (Expected::Visible, Some(entry)) if *entry == target => None,
                    (Expected::Visible, Some(entry)) => Some(format!(
                        "{name}: entry altered: {entry} (expected {target})"
                    )),
                    (Expected::Visible, None) => {
                        Some(format!("{name}: entry dropped from {}", json!(served)))
                    }
                    (Expected::Hidden, None) => None,
                    (Expected::Hidden, Some(entry)) => {
                        Some(format!("{name}: hidden entry served: {entry}"))
                    }
                    (other, _) => Some(format!(
                        "{name}: {other:?} is not a QueueUpdatedEvent outcome"
                    )),
                }
            }
            QueueSurface::QueueProcessingEvent => {
                let metadata = queue_processing_event_metadata(&cell.attribution());
                let projected = project_under(
                    cell,
                    event(AGENT_QUEUE_PROCESSING, metadata, processing_data()),
                )
                .await;
                match cell.expected {
                    Expected::Visible if projected.data == processing_data() => None,
                    Expected::Visible => Some(format!("{name}: frame altered: {}", projected.data)),
                    Expected::ContentRedacted => {
                        let redacted = json!({
                            "agentId": AGENT_ID,
                            "messageId": MESSAGE_ID,
                            "turnId": TURN_ID,
                        });
                        (projected.data != redacted).then(|| {
                            format!(
                                "{name}: expected redacted frame {redacted}, got {}",
                                projected.data
                            )
                        })
                    }
                    other => Some(format!(
                        "{name}: {other:?} is not a QueueProcessingEvent outcome"
                    )),
                }
            }
            QueueSurface::GetQueue
            | QueueSurface::EditQueuedMessage
            | QueueSurface::RemoveQueuedMessage
            | QueueSurface::SendQueuedMessageNow
            | QueueSurface::Diagnostics => {
                unreachable!("{name}: services-owned surface reached the transport harness")
            }
        }
    }

    /// Every `Harness::Transport` cell holds under the projection, and both
    /// transport surfaces were exercised.
    #[tokio::test]
    async fn every_transport_cell_holds() {
        let cells: Vec<&Cell> = QUEUE_VISIBILITY_CONTRACT
            .iter()
            .filter(|c| c.surface.owner() == Harness::Transport)
            .collect();
        let transport_surfaces: HashSet<QueueSurface> = QueueSurface::all()
            .iter()
            .copied()
            .filter(|s| s.owner() == Harness::Transport)
            .collect();
        assert_eq!(
            cells.len(),
            CallerClass::ALL.len() * AttributionTier::ALL.len() * transport_surfaces.len(),
            "one cell per (caller class, tier, transport surface)"
        );

        let mut failures = Vec::new();
        let mut exercised = HashSet::new();
        for cell in &cells {
            exercised.insert(cell.surface);
            if let Some(reason) = drive(cell).await {
                failures.push(reason);
            }
        }
        assert!(
            failures.is_empty(),
            "{} transport cell(s) violated the contract:\n  {}",
            failures.len(),
            failures.join("\n  ")
        );
        assert_eq!(
            exercised, transport_surfaces,
            "every transport-owned surface must be exercised"
        );
    }

    /// The fixtures are not vacuous: each tier's entry resolves to the
    /// attribution the table assigns it for every caller class, and a
    /// stamped entry's stamp names the caller only for `AuthorGuest`.
    #[test]
    fn fixtures_resolve_to_the_table_attribution() {
        for caller in CallerClass::ALL {
            for tier in AttributionTier::ALL {
                let entry = queue_entry(*tier, *caller);
                assert_eq!(
                    queue_entry_attribution(&entry),
                    tier.attribution(*caller),
                    "({}, {}): {entry}",
                    caller.label(),
                    tier.label()
                );
            }
        }
    }
}

/// Emit-path taxonomy golden (multiplayer w3). The allowlist is default-deny
/// at delivery, so a literal emitted outside the taxonomy is silently
/// owner-only rather than a routing bug — this scan makes the omission fail
/// mechanically instead: every event-shaped string literal
/// (`ns:name[:sub…]`) in the **non-test** source of `intent-services` and
/// `intent-transport` must be a taxonomy member (`ALL_EVENT_TYPES`, which
/// the core golden in `intent-core/tests/events.rs` classifies exactly once
/// as collaborator-visible or owner-only), a frozen pre-taxonomy emit, or a
/// frozen non-event literal that merely shares the shape.
///
/// Test code is excluded by construction: files named `tests.rs`, modules
/// declared as `#[cfg(test)] mod name;` (their file / directory), and every
/// `#[cfg(test)]` item (attribute through the `;` or the `}` closing its
/// body). Comments and char literals never count, and a literal is judged
/// by its runtime value: escape sequences (`\x6e`, `\u{..}`, `\n`, a `\`
/// line continuation) are decoded before the shape check, so an obfuscated
/// spelling cannot slip past as "not an event".
mod emit_path_taxonomy {
    use std::collections::HashSet;
    use std::fs;
    use std::path::{Path, PathBuf};

    use intent_core::events::{is_collaborator_event_type, is_known_event_type};

    /// Emitted through the bus before the taxonomy existed and deliberately
    /// left off `ALL_EVENT_TYPES` (owner-only by default-deny; see the core
    /// golden's `collaborator_predicate_is_default_deny`). Adding a new
    /// entry here is the wrong fix for a new emit — add it to the taxonomy.
    const PRE_TAXONOMY_EMITS: &[&str] = &[];

    /// Production literals that have the `ns:name` shape but are not event
    /// types (each listed with the file that carries it). Frozen: a new
    /// entry needs the same review as a new emit.
    const NOT_EVENT_TYPES: &[&str] = &[
        // agent_ops.rs — `agent.delegate` batch dispositions.
        "held:blocked-on-deps",
        "held:conflict",
        // agent_ops.rs — pseudo-type of the wake metadata `reportToParent`
        // delivers to the parent agent; never published on the bus.
        "agent:reportToParent",
        // model_catalog.rs — models-cache version key.
        "antigravity-agy-v1:missing",
        // remote_artifacts.rs — Markdown fenced rich-block language tag, never an event type.
        "ws-block:video",
        // tls.rs — X.509 URI SANs for internal mTLS peer-class authentication.
        "urn:intent:peer:router",
        "urn:intent:peer:server",
    ];

    /// `ns:name`, `ns:name:sub`, … — segments of `[A-Za-z0-9._-]`, each
    /// led by an alphanumeric and the first by a letter. Deliberately wider
    /// than the taxonomy's own spelling (`gitRoot:`, `prMonitor:`,
    /// `mcp.servers:`, `displayStatus-changed`): an emitted typo such as
    /// `note:new_event` or `Note:Updated` must reach the classifier and
    /// fail there, not be filtered out here as "not an event".
    fn emit_shaped(lit: &str) -> bool {
        let mut segments = lit.split(':');
        let Some(first) = segments.next() else {
            return false;
        };
        let segment_ok = |s: &str| {
            s.chars().next().is_some_and(|c| c.is_ascii_alphanumeric())
                && s.chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '.' || c == '_')
        };
        let mut rest = 0;
        for s in segments {
            if !segment_ok(s) {
                return false;
            }
            rest += 1;
        }
        rest > 0 && segment_ok(first) && first.starts_with(|c: char| c.is_ascii_alphabetic())
    }

    /// `Some(hashes)` when a raw string literal starts at `i`.
    fn raw_string_hashes(chars: &[char], i: usize) -> Option<usize> {
        if i > 0 && (chars[i - 1].is_ascii_alphanumeric() || chars[i - 1] == '_') {
            return None;
        }
        let mut j = i;
        if matches!(chars.get(j), Some('b' | 'c')) {
            j += 1;
        }
        if chars.get(j) != Some(&'r') {
            return None;
        }
        j += 1;
        let mut hashes = 0;
        while chars.get(j) == Some(&'#') {
            hashes += 1;
            j += 1;
        }
        (chars.get(j) == Some(&'"')).then_some(hashes)
    }

    /// One source file, lexed: the string literals outside `#[cfg(test)]`
    /// items (with their line) and the module names declared test-only by a
    /// `#[cfg(test)] mod name;` item.
    struct Scanned {
        literals: Vec<(usize, String)>,
        test_only_mods: Vec<String>,
    }

    fn scan_source(src: &str) -> Scanned {
        let chars: Vec<char> = src.chars().collect();
        let len = chars.len();
        let mut literals = Vec::new();
        let mut test_only_mods = Vec::new();
        let mut line = 1usize;
        let mut i = 0usize;
        // Recent code text (cleared at `;` / `{` / `}` / `]`) so the
        // attribute is matched whole, whitespace-insensitively.
        let mut code = String::new();
        // `#[cfg(test)]` item skipping: ends at a `;` before any `{`, else
        // at the `}` that brings the depth back to zero.
        let mut skipping = false;
        let mut skip_depth = 0usize;
        let mut skip_opened = false;
        let mut skipped = String::new();
        while i < len {
            let c = chars[i];
            if c == '/' && chars.get(i + 1) == Some(&'/') {
                while i < len && chars[i] != '\n' {
                    i += 1;
                }
                continue;
            }
            if c == '/' && chars.get(i + 1) == Some(&'*') {
                let mut depth = 0usize;
                while i < len {
                    if chars[i] == '/' && chars.get(i + 1) == Some(&'*') {
                        depth += 1;
                        i += 2;
                    } else if chars[i] == '*' && chars.get(i + 1) == Some(&'/') {
                        depth -= 1;
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        if chars[i] == '\n' {
                            line += 1;
                        }
                        i += 1;
                    }
                }
                continue;
            }
            if let Some(hashes) = raw_string_hashes(&chars, i) {
                let start_line = line;
                while chars[i] != '"' {
                    i += 1;
                }
                i += 1;
                let mut text = String::new();
                loop {
                    if i >= len {
                        break;
                    }
                    if chars[i] == '"' && (1..=hashes).all(|k| chars.get(i + k) == Some(&'#')) {
                        i += 1 + hashes;
                        break;
                    }
                    if chars[i] == '\n' {
                        line += 1;
                    }
                    text.push(chars[i]);
                    i += 1;
                }
                if !skipping {
                    literals.push((start_line, text));
                }
                continue;
            }
            if c == '"' {
                let start_line = line;
                i += 1;
                let mut text = String::new();
                while i < len && chars[i] != '"' {
                    if chars[i] == '\\' {
                        i += 1;
                        let Some(&esc) = chars.get(i) else {
                            break;
                        };
                        i += 1;
                        match esc {
                            'n' => text.push('\n'),
                            'r' => text.push('\r'),
                            't' => text.push('\t'),
                            '0' => text.push('\0'),
                            '\\' | '"' | '\'' => text.push(esc),
                            'x' => {
                                let hex: String = chars[i..len.min(i + 2)].iter().collect();
                                i += hex.len();
                                text.extend(
                                    u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32),
                                );
                            }
                            'u' if chars.get(i) == Some(&'{') => {
                                let mut hex = String::new();
                                i += 1;
                                while i < len && chars[i] != '}' {
                                    if chars[i] != '_' {
                                        hex.push(chars[i]);
                                    }
                                    i += 1;
                                }
                                i += 1;
                                text.extend(
                                    u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32),
                                );
                            }
                            '\n' => {
                                line += 1;
                                while i < len && chars[i].is_whitespace() {
                                    if chars[i] == '\n' {
                                        line += 1;
                                    }
                                    i += 1;
                                }
                            }
                            other => {
                                text.push('\\');
                                text.push(other);
                            }
                        }
                        continue;
                    }
                    if chars[i] == '\n' {
                        line += 1;
                    }
                    text.push(chars[i]);
                    i += 1;
                }
                i += 1;
                if !skipping {
                    literals.push((start_line, text));
                }
                continue;
            }
            if c == '\'' {
                if chars.get(i + 1) == Some(&'\\') {
                    i += 2;
                    while i < len && chars[i] != '\'' {
                        i += 1;
                    }
                    i += 1;
                } else if chars.get(i + 2) == Some(&'\'') {
                    i += 3;
                } else {
                    i += 1;
                }
                continue;
            }
            if c == '\n' {
                line += 1;
            }
            if skipping {
                skipped.push(c);
                match c {
                    '{' => {
                        skip_depth += 1;
                        skip_opened = true;
                    }
                    '}' => {
                        skip_depth = skip_depth.saturating_sub(1);
                        if skip_opened && skip_depth == 0 {
                            skipping = false;
                        }
                    }
                    ';' if !skip_opened => {
                        skipping = false;
                        let mut words = skipped.split_whitespace().peekable();
                        while let Some(w) = words.next() {
                            if w == "mod" {
                                if let Some(name) = words.next() {
                                    test_only_mods.push(name.trim_end_matches(';').to_string());
                                }
                            }
                        }
                    }
                    _ => {}
                }
                i += 1;
                continue;
            }
            code.push(c);
            match c {
                ']' => {
                    let compact: String = code.chars().filter(|c| !c.is_whitespace()).collect();
                    if compact.ends_with("#[cfg(test)]") {
                        skipping = true;
                        skip_depth = 0;
                        skip_opened = false;
                        skipped.clear();
                    }
                    code.clear();
                }
                ';' | '{' | '}' => code.clear(),
                _ => {}
            }
            i += 1;
        }
        Scanned {
            literals,
            test_only_mods,
        }
    }

    /// Where `mod name;` in `declaring` resolves: `dir/name.rs` or
    /// `dir/name/` for a `lib.rs` / `mod.rs` / `main.rs`, else
    /// `dir/<stem>/name.rs` or `dir/<stem>/name/`.
    fn module_base(declaring: &Path) -> PathBuf {
        let dir = declaring.parent().unwrap_or(Path::new("."));
        match declaring.file_stem().and_then(|s| s.to_str()) {
            Some("lib" | "mod" | "main") | None => dir.to_path_buf(),
            Some(stem) => dir.join(stem),
        }
    }

    fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
        let mut entries: Vec<_> = fs::read_dir(dir)
            .unwrap_or_else(|e| panic!("read {}: {e}", dir.display()))
            .map(|e| e.expect("dir entry").path())
            .collect();
        entries.sort();
        for path in entries {
            if path.is_dir() {
                rust_files(&path, out);
            } else if path.extension().is_some_and(|e| e == "rs") {
                out.push(path);
            }
        }
    }

    /// Every emit-shaped literal in the crate's non-test source, as
    /// `(file, line, literal)`.
    fn emit_shaped_literals(src_dir: &Path) -> Vec<(PathBuf, usize, String)> {
        let mut files = Vec::new();
        rust_files(src_dir, &mut files);
        let scanned: Vec<(PathBuf, Scanned)> = files
            .into_iter()
            .filter(|p| p.file_name().is_some_and(|n| n != "tests.rs"))
            .map(|p| {
                let src =
                    fs::read_to_string(&p).unwrap_or_else(|e| panic!("read {}: {e}", p.display()));
                (p, scan_source(&src))
            })
            .collect();
        let mut test_only: Vec<PathBuf> = Vec::new();
        for (path, s) in &scanned {
            let base = module_base(path);
            for name in &s.test_only_mods {
                test_only.push(base.join(format!("{name}.rs")));
                test_only.push(base.join(name));
            }
        }
        let is_test_only = |p: &Path| {
            test_only
                .iter()
                .any(|t| p == t || (t.extension().is_none() && p.starts_with(t)))
        };
        let mut out = Vec::new();
        for (path, s) in scanned {
            if is_test_only(&path) {
                continue;
            }
            for (line, lit) in s.literals {
                if emit_shaped(&lit) {
                    out.push((path.clone(), line, lit));
                }
            }
        }
        out
    }

    /// The literals the golden refuses: emit-shaped, not in the taxonomy,
    /// not a frozen exception.
    fn unclassified<'a>(literals: impl IntoIterator<Item = &'a str>) -> Vec<&'a str> {
        literals
            .into_iter()
            .filter(|lit| {
                !is_known_event_type(lit)
                    && !PRE_TAXONOMY_EMITS.contains(lit)
                    && !NOT_EVENT_TYPES.contains(lit)
            })
            .collect()
    }

    fn crate_src(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("crates dir")
            .join(name)
            .join("src")
    }

    /// Scope of this golden (decided, multiplayer w3): the guard is lexical,
    /// not semantic. It scans every string literal in the non-test source of
    /// the emitting crates and classifies every literal shaped like an event
    /// type — colon-separated `[A-Za-z0-9._-]` segments, first segment
    /// letter-led — regardless of whether the literal sits in a `publish`
    /// call, an `event_type:` field, or elsewhere. That is deliberately wider
    /// than an emitter-position scan: any plausible `category:name` literal
    /// added later, in either hyphen or underscore spelling and in any case,
    /// fails here until it is classified. Deliberately malformed strings that
    /// are not event-shaped (embedded spaces, leading `-`, colon-less,
    /// interpolated `format!` pieces) are outside what this guard can see,
    /// and are not its job: delivery is default-deny for any type absent
    /// from `COLLABORATOR_EVENT_TYPES` (the `collaborator_only` match in
    /// `intent-services/src/events/filter.rs`, pinned by the core golden's
    /// `collaborator_predicate_is_default_deny` and the `collaborator_fan_out`
    /// tests above), so a spelling that escapes this scan reaches no
    /// collaborator until it is named in the taxonomy.
    #[test]
    fn every_emitted_literal_is_classified_in_the_taxonomy() {
        let mut seen: HashSet<String> = HashSet::new();
        let mut failures = Vec::new();
        for krate in ["intent-services", "intent-transport"] {
            for (path, line, lit) in emit_shaped_literals(&crate_src(krate)) {
                seen.insert(lit.clone());
                if !unclassified([lit.as_str()]).is_empty() {
                    failures.push(format!("{}:{line}: \"{lit}\"", path.display()));
                }
            }
        }
        assert!(
            failures.is_empty(),
            "event-type literals emitted outside the taxonomy — add each to \
             `intent_core::events::ALL_EVENT_TYPES` and classify it in \
             `COLLABORATOR_EVENT_TYPES` or the owner-only golden \
             (crates/intent-core/tests/events.rs):\n  {}",
            failures.join("\n  ")
        );
        // The scan reaches real emit paths (a silently empty scan would pass
        // vacuously), and the frozen exceptions are still live: a retired
        // entry must leave the lists, not linger.
        assert!(
            seen.iter().any(|lit| is_known_event_type(lit)),
            "the scan found no taxonomy literal at all: {seen:?}"
        );
        for lit in PRE_TAXONOMY_EMITS.iter().chain(NOT_EVENT_TYPES) {
            assert!(
                seen.contains(*lit),
                "`{lit}` is listed as an exception but no longer emitted"
            );
        }
        for lit in PRE_TAXONOMY_EMITS {
            assert!(
                !is_known_event_type(lit) && !is_collaborator_event_type(lit),
                "`{lit}` joined the taxonomy — drop it from PRE_TAXONOMY_EMITS"
            );
        }
    }

    /// `Some(rest)` when `line` declares a `const` at any visibility
    /// (`const`, `pub const`, `pub(crate) const`, `pub(in path) const`),
    /// with `rest` starting at the constant's name.
    fn const_decl(line: &str) -> Option<&str> {
        let line = line.trim_start();
        let after_vis = match line.strip_prefix("pub") {
            Some(rest) => {
                let rest = rest.trim_start();
                match rest.strip_prefix('(') {
                    Some(scoped) => scoped.split_once(')')?.1,
                    None => rest,
                }
            }
            None => line,
        };
        after_vis.trim_start().strip_prefix("const ")
    }

    /// Most emit paths name their type through an `intent_core::events`
    /// constant rather than a literal, so the constant table is the other
    /// half of the emit surface: every event-shaped `const … : &str` in
    /// `intent-core/src/events.rs` — at any visibility, `pub(crate)`
    /// included — must be a taxonomy member too (the `*_PREFIX` constants
    /// end in `:` and are not event-shaped).
    #[test]
    fn every_event_constant_is_in_the_taxonomy() {
        let path = crate_src("intent-core").join("events.rs");
        let src =
            fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        let mut constants = Vec::new();
        let mut crate_visible = 0;
        for (idx, line) in src.lines().enumerate() {
            let Some(rest) = const_decl(line) else {
                continue;
            };
            let Some((_, value)) = rest.split_once(": &str = \"") else {
                continue;
            };
            let Some((lit, _)) = value.split_once('"') else {
                continue;
            };
            if emit_shaped(lit) {
                if line.trim_start().starts_with("pub(") {
                    crate_visible += 1;
                }
                constants.push((idx + 1, lit.to_string()));
            }
        }
        assert!(
            constants.len() > 50,
            "expected the constant table, got {constants:?}"
        );
        assert!(
            crate_visible > 0,
            "the scan no longer reaches the `pub(crate)` constants: {constants:?}"
        );
        assert_eq!(
            const_decl("pub(crate) const X: &str = \"a:b\";"),
            Some("X: &str = \"a:b\";")
        );
        assert_eq!(
            const_decl("pub(in crate::x) const X: &str = \"a:b\";"),
            Some("X: &str = \"a:b\";")
        );
        assert_eq!(
            const_decl("    const X: &str = \"a:b\";"),
            Some("X: &str = \"a:b\";")
        );
        assert_eq!(const_decl("pub static X: &str = \"a:b\";"), None);
        assert_eq!(const_decl("// pub const X: &str = \"a:b\";"), None);
        let missing: Vec<String> = constants
            .iter()
            .filter(|(_, lit)| !is_known_event_type(lit))
            .map(|(line, lit)| format!("{}:{line}: \"{lit}\"", path.display()))
            .collect();
        assert!(
            missing.is_empty(),
            "event constants missing from ALL_EVENT_TYPES:\n  {}",
            missing.join("\n  ")
        );
    }

    /// Negative control: a new literal on an emit path that is not in the
    /// taxonomy is what the golden refuses — whether it is a new name in an
    /// existing family, a new family altogether, or a misspelling of a
    /// known type (underscore, upper case) that would otherwise be
    /// owner-only by default-deny — while the same literal inside a
    /// `#[cfg(test)]` module, a comment, or a non-event shape is ignored.
    #[test]
    fn unclassified_literal_fails_the_golden() {
        let src = r#"
            use intent_core::events::NOTE_UPDATED;
            // "note:in-a-comment" never counts.
            /* nor "agent:in-a-block" */
            pub fn emit(bus: &Bus) {
                bus.publish("note:updated");
                bus.publish("note:bogus-thing");
                bus.publish("brandnew:emitted");
                bus.publish(Event { event_type: "note:new_event".to_string() });
                bus.publish("Note:Updated");
                bus.publish("AGENT:IDLE");
                bus.publish("\x6eote:updated");
                bus.publish("agent:\u{69}dle-escaped");
                bus.publish("task:\
                             continued");
                let _ = (
                    '"', "not an event", "a:", ":b", "x:{y}", "note:",
                    "HEAD:.gitmodules", "127.0.0.1:0", "_ns:name", "note:-x",
                    "note:up dated", "http://x", "a::b", "note:\"quoted",
                    "note:tab\there", "\\note:escaped-backslash",
                );
            }
            #[cfg(test)]
            mod tests;
            #[cfg(test)]
            mod inline {
                fn f() { publish("note:only-in-tests"); }
            }
            #[cfg(test)]
            fn helper() -> &'static str { "task:only-in-tests" }
            pub fn after() -> &'static str { "agent:idle" }
        "#;
        let scanned = scan_source(src);
        let shaped: Vec<&str> = scanned
            .literals
            .iter()
            .map(|(_, l)| l.as_str())
            .filter(|l| emit_shaped(l))
            .collect();
        assert_eq!(
            shaped,
            vec![
                "note:updated",
                "note:bogus-thing",
                "brandnew:emitted",
                "note:new_event",
                "Note:Updated",
                "AGENT:IDLE",
                "note:updated",
                "agent:idle-escaped",
                "task:continued",
                "agent:idle"
            ]
        );
        assert_eq!(
            unclassified(shaped.iter().copied()),
            vec![
                "note:bogus-thing",
                "brandnew:emitted",
                "note:new_event",
                "Note:Updated",
                "AGENT:IDLE",
                "agent:idle-escaped",
                "task:continued"
            ]
        );
        // Escapes are decoded to the runtime value, never left as source
        // text (which would hide `\x6eote:…` behind the shape check).
        assert!(
            scanned
                .literals
                .iter()
                .all(|(_, l)| !l.contains("\\x") && !l.contains("\\u{")),
            "{:?}",
            scanned.literals
        );
        assert!(scanned.literals.iter().any(|(_, l)| l == "note:\"quoted"));
        assert!(scanned
            .literals
            .iter()
            .any(|(_, l)| l == "\\note:escaped-backslash"));
        assert_eq!(scanned.test_only_mods, vec!["tests".to_string()]);
        assert!(unclassified(["note:updated", "agent:idle"]).is_empty());

        // The frozen exceptions pass the classifier but nothing else does.
        assert!(unclassified(PRE_TAXONOMY_EMITS.iter().copied()).is_empty());
        assert!(unclassified(NOT_EVENT_TYPES.iter().copied()).is_empty());
        assert_eq!(
            unclassified(["sandbox:cow:discarded"]),
            vec!["sandbox:cow:discarded"]
        );
    }

    /// A `#[cfg(test)] mod name;` declaration excludes the module's file (or
    /// directory) from the crate scan, so test-only sibling files such as
    /// `v1_goldens.rs` never count as emit paths.
    #[test]
    fn test_only_module_files_are_excluded() {
        let dir = tempfile::Builder::new()
            .prefix("emit-path-golden-")
            .tempdir()
            .expect("tempdir");
        fs::write(
            dir.path().join("lib.rs"),
            "mod real;\n#[cfg(test)]\nmod goldens;\n#[cfg(test)]\nmod nested;\n",
        )
        .unwrap();
        fs::write(
            dir.path().join("real.rs"),
            "pub fn f() -> &'static str { \"note:real-emit\" }\n",
        )
        .unwrap();
        fs::write(
            dir.path().join("goldens.rs"),
            "fn g() -> &'static str { \"note:golden-only\" }\n",
        )
        .unwrap();
        fs::create_dir(dir.path().join("nested")).unwrap();
        fs::write(
            dir.path().join("nested").join("mod.rs"),
            "fn n() -> &'static str { \"note:nested-only\" }\n",
        )
        .unwrap();
        fs::write(
            dir.path().join("tests.rs"),
            "fn t() -> &'static str { \"note:tests-rs-only\" }\n",
        )
        .unwrap();
        let found: Vec<String> = emit_shaped_literals(dir.path())
            .into_iter()
            .map(|(_, _, lit)| lit)
            .collect();
        assert_eq!(found, vec!["note:real-emit".to_string()]);
    }
}

#[tokio::test]
async fn permission_delivery_rechecks_guest_management_without_visibility_cache() {
    use intent_core::{BoxFuture, HostRole, Workspace, WorkspaceMembership, WorkspaceRole};
    use std::sync::atomic::AtomicBool;

    struct PermissionApi {
        manages: AtomicBool,
        role: std::sync::Mutex<Option<HostRole>>,
    }
    impl WorkspaceApi for PermissionApi {
        fn principal_host_role(
            &self,
            _: PrincipalId,
        ) -> BoxFuture<'_, intent_core::Result<HostRole>> {
            let role = *self.role.lock().unwrap();
            Box::pin(
                async move { role.ok_or_else(|| intent_core::Error::NotFound("revoked".into())) },
            )
        }
        fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, intent_core::Result<Workspace>> {
            let manages = self.manages.load(Ordering::SeqCst);
            Box::pin(async move {
                if id.as_str() != "owned" {
                    return Err(intent_core::Error::NotFound("hidden".into()));
                }
                Ok(Workspace {
                    id,
                    membership: Some(WorkspaceMembership {
                        can_manage: manages,
                        owner_principal_id: None,
                        my_role: Some(if manages {
                            WorkspaceRole::Owner
                        } else {
                            WorkspaceRole::Collaborator
                        }),
                        member_count: 1,
                        open_invite_count: 0,
                    }),
                    ..intent_core::chief_workspace()
                })
            })
        }
    }
    let api = Arc::new(PermissionApi {
        manages: AtomicBool::new(true),
        role: std::sync::Mutex::new(Some(HostRole::Guest)),
    });
    let dyn_api: Arc<dyn WorkspaceApi> = api.clone();
    let caller = Caller::Wire {
        principal_id: PrincipalId::new(),
        host_role: HostRole::Guest,
    };
    crate::context::with_request_context(true, Some(caller), async {
        let mut gate = MembershipGate::for_current_caller(&dyn_api).unwrap();
        let mut ev = Event {
            id: "permission-event".into(),
            workspace_id: WorkspaceId::from("owned"),
            timestamp: intent_core::now_iso(),
            event_type: intent_core::events::AGENT_PERMISSION_REQUEST.into(),
            actor: EventActor::default(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: json!({"requestId":"secret", "workspaceId":"owned", "canManage":true}),
        };
        assert!(gate.allows(&ev).await);
        ev.event_type = intent_core::events::AGENT_PERMISSION_RESOLVED.into();
        assert!(gate.allows(&ev).await);
        ev.workspace_id = WorkspaceId::from("unrelated");
        assert!(
            !gate.allows(&ev).await,
            "payload workspace claim cannot grant access"
        );
        ev.workspace_id = WorkspaceId::from("owned");
        ev.event_type = intent_core::events::TERMINAL_DATA.into();
        assert!(!gate.allows(&ev).await, "no other guest management events");
        ev.event_type = intent_core::events::AGENT_PERMISSION_REQUEST.into();
        api.manages.store(false, Ordering::SeqCst);
        assert!(
            !gate.allows(&ev).await,
            "demotion must bypass cached visibility"
        );
        api.manages.store(true, Ordering::SeqCst);
        assert!(gate.allows(&ev).await, "restored ownership");
        *api.role.lock().unwrap() = None;
        assert!(!gate.allows(&ev).await, "revoked identity fails closed");
        *api.role.lock().unwrap() = Some(HostRole::Member);
        assert!(gate.allows(&ev).await, "member behavior retained");
    })
    .await;
}

#[tokio::test]
async fn guest_roles_script_delivery_rechecks_downgrade_without_visibility_cache() {
    use intent_core::{BoxFuture, HostRole, Workspace, WorkspaceMembership, WorkspaceRole};
    use std::sync::atomic::AtomicBool;

    struct PermissionApi {
        manages: AtomicBool,
        manager: AtomicBool,
        role: std::sync::Mutex<Option<HostRole>>,
    }
    impl WorkspaceApi for PermissionApi {
        fn principal_host_role(
            &self,
            _: PrincipalId,
        ) -> BoxFuture<'_, intent_core::Result<HostRole>> {
            let role = *self.role.lock().unwrap();
            Box::pin(
                async move { role.ok_or_else(|| intent_core::Error::NotFound("revoked".into())) },
            )
        }
        fn script_get(
            &self,
            _: WorkspaceId,
            id: String,
        ) -> BoxFuture<'_, intent_core::Result<Value>> {
            Box::pin(async move {
                Ok(json!({"purpose": if id == "saved" { "saved" } else { "oneOff" }}))
            })
        }
        fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, intent_core::Result<Workspace>> {
            let manages = self.manages.load(Ordering::SeqCst);
            let scoped_operator = self.manager.load(Ordering::SeqCst);
            Box::pin(async move {
                if id.as_str() != "owned" {
                    return Err(intent_core::Error::NotFound("hidden".into()));
                }
                Ok(Workspace {
                    id,
                    membership: Some(WorkspaceMembership {
                        can_manage: manages,
                        owner_principal_id: None,
                        my_role: Some(if manages {
                            WorkspaceRole::Owner
                        } else if scoped_operator {
                            WorkspaceRole::Manager
                        } else {
                            WorkspaceRole::Collaborator
                        }),
                        member_count: 1,
                        open_invite_count: 0,
                    }),
                    ..intent_core::chief_workspace()
                })
            })
        }
    }
    let api = Arc::new(PermissionApi {
        manages: AtomicBool::new(false),
        manager: AtomicBool::new(true),
        role: std::sync::Mutex::new(Some(HostRole::Guest)),
    });
    let dyn_api: Arc<dyn WorkspaceApi> = api.clone();
    let caller = Caller::Wire {
        principal_id: PrincipalId::new(),
        host_role: HostRole::Guest,
    };
    crate::context::with_request_context(true, Some(caller), async {
        let mut gate = MembershipGate::for_current_caller(&dyn_api).unwrap();
        let mut ev = Event {
            id: "permission-event".into(),
            workspace_id: WorkspaceId::from("owned"),
            timestamp: intent_core::now_iso(),
            event_type: intent_core::events::AGENT_PERMISSION_REQUEST.into(),
            actor: EventActor::default(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: json!({"requestId":"secret", "workspaceId":"owned", "canManage":true}),
        };
        assert!(
            !gate.allows(&ev).await,
            "Managers do not inherit permission approval"
        );
        for ty in [
            intent_core::events::SCRIPT_CHANGED,
            intent_core::events::SCRIPT_OUTPUT,
            intent_core::events::SCRIPT_STATE,
        ] {
            ev.event_type = ty.into();
            ev.data = json!({"scriptId":"one-off","script":{"purpose":"oneOff"}});
            assert!(!gate.allows(&ev).await, "one-off script events are private");
            ev.data = json!({"scriptId":"saved","script":{"purpose":"saved"}});
            assert!(gate.allows(&ev).await);
            api.manager.store(false, Ordering::SeqCst);
            assert!(
                !gate.allows(&ev).await,
                "downgrade without an event invalidation must revoke output"
            );
            api.manager.store(true, Ordering::SeqCst);
            assert!(gate.allows(&ev).await);
            ev.workspace_id = WorkspaceId::from("unrelated");
            assert!(!gate.allows(&ev).await);
            ev.workspace_id = WorkspaceId::from("owned");
        }
        ev.event_type = intent_core::events::SCRIPT_CHANGED.into();
        ev.data = json!({"scriptId":"removed", "action":"removed", "purpose":"oneOff"});
        assert!(!gate.allows(&ev).await);
        ev.data["purpose"] = json!("saved");
        assert!(
            gate.allows(&ev).await,
            "saved removal invalidates cached rows"
        );
        api.manager.store(false, Ordering::SeqCst);
        assert!(!gate.allows(&ev).await);
        api.manager.store(true, Ordering::SeqCst);
        ev.data = json!({"scriptId":"formerly-saved", "action":"guest-access-revoked"});
        assert!(
            gate.allows(&ev).await,
            "only the invalidation is delivered after reclassification"
        );
        api.manager.store(false, Ordering::SeqCst);
        assert!(!gate.allows(&ev).await);
        api.manager.store(true, Ordering::SeqCst);
        for ty in [
            intent_core::events::TERMINAL_DATA,
            intent_core::events::HOST_EXEC_STDOUT,
            intent_core::events::AGENT_PERMISSION_REQUEST,
        ] {
            ev.event_type = ty.into();
            assert!(!gate.allows(&ev).await);
        }
        ev.event_type = intent_core::events::SCRIPT_OUTPUT.into();
        *api.role.lock().unwrap() = None;
        assert!(!gate.allows(&ev).await, "revoked principal fails closed");
    })
    .await;
}

/// The monorepo's `docs/protocol/fixtures/event-stream-recovery/contract.json`,
/// copied through its shared fixture-copy tool
/// (`scripts/event-stream-recovery-contract.mjs`): the lock
/// `fixtures/event-stream-recovery.lock.json` names the monorepo commit and CI
/// verifies the copy against it. Re-export the copy instead of editing it.
#[test]
fn recovery_fixture_request_validation() {
    let bytes = include_bytes!("fixtures/event-stream-recovery.json");
    let corpus: Value = serde_json::from_slice(bytes).unwrap();
    for case in corpus["requestValidation"].as_array().unwrap() {
        // Presence of an id is connection admission, checked by the transport
        // test; pure params validation covers the remaining canonical cases.
        if case["hasRequestId"] == false {
            continue;
        }
        assert_eq!(
            parse_subscribe_params(case["params"].as_object().unwrap()).is_ok(),
            case["accepted"].as_bool().unwrap(),
            "{}",
            case["id"]
        );
    }
}

#[test]
fn borrowing_frame_serializers_match_json_dom_byte_for_byte() {
    let event = intent_core::Event {
        id: "ev-42".to_string(),
        workspace_id: intent_core::WorkspaceId::from("ws-alpha"),
        timestamp: "2026-12-15T00:00:00Z".to_string(),
        event_type: "chat:stream:delta".to_string(),
        actor: EventActor {
            actor_type: ActorType::Agent,
            id: Some("ag-1".to_string()),
            name: Some("Coder".to_string()),
            ..Default::default()
        },
        session_id: Some("ignored-on-wire".to_string()),
        correlation_id: Some("ignored-corr".to_string()),
        parent_event_id: None,
        metadata: Some(json!({ "ignored": true })),
        data: json!({ "text": "hello", "nested": { "k": [1, true, null] } }),
    };

    let expected_event = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "method": "events.event",
        "params": {
            "subscriptionId": "ws-sub-9",
            "event": {
                "type": &event.event_type,
                "workspaceId": &event.workspace_id,
                "id": &event.id,
                "timestamp": &event.timestamp,
                "actor": &event.actor,
                "data": &event.data,
            }
        }
    }))
    .unwrap();
    assert_eq!(build_event_notification("ws-sub-9", &event), expected_event);

    let id = json!(7);
    let result = json!({ "ok": true, "subscriptionId": "ws-sub-9" });
    let expected_success =
        serde_json::to_string(&json!({ "jsonrpc": "2.0", "id": &id, "result": &result })).unwrap();
    assert_eq!(success_frame(&id, &result), expected_success);

    let expected_invalid_params = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": &id,
        "error": { "code": -32602, "message": "bad param", "data": { "code": "invalid-params" } }
    }))
    .unwrap();
    assert_eq!(
        error_frame(&id, -32602, "bad param"),
        expected_invalid_params
    );

    let expected_other_err = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": json!("req-2"),
        "error": { "code": -32603, "message": "boom" }
    }))
    .unwrap();
    assert_eq!(
        error_frame(&json!("req-2"), -32603, "boom"),
        expected_other_err
    );

    let err_data = json!({ "code": "listener-down", "retryable": true });
    let expected_with_data = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": &id,
        "error": { "code": -32001, "message": "down", "data": &err_data }
    }))
    .unwrap();
    assert_eq!(
        error_frame_with_data(&id, -32001, "down", &err_data),
        expected_with_data
    );
}

#[tokio::test]
async fn membership_gate_role_parity_immediate_revocation_and_query_counts() {
    use intent_core::{
        BoxFuture, EventDeliveryAccess, HostInvite, HostRole, Principal, PrincipalIdentity, Script,
        ScriptMode, ScriptPurpose, WorkspaceRole, CHIEF_WORKSPACE_ID,
    };
    use intent_store::Store;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    struct StoreBackedAccessApi {
        store: Store,
        replica: AtomicBool,
        disable_epoch_cache: AtomicBool,
        access_calls: AtomicUsize,
        bump_during_read: AtomicBool,
        synthetic_epoch_offset: AtomicU64,
    }
    impl StoreBackedAccessApi {
        fn take_calls(&self) -> usize {
            self.access_calls.swap(0, Ordering::SeqCst)
        }
    }
    impl WorkspaceApi for StoreBackedAccessApi {
        fn is_replica(&self) -> bool {
            self.replica.load(Ordering::SeqCst)
        }
        fn auth_epoch(&self) -> Option<u64> {
            if self.is_replica() || self.disable_epoch_cache.load(Ordering::SeqCst) {
                return None;
            }
            self.store
                .auth_epoch()
                .map(|e| e + self.synthetic_epoch_offset.load(Ordering::SeqCst))
        }
        fn event_delivery_access(
            &self,
            principal_id: PrincipalId,
            workspace_id: Option<WorkspaceId>,
            script_id: Option<String>,
        ) -> BoxFuture<'_, intent_core::Result<EventDeliveryAccess>> {
            self.access_calls.fetch_add(1, Ordering::SeqCst);
            let store = self.store.clone();
            let race = self.bump_during_read.swap(false, Ordering::SeqCst);
            Box::pin(async move {
                let res = store
                    .event_delivery_access(
                        &principal_id,
                        workspace_id.as_ref(),
                        script_id.as_deref(),
                    )
                    .await;
                if race {
                    self.synthetic_epoch_offset.fetch_add(1, Ordering::SeqCst);
                }
                res
            })
        }
        fn principal_host_role(
            &self,
            _: PrincipalId,
        ) -> BoxFuture<'_, intent_core::Result<HostRole>> {
            panic!("MembershipGate must use event_delivery_access, not principal_host_role");
        }
        fn get_workspace(
            &self,
            _: WorkspaceId,
        ) -> BoxFuture<'_, intent_core::Result<intent_core::Workspace>> {
            panic!("MembershipGate must use event_delivery_access, not get_workspace");
        }
        fn script_get(
            &self,
            _: WorkspaceId,
            _: String,
        ) -> BoxFuture<'_, intent_core::Result<Value>> {
            panic!("MembershipGate must use event_delivery_access, not script_get");
        }
    }

    fn mk_principal(n: i64, name: &str) -> Principal {
        let now = intent_core::now_iso();
        Principal {
            id: PrincipalId::new(),
            github_user_id: Some(n),
            identity: Some(PrincipalIdentity {
                provider: "github".into(),
                host: "github.com".into(),
                external_user_id: n.to_string(),
            }),
            login: Some(name.into()),
            display_name: Some(name.into()),
            avatar_url: None,
            is_primary: false,
            created_at: now.clone(),
            updated_at: now,
        }
    }
    fn mk_event(ty: &str, ws: &str, data: Value) -> Event {
        Event {
            id: "ev".into(),
            workspace_id: WorkspaceId::from(ws),
            timestamp: intent_core::now_iso(),
            event_type: ty.into(),
            actor: EventActor::default(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data,
        }
    }
    fn mk_script(ws: &WorkspaceId, id: &str, purpose: ScriptPurpose) -> Script {
        Script {
            purpose,
            archived_at: None,
            last_run: None,
            id: id.into(),
            workspace_id: ws.0.clone(),
            name: id.into(),
            command: "echo ok".into(),
            cwd: None,
            env: None,
            mode: ScriptMode::Command,
            category: None,
            source: "user".into(),
            auto_start: None,
            created_at: intent_core::now_iso(),
            updated_at: None,
            remote_author: None,
            health_url: None,
            ready_pattern: None,
        }
    }

    let dir = tempfile::Builder::new()
        .prefix("intent-transport-gate-parity-")
        .tempdir()
        .unwrap();
    let store = Store::open(&dir.path().join("gate.db")).await.unwrap();
    let owner = store.get_primary_principal().await.unwrap();
    let ws = WorkspaceId::from("ws-main");
    let mut workspace = intent_core::chief_workspace();
    workspace.id = ws.clone();
    workspace.title = "Main".into();
    store.insert_workspace(&workspace).await.unwrap();

    let guest_owned_ws = WorkspaceId::from("ws-guest-owned");
    let mut g_ws = intent_core::chief_workspace();
    g_ws.id = guest_owned_ws.clone();
    g_ws.title = "GuestOwned".into();
    store.insert_workspace(&g_ws).await.unwrap();

    let member = mk_principal(801, "member");
    let owner_guest = mk_principal(802, "owner-guest");
    let manager_guest = mk_principal(803, "manager-guest");
    let collab_guest = mk_principal(804, "collab-guest");

    for p in [&owner_guest, &manager_guest, &collab_guest] {
        store.upsert_principal(p).await.unwrap();
    }
    let invite = HostInvite::new(
        "hi-gate".into(),
        owner.id.clone(),
        member.identity_key().unwrap(),
        "member".into(),
        "hi-gate-hash".into(),
        Some("hi-gate-secret".into()),
    )
    .unwrap();
    store.insert_host_invite(&invite).await.unwrap();
    let auth_gen = store
        .host_membership_state()
        .await
        .unwrap()
        .authorization_generation;
    store
        .join_host_by_invite(
            "hi-gate",
            &member,
            intent_store::HostJoinCredential::Proof {
                token_hash: "member-gate-tok",
                authorization_generation: auth_gen,
            },
        )
        .await
        .unwrap();

    // Seat guests.
    store
        .remove_workspace_member(&guest_owned_ws, &owner.id)
        .await
        .unwrap();
    store
        .add_workspace_member(&guest_owned_ws, &owner_guest.id, WorkspaceRole::Owner)
        .await
        .unwrap();
    store
        .add_workspace_member(&ws, &manager_guest.id, WorkspaceRole::Collaborator)
        .await
        .unwrap();
    store
        .set_workspace_guest_role(&ws, &manager_guest.id, WorkspaceRole::Manager, None)
        .await
        .unwrap();
    store
        .add_workspace_member(&ws, &collab_guest.id, WorkspaceRole::Collaborator)
        .await
        .unwrap();

    let saved_script = mk_script(&ws, "script-saved", ScriptPurpose::Saved);
    let oneoff_script = mk_script(&ws, "script-oneoff", ScriptPurpose::OneOff);
    store
        .upsert_script_in_workspace(&saved_script)
        .await
        .unwrap();
    store
        .upsert_script_in_workspace(&oneoff_script)
        .await
        .unwrap();

    let api = Arc::new(StoreBackedAccessApi {
        store: store.clone(),
        replica: AtomicBool::new(false),
        disable_epoch_cache: AtomicBool::new(false),
        access_calls: AtomicUsize::new(0),
        bump_during_read: AtomicBool::new(false),
        synthetic_epoch_offset: AtomicU64::new(0),
    });
    let dyn_api: Arc<dyn WorkspaceApi> = api.clone();

    // (a) Admin gets no MembershipGate (0 SQL always).
    let admin_caller = Caller::Wire {
        principal_id: owner.id.clone(),
        host_role: HostRole::Owner,
    };
    crate::context::with_request_context(true, Some(admin_caller), async {
        assert!(MembershipGate::for_current_caller(&dyn_api).is_none());
    })
    .await;

    let make_gate = |principal_id: PrincipalId, host_role: HostRole| {
        let dyn_api = Arc::clone(&dyn_api);
        async move {
            let caller = Caller::Wire {
                principal_id,
                host_role,
            };
            crate::context::with_request_context(true, Some(caller), async {
                MembershipGate::for_current_caller(&dyn_api).unwrap()
            })
            .await
        }
    };

    let mut member_gate = make_gate(member.id.clone(), HostRole::Member).await;
    let mut owner_guest_gate = make_gate(owner_guest.id.clone(), HostRole::Guest).await;
    let mut manager_gate = make_gate(manager_guest.id.clone(), HostRole::Guest).await;
    let mut collab_gate = make_gate(collab_guest.id.clone(), HostRole::Guest).await;

    let chat_ev = mk_event(
        intent_core::events::CHAT_STREAM_DELTA,
        ws.as_str(),
        json!({}),
    );
    let term_ev = mk_event(intent_core::events::TERMINAL_DATA, ws.as_str(), json!({}));
    let perm_ev = mk_event(
        intent_core::events::AGENT_PERMISSION_REQUEST,
        ws.as_str(),
        json!({}),
    );
    let perm_guest_owned_ev = mk_event(
        intent_core::events::AGENT_PERMISSION_REQUEST,
        guest_owned_ws.as_str(),
        json!({}),
    );
    let script_saved_ev = mk_event(
        intent_core::events::SCRIPT_OUTPUT,
        ws.as_str(),
        json!({"scriptId": "script-saved"}),
    );
    let script_oneoff_ev = mk_event(
        intent_core::events::SCRIPT_OUTPUT,
        ws.as_str(),
        json!({"scriptId": "script-oneoff"}),
    );
    let script_changed_saved_ev = mk_event(
        intent_core::events::SCRIPT_CHANGED,
        ws.as_str(),
        json!({"scriptId": "script-saved", "script": {"purpose": "saved"}}),
    );
    let script_changed_oneoff_ev = mk_event(
        intent_core::events::SCRIPT_CHANGED,
        ws.as_str(),
        json!({"scriptId": "script-oneoff", "script": {"purpose": "oneOff"}}),
    );
    let chief_chat_ev = mk_event(
        intent_core::events::CHAT_STREAM_DELTA,
        CHIEF_WORKSPACE_ID,
        json!({}),
    );
    let ws_deleted_ev = mk_event(WORKSPACE_DELETED, ws.as_str(), json!({}));
    let chief_deleted_ev = mk_event(WORKSPACE_DELETED, CHIEF_WORKSPACE_ID, json!({}));
    let client_other_ev = mk_event(
        intent_core::events::CLIENT_CONNECTED,
        "",
        json!({"principalId": "someone-else"}),
    );
    let client_self_collab_ev = mk_event(
        intent_core::events::CLIENT_CONNECTED,
        "",
        json!({"principalId": collab_guest.id.as_str()}),
    );

    // Cold primary checks: <= 1 access lookup each, exact role parity.
    api.take_calls();
    assert!(member_gate.allows(&chat_ev).await);
    assert_eq!(api.take_calls(), 1);

    // Warm primary cache hits for Member: 0 store calls across 50 events of every type!
    for _ in 0..50 {
        assert!(member_gate.allows(&chat_ev).await);
        assert!(member_gate.allows(&term_ev).await);
        assert!(member_gate.allows(&perm_ev).await);
        assert!(member_gate.allows(&script_saved_ev).await);
        assert!(member_gate.allows(&script_oneoff_ev).await);
        assert!(member_gate.allows(&client_other_ev).await);
        assert!(member_gate.allows(&ws_deleted_ev).await);
    }
    assert_eq!(
        api.take_calls(),
        0,
        "warm primary Member must issue 0 store calls"
    );

    // Member is denied on chief workspace (normal & WORKSPACE_DELETED).
    assert!(!member_gate.allows(&chief_chat_ev).await);
    assert!(!member_gate.allows(&chief_deleted_ev).await);
    assert_eq!(api.take_calls(), 1);

    // Owner Guest parity: manages owned workspace (permissions + all scripts), denied TERMINAL_DATA and other ws.
    assert!(owner_guest_gate.allows(&perm_guest_owned_ev).await);
    assert!(!owner_guest_gate.allows(&perm_ev).await);
    assert!(!owner_guest_gate.allows(&term_ev).await);
    api.take_calls();
    for _ in 0..20 {
        assert!(owner_guest_gate.allows(&perm_guest_owned_ev).await);
    }
    assert_eq!(api.take_calls(), 0);

    // Collaborator Guest parity: chat allowed, scripts/permissions/terminal denied, own client:* allowed; warm = 0 store calls.
    assert!(collab_gate.allows(&chat_ev).await);
    assert!(!collab_gate.allows(&script_saved_ev).await);
    assert!(!collab_gate.allows(&script_changed_saved_ev).await);
    assert!(!collab_gate.allows(&perm_ev).await);
    assert!(!collab_gate.allows(&term_ev).await);
    assert!(collab_gate.allows(&client_self_collab_ev).await);
    assert!(!collab_gate.allows(&client_other_ev).await);
    api.take_calls();
    for _ in 0..20 {
        assert!(collab_gate.allows(&chat_ev).await);
        assert!(!collab_gate.allows(&script_saved_ev).await);
    }
    assert_eq!(api.take_calls(), 0);

    // Manager Guest parity: saved script allowed, oneOff script denied, permissions/terminal denied.
    assert!(manager_gate.allows(&script_saved_ev).await);
    assert!(!manager_gate.allows(&script_oneoff_ev).await);
    assert!(manager_gate.allows(&script_changed_saved_ev).await);
    assert!(!manager_gate.allows(&script_changed_oneoff_ev).await);
    assert!(!manager_gate.allows(&perm_ev).await);
    assert!(!manager_gate.allows(&term_ev).await);
    api.take_calls();
    for _ in 0..20 {
        assert!(manager_gate.allows(&script_saved_ev).await);
        assert!(!manager_gate.allows(&script_oneoff_ev).await);
    }
    assert_eq!(
        api.take_calls(),
        0,
        "warm Manager Guest script checks must issue 0 calls"
    );

    // (b.1) Immediate revocation on script reclassification saved -> oneOff (NO async event!).
    let mut reclassified = saved_script.clone();
    reclassified.purpose = ScriptPurpose::OneOff;
    store
        .upsert_script_in_workspace(&reclassified)
        .await
        .unwrap();
    assert!(
        !manager_gate.allows(&script_saved_ev).await,
        "reclassifying saved -> oneOff must revoke immediately via auth_epoch"
    );
    assert_eq!(api.take_calls(), 1);
    // Re-cached as false -> 0 SQL on repeated chunks.
    assert!(!manager_gate.allows(&script_saved_ev).await);
    assert_eq!(api.take_calls(), 0);

    // Restore saved script -> immediately re-admitted; then archive -> immediately revoked.
    store
        .upsert_script_in_workspace(&saved_script)
        .await
        .unwrap();
    assert!(manager_gate.allows(&script_saved_ev).await);
    store
        .set_script_archived_at(&ws, "script-saved", Some(&intent_core::now_iso()))
        .await
        .unwrap();
    assert!(
        !manager_gate.allows(&script_saved_ev).await,
        "archiving saved script must revoke immediately via auth_epoch"
    );

    // (b.2) Immediate revocation on workspace guest removal (NO async event!).
    assert!(collab_gate.allows(&chat_ev).await);
    store
        .remove_workspace_guest(&ws, &collab_guest.id)
        .await
        .unwrap();
    assert!(
        !collab_gate.allows(&chat_ev).await,
        "removing workspace guest must revoke immediately via auth_epoch"
    );

    // (b.3) Immediate revocation on workspace archive (NO async event!).
    assert!(manager_gate.allows(&chat_ev).await);
    store
        .archive_workspace_detaching_guests(&ws, &intent_core::now_iso())
        .await
        .unwrap();
    assert!(
        !manager_gate.allows(&chat_ev).await,
        "archiving workspace must revoke non-owner guest immediately via auth_epoch"
    );
    // Owner guest retains access on their own archived workspace.
    store
        .archive_workspace_detaching_guests(&guest_owned_ws, &intent_core::now_iso())
        .await
        .unwrap();
    assert!(owner_guest_gate.allows(&perm_guest_owned_ev).await);

    // (b.4) Immediate revocation on host member demotion (NO async event!).
    assert!(member_gate.allows(&term_ev).await);
    assert!(member_gate.allows(&chat_ev).await);
    store.remove_host_member(&member.id).await.unwrap();
    assert!(
        !member_gate.allows(&term_ev).await,
        "host demotion must revoke TERMINAL_DATA immediately via auth_epoch"
    );
    assert!(
        !member_gate.allows(&chat_ev).await,
        "host demotion must revoke workspace CHAT_STREAM_DELTA immediately via auth_epoch"
    );

    // (b.5) Immediate revocation on workspace delete (NO async event!).
    assert!(owner_guest_gate.allows(&perm_guest_owned_ev).await);
    store.delete_workspace(&guest_owned_ws).await.unwrap();
    assert!(
        !owner_guest_gate.allows(&perm_guest_owned_ev).await,
        "deleting workspace must revoke owner guest immediately via auth_epoch"
    );

    // (b.6) Seqlock race: epoch bumped mid-read must NOT poison the cache.
    let mut race_gate = make_gate(owner_guest.id.clone(), HostRole::Guest).await;
    api.take_calls();
    api.bump_during_read.store(true, Ordering::SeqCst);
    assert!(!race_gate.allows(&perm_guest_owned_ev).await);
    assert_eq!(api.take_calls(), 1);
    assert!(
        race_gate.cached_epoch.is_none(),
        "concurrent epoch bump during read must not cache result"
    );
    // Next call must re-query rather than hit cache.
    assert!(!race_gate.allows(&perm_guest_owned_ev).await);
    assert_eq!(api.take_calls(), 1);

    // (c) Replica mode (auth_epoch() == None): <= 1 SQL per call, never caches, no map leak.
    api.replica.store(true, Ordering::SeqCst);
    let mut replica_gate = make_gate(owner_guest.id.clone(), HostRole::Guest).await;
    api.take_calls();
    for _ in 0..5 {
        assert!(!replica_gate.allows(&perm_guest_owned_ev).await);
    }
    assert_eq!(api.take_calls(), 5, "replica must query once per event");
    assert!(
        replica_gate.workspace_access.is_empty(),
        "replica must not leak cache entries"
    );
    assert!(
        replica_gate.script_saved.is_empty(),
        "replica must not leak script cache entries"
    );

    // (d) Primary with auth_epoch() == None (e.g. Postgres, where a replica
    //     can commit workspace.members.setRole out-of-process): separate store
    //     handle demoting Manager -> Collaborator takes effect immediately.
    api.replica.store(false, Ordering::SeqCst);
    api.disable_epoch_cache.store(true, Ordering::SeqCst);
    let shared_ws = WorkspaceId::new();
    let mut shared_ws_row = intent_core::chief_workspace();
    shared_ws_row.id = shared_ws.clone();
    shared_ws_row.title = "Shared".into();
    store.insert_workspace(&shared_ws_row).await.unwrap();
    let shared_mgr = mk_principal(806, "shared-mgr");
    store.upsert_principal(&shared_mgr).await.unwrap();
    store
        .add_workspace_member(&shared_ws, &shared_mgr.id, WorkspaceRole::Manager)
        .await
        .unwrap();
    store
        .upsert_script_in_workspace(&mk_script(&shared_ws, "shared-saved", ScriptPurpose::Saved))
        .await
        .unwrap();
    let shared_saved_ev = mk_event(
        intent_core::events::SCRIPT_OUTPUT,
        shared_ws.as_str(),
        json!({"scriptId": "shared-saved"}),
    );
    let mut cross_proc_gate = make_gate(shared_mgr.id.clone(), HostRole::Guest).await;
    api.take_calls();
    assert!(
        cross_proc_gate.allows(&shared_saved_ev).await,
        "Manager guest must initially see saved script events"
    );
    assert_eq!(api.take_calls(), 1);
    assert!(cross_proc_gate.workspace_access.is_empty());
    assert!(cross_proc_gate.script_saved.is_empty());

    // Demote via a separate Store handle (different AtomicU64, simulating a
    // Postgres replica committing workspace.members.setRole without touching
    // the primary's process-local epoch or emitting an async event).
    let other_handle = Store::open(&dir.path().join("gate.db")).await.unwrap();
    other_handle
        .set_workspace_guest_role(
            &shared_ws,
            &shared_mgr.id,
            WorkspaceRole::Collaborator,
            None,
        )
        .await
        .unwrap();
    assert!(
        !cross_proc_gate.allows(&shared_saved_ev).await,
        "demotion through separate store handle must be observed immediately when auth_epoch is None"
    );
    assert_eq!(api.take_calls(), 1);

    // (e) Map cap: workspace_access and script_saved stay bounded at
    //     MEMBERSHIP_GATE_MAX_CACHE_ENTRIES even on hosts with many workspaces/scripts.
    api.disable_epoch_cache.store(false, Ordering::SeqCst);
    store
        .set_workspace_guest_role(&shared_ws, &shared_mgr.id, WorkspaceRole::Manager, None)
        .await
        .unwrap();
    let mut capped_gate = make_gate(shared_mgr.id.clone(), HostRole::Guest).await;
    let total = MEMBERSHIP_GATE_MAX_CACHE_ENTRIES + 16;
    for i in 0..total {
        let ev = mk_event(
            intent_core::events::CHAT_STREAM_DELTA,
            &format!("ws-cap-{i}"),
            json!({}),
        );
        assert!(!capped_gate.allows(&ev).await);
    }
    assert_eq!(
        capped_gate.workspace_access.len(),
        MEMBERSHIP_GATE_MAX_CACHE_ENTRIES,
        "workspace_access must stay capped"
    );
    // Re-seed with a fresh gate on shared_ws (where shared_mgr is Manager) to
    // exercise script_saved capping.
    let mut script_capped_gate = make_gate(shared_mgr.id.clone(), HostRole::Guest).await;
    for i in 0..total {
        let ev = mk_event(
            intent_core::events::SCRIPT_OUTPUT,
            shared_ws.as_str(),
            json!({"scriptId": format!("script-cap-{i}")}),
        );
        assert!(!script_capped_gate.allows(&ev).await);
    }
    assert_eq!(
        script_capped_gate.script_saved.len(),
        MEMBERSHIP_GATE_MAX_CACHE_ENTRIES,
        "script_saved must stay capped"
    );
}

#[tokio::test]
async fn membership_side_subscription_observes_host_members_changed_and_workspace_deleted() {
    use intent_core::{BoxFuture, EventDeliveryAccess, HostRole};
    use intent_services::EventBus;
    use intent_store::Store;
    use std::sync::atomic::AtomicUsize;

    struct EpochApi {
        epoch: AtomicU64,
        role: std::sync::Mutex<HostRole>,
        ws_exists: std::sync::atomic::AtomicBool,
        calls: AtomicUsize,
    }
    impl WorkspaceApi for EpochApi {
        fn auth_epoch(&self) -> Option<u64> {
            Some(self.epoch.load(Ordering::SeqCst))
        }
        fn event_delivery_access(
            &self,
            _: PrincipalId,
            ws: Option<WorkspaceId>,
            _: Option<String>,
        ) -> BoxFuture<'_, intent_core::Result<EventDeliveryAccess>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let role = *self.role.lock().unwrap();
            let exists = self.ws_exists.load(Ordering::SeqCst)
                && ws.as_ref().is_some_and(|w| w.as_str() == "ws-1");
            Box::pin(async move {
                Ok(EventDeliveryAccess {
                    host_role: Some(role),
                    workspace_accessible: exists && role == HostRole::Member,
                    can_manage: exists && role == HostRole::Member,
                    my_role: (exists && role == HostRole::Member)
                        .then_some(intent_core::WorkspaceRole::Collaborator),
                    script_is_active_saved: false,
                })
            })
        }
    }

    let dir = tempfile::Builder::new()
        .prefix("intent-transport-gate-parity-")
        .tempdir()
        .unwrap();
    let store = Store::open(&dir.path().join("gate.db")).await.unwrap();
    let bus = EventBus::new(store);
    let api = Arc::new(EpochApi {
        epoch: AtomicU64::new(1),
        role: std::sync::Mutex::new(HostRole::Member),
        ws_exists: std::sync::atomic::AtomicBool::new(true),
        calls: AtomicUsize::new(0),
    });
    let dyn_api: Arc<dyn WorkspaceApi> = api.clone();
    let caller = Caller::Wire {
        principal_id: PrincipalId::new(),
        host_role: HostRole::Member,
    };
    let (out_tx, mut rx) = crate::conn::outbound_channel();
    let mut subs = crate::conn::ConnSubs::default();
    let frame = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "events.subscribe",
        "params": { "eventTypes": ["note:*"], "workspaceId": "ws-1" }
    });
    let fast = classify(&frame).unwrap();
    let accepted = crate::context::with_request_context(true, Some(caller), async {
        crate::conn::handle_fast_path(fast, &dyn_api, &bus, &out_tx, &mut subs).await
    })
    .await;
    assert!(accepted);
    let _reply = rx.priority.recv().await.unwrap();

    // Prime cache with a note event on ws-1.
    let new_ev = |ty: &str, ws: &str, data: Value| intent_store::NewEvent {
        workspace_id: WorkspaceId::from(ws),
        timestamp: intent_core::now_iso(),
        event_type: ty.into(),
        actor: EventActor {
            actor_type: ActorType::System,
            id: Some("system".into()),
            ..Default::default()
        },
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data,
    };
    bus.publish(&new_ev(
        intent_core::events::NOTE_UPDATED,
        "ws-1",
        json!({}),
    ))
    .await
    .unwrap();
    let _ = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(2)),
        rx.bulk.recv(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(api.calls.swap(0, Ordering::SeqCst), 1);

    // Without bumping epoch, publish HOST_MEMBERS_CHANGED (empty workspaceId!):
    // the side subscription MUST receive it and clear the cached role!
    *api.role.lock().unwrap() = HostRole::Guest;
    bus.publish(&new_ev(
        HOST_MEMBERS_CHANGED,
        "",
        json!({"action": "removed"}),
    ))
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    bus.publish(&new_ev(
        intent_core::events::NOTE_UPDATED,
        "ws-1",
        json!({}),
    ))
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_millis(250)),
            rx.bulk.recv(),
        )
        .await
        .is_err(),
        "HOST_MEMBERS_CHANGED on side subscription must clear cache and deny subsequent note event"
    );
    assert!(api.calls.swap(0, Ordering::SeqCst) >= 1);

    // Restore Member, re-prime cache, then publish WORKSPACE_DELETED (without bumping epoch):
    // side subscription MUST clear cache and deny subsequent note event.
    *api.role.lock().unwrap() = HostRole::Member;
    api.epoch.fetch_add(1, Ordering::SeqCst);
    bus.publish(&new_ev(
        intent_core::events::NOTE_UPDATED,
        "ws-1",
        json!({}),
    ))
    .await
    .unwrap();
    let _ = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(2)),
        rx.bulk.recv(),
    )
    .await
    .unwrap()
    .unwrap();
    api.calls.swap(0, Ordering::SeqCst);

    api.ws_exists.store(false, Ordering::SeqCst);
    bus.publish(&new_ev(WORKSPACE_DELETED, "ws-1", json!({})))
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    bus.publish(&new_ev(
        intent_core::events::NOTE_UPDATED,
        "ws-1",
        json!({}),
    ))
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_millis(250)),
            rx.bulk.recv(),
        )
        .await
        .is_err(),
        "WORKSPACE_DELETED on side subscription must clear cache and deny subsequent note event"
    );
    assert!(api.calls.swap(0, Ordering::SeqCst) >= 1);

    drop(subs);
}
