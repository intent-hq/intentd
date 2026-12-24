//! Unit tests for the pure `subscription.push` fast-path helpers.

use super::*;
use intent_core::{ActorType, EventActor};

fn parse(s: &str) -> Value {
    serde_json::from_str(s).unwrap()
}

#[test]
fn classify_routes_note_subscribe_and_unsubscribe() {
    let sub = parse(
        r#"{"jsonrpc":"2.0","id":1,"method":"note.subscribe","params":{"workspaceId":"ws-1"}}"#,
    );
    assert!(matches!(
        classify(&sub),
        Some(SubFastPath::Subscribe {
            channel: Channel::Note,
            ..
        })
    ));

    let unsub = parse(
        r#"{"jsonrpc":"2.0","id":2,"method":"note.unsubscribe","params":{"subscriptionId":"ws-sub-1"}}"#,
    );
    assert!(matches!(
        classify(&unsub),
        Some(SubFastPath::Unsubscribe { .. })
    ));
}

#[test]
fn classify_routes_tb5_channels() {
    let cases = [
        (
            r#"{"jsonrpc":"2.0","id":1,"method":"task.subscribe","params":{"workspaceId":"w"}}"#,
            Channel::Task,
        ),
        (
            r#"{"jsonrpc":"2.0","id":1,"method":"workspace.subscribe","params":{}}"#,
            Channel::Workspace,
        ),
        (
            r#"{"jsonrpc":"2.0","id":1,"method":"comment.subscribe","params":{"workspaceId":"w","noteId":"n"}}"#,
            Channel::Comment,
        ),
    ];
    for (frame, want) in cases {
        match classify(&parse(frame)) {
            Some(SubFastPath::Subscribe { channel, .. }) => assert_eq!(channel, want),
            _ => panic!("expected Subscribe({want:?}) for {frame}"),
        }
    }
    for method in [
        "task.unsubscribe",
        "workspace.unsubscribe",
        "comment.unsubscribe",
    ] {
        let frame = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"{method}","params":{{"subscriptionId":"s"}}}}"#
        );
        assert!(matches!(
            classify(&parse(&frame)),
            Some(SubFastPath::Unsubscribe { .. })
        ));
    }
}

#[test]
fn classify_disambiguates_agent_channel_from_deprecated_alias() {
    // No `eventTypes` → the new collection channel fast-path.
    match classify(&parse(
        r#"{"jsonrpc":"2.0","id":1,"method":"agent.subscribe","params":{"workspaceId":"w"}}"#,
    )) {
        Some(SubFastPath::Subscribe {
            channel: Channel::Agent,
            ..
        }) => {}
        _ => panic!("expected Subscribe(Agent)"),
    }
    // `eventTypes` present → the deprecated service alias; fall through to router.
    assert!(classify(&parse(
        r#"{"jsonrpc":"2.0","id":1,"method":"agent.subscribe","params":{"workspaceId":"w","eventTypes":["agent:*"]}}"#
    ))
    .is_none());
    // Bare `{ subscriptionId }` → our fast-path unsubscribe.
    assert!(matches!(
        classify(&parse(
            r#"{"jsonrpc":"2.0","id":1,"method":"agent.unsubscribe","params":{"subscriptionId":"s"}}"#
        )),
        Some(SubFastPath::Unsubscribe { .. })
    ));
    // `workspaceId` present → the deprecated alias; fall through to router.
    assert!(classify(&parse(
        r#"{"jsonrpc":"2.0","id":1,"method":"agent.unsubscribe","params":{"workspaceId":"w","subscriptionId":"s"}}"#
    ))
    .is_none());
}

#[test]
fn classify_routes_chat_channel() {
    // `chat.subscribe` is a distinct method name; it routes to the chat channel
    // without colliding with the `agent.*` alias/deprecated paths.
    match classify(&parse(
        r#"{"jsonrpc":"2.0","id":1,"method":"chat.subscribe","params":{"agentId":"agent-1"}}"#,
    )) {
        Some(SubFastPath::Subscribe {
            channel: Channel::Chat,
            ..
        }) => {}
        _ => panic!("expected Subscribe(Chat)"),
    }
    assert!(matches!(
        classify(&parse(
            r#"{"jsonrpc":"2.0","id":2,"method":"chat.unsubscribe","params":{"subscriptionId":"ws-sub-1"}}"#
        )),
        Some(SubFastPath::Unsubscribe { .. })
    ));
}

#[test]
fn chat_params_require_agent_id() {
    let ok = parse(r#"{"agentId":"agent-1","replaceGroup":"chat:agent-1"}"#);
    let p = parse_chat_subscribe_params(ok.as_object().unwrap()).unwrap();
    assert_eq!(p.agent_id, "agent-1");
    assert_eq!(p.replace_group.as_deref(), Some("chat:agent-1"));
    assert_eq!(p.since_message_id, None);

    for bad in [r"{}", r#"{"agentId":""}"#, r#"{"agentId":5}"#] {
        let v = parse(bad);
        let err = parse_chat_subscribe_params(v.as_object().unwrap()).unwrap_err();
        assert!(err.contains("agentId is required"));
    }
}

#[test]
fn chat_params_snapshot_limit_defaults_and_boundaries() {
    for (params, expected) in [
        (json!({"agentId":"a"}), 20),
        (json!({"agentId":"a", "limit":null}), 20),
        (json!({"agentId":"a", "limit":1}), 1),
        (json!({"agentId":"a", "limit":5}), 5),
        (json!({"agentId":"a", "limit":50}), 50),
        (json!({"agentId":"a", "limit":200}), 200),
    ] {
        assert_eq!(
            parse_chat_subscribe_params(params.as_object().unwrap())
                .unwrap()
                .limit,
            expected
        );
    }
}

#[test]
fn chat_params_reject_invalid_snapshot_limits() {
    for limit in [
        json!(0),
        json!(-1),
        json!(201),
        json!(u64::MAX),
        json!(1.5),
        json!(5.0),
        json!("50"),
        json!(true),
        json!([]),
        json!({}),
    ] {
        let params = json!({"agentId": "a", "limit": limit});
        let err = parse_chat_subscribe_params(params.as_object().unwrap()).unwrap_err();
        assert!(err.contains("limit"), "{params}: {err}");
    }
}

#[test]
fn chat_params_since_message_id() {
    // A non-empty string is captured for the §7.1 resume path.
    let ok = parse(r#"{"agentId":"agent-1","sinceMessageId":"msg-42"}"#);
    let p = parse_chat_subscribe_params(ok.as_object().unwrap()).unwrap();
    assert_eq!(p.since_message_id.as_deref(), Some("msg-42"));

    // Absent / null / empty string all mean "no resume".
    for none in [
        r#"{"agentId":"a"}"#,
        r#"{"agentId":"a","sinceMessageId":null}"#,
        r#"{"agentId":"a","sinceMessageId":""}"#,
    ] {
        let v = parse(none);
        let p = parse_chat_subscribe_params(v.as_object().unwrap()).unwrap();
        assert_eq!(p.since_message_id, None, "no resume for {none}");
    }

    // A present non-string value is a -32602 error.
    for bad in [
        r#"{"agentId":"a","sinceMessageId":5}"#,
        r#"{"agentId":"a","sinceMessageId":["m"]}"#,
    ] {
        let v = parse(bad);
        let err = parse_chat_subscribe_params(v.as_object().unwrap()).unwrap_err();
        assert!(err.contains("sinceMessageId must be a string"), "{bad}");
    }
}

#[test]
fn chat_params_delta_encoding() {
    // "incremental" opts into append-only text deltas (monorepo#2675).
    let inc = parse(r#"{"agentId":"a","deltaEncoding":"incremental"}"#);
    let p = parse_chat_subscribe_params(inc.as_object().unwrap()).unwrap();
    assert_eq!(p.delta_encoding, DeltaEncoding::Incremental);

    // Absent / null / "full" all select the default full-text encoding.
    for full in [
        r#"{"agentId":"a"}"#,
        r#"{"agentId":"a","deltaEncoding":null}"#,
        r#"{"agentId":"a","deltaEncoding":"full"}"#,
    ] {
        let v = parse(full);
        let p = parse_chat_subscribe_params(v.as_object().unwrap()).unwrap();
        assert_eq!(p.delta_encoding, DeltaEncoding::Full, "full for {full}");
    }

    // Any other value is a -32602 error, never silently ignored.
    for bad in [
        r#"{"agentId":"a","deltaEncoding":"Incremental"}"#,
        r#"{"agentId":"a","deltaEncoding":""}"#,
        r#"{"agentId":"a","deltaEncoding":5}"#,
        r#"{"agentId":"a","deltaEncoding":["incremental"]}"#,
    ] {
        let v = parse(bad);
        let err = parse_chat_subscribe_params(v.as_object().unwrap()).unwrap_err();
        assert!(err.contains("deltaEncoding"), "{bad}: {err}");
    }
}

#[test]
fn stamp_delta_encoding_echoes_only_incremental() {
    // Incremental snapshots carry the echo (seq-0 and lag recovery alike).
    let mut snapshot = json!({ "agentId": "a", "messages": [] });
    stamp_delta_encoding(&mut snapshot, DeltaEncoding::Incremental);
    assert_eq!(snapshot["deltaEncoding"], "incremental");

    // Full-mode snapshots stay byte-identical to the pre-#2675 shape.
    let mut snapshot = json!({ "agentId": "a", "messages": [] });
    stamp_delta_encoding(&mut snapshot, DeltaEncoding::Full);
    assert!(snapshot.get("deltaEncoding").is_none());
}

#[test]
fn chat_channel_tails_stream_family_message_and_transcript_mutations() {
    let chat = channel_event_types(Channel::Chat);
    assert_eq!(
        chat,
        vec![
            "chat:stream:delta".to_string(),
            "agent:tool:call".to_string(),
            "agent:stream:end".to_string(),
            "agent:message".to_string(),
            "agent:updated".to_string(),
        ]
    );
    assert!(!channel_is_global(Channel::Chat));
}

/// Multiplayer w3: every type a collaborator-callable subscription channel
/// tails is on the collaborator event allowlist, so the match-time
/// `collaborator_only` guard never silently starves a channel a guest may
/// open (`note` / `task` / `agent` / `workspace` / `comment` / `chat` are all
/// in `COLLABORATOR_METHODS`). A channel that starts tailing an owner-only
/// type must either vet it in `COLLABORATOR_EVENT_TYPES` or be removed from
/// the method allowlist.
#[test]
fn channel_event_types_are_all_collaborator_visible() {
    for channel in [
        Channel::Note,
        Channel::Task,
        Channel::Agent,
        Channel::Workspace,
        Channel::Comment,
        Channel::Chat,
    ] {
        let types = channel_event_types(channel);
        assert!(!types.is_empty(), "{channel:?} tails no types");
        let hidden: Vec<&String> = types
            .iter()
            // A workspace channel consumes the global role invalidation
            // internally and re-reads caller-scoped rows; it never forwards
            // the event payload (including the unrelated principal id).
            .filter(|t| {
                // Workspace consumes these as invalidations only. The
                // member-execution filter admits git-root events, and the
                // delta re-reads an authorized row without their host paths.
                !(channel == Channel::Workspace
                    && matches!(
                        t.as_str(),
                        intent_core::events::HOST_MEMBERS_CHANGED
                            | intent_core::events::GIT_ROOT_REGISTERED
                            | intent_core::events::GIT_ROOT_UPDATED
                            | intent_core::events::GIT_ROOT_UNREGISTERED
                    ))
            })
            .filter(|t| !intent_core::events::is_collaborator_event_type(t))
            .collect();
        assert!(
            hidden.is_empty(),
            "{channel:?} channel tails types outside COLLABORATOR_EVENT_TYPES: {hidden:?}"
        );
    }
}

#[test]
fn comment_params_require_workspace_and_note() {
    let ok = parse(r#"{"workspaceId":"w","noteId":"n","replaceGroup":"comment:n"}"#);
    let p = parse_comment_subscribe_params(ok.as_object().unwrap()).unwrap();
    assert_eq!(p.workspace_id, "w");
    assert_eq!(p.note_id, "n");
    assert_eq!(p.replace_group.as_deref(), Some("comment:n"));

    for bad in [r"{}", r#"{"workspaceId":"w"}"#, r#"{"noteId":"n"}"#] {
        let v = parse(bad);
        assert!(parse_comment_subscribe_params(v.as_object().unwrap()).is_err());
    }
}

#[test]
fn workspace_params_are_global() {
    let v = parse(r#"{"replaceGroup":"workspaces"}"#);
    let p = parse_workspace_subscribe_params(v.as_object().unwrap()).unwrap();
    assert_eq!(p.replace_group.as_deref(), Some("workspaces"));
    // No workspaceId needed.
    let empty = parse(r"{}");
    assert!(parse_workspace_subscribe_params(empty.as_object().unwrap()).is_ok());
}

#[test]
fn channel_name_covers_every_channel() {
    assert_eq!(channel_name(Channel::Note), "note");
    assert_eq!(channel_name(Channel::Task), "task");
    assert_eq!(channel_name(Channel::Agent), "agent");
    assert_eq!(channel_name(Channel::Workspace), "workspace");
    assert_eq!(channel_name(Channel::Comment), "comment");
    assert_eq!(channel_name(Channel::Chat), "chat");
}

#[test]
fn slow_snapshot_warn_fires_only_above_threshold() {
    let threshold = Duration::from_millis(200);
    assert!(
        maybe_warn_slow_snapshot("chat", "agent-1", Duration::from_millis(201), threshold, 1),
        "above the threshold must WARN"
    );
    assert!(
        !maybe_warn_slow_snapshot("chat", "agent-1", Duration::from_millis(200), threshold, 1),
        "at the threshold must not WARN"
    );
    assert!(
        !maybe_warn_slow_snapshot("note", "ws-1", Duration::from_millis(3), threshold, 1),
        "below the threshold must not WARN"
    );
}

#[test]
fn slow_snapshot_warn_carries_channel_scope_and_counts() {
    let lines = crate::protocol::test_capture::capture_events(|| {
        maybe_warn_slow_snapshot(
            "chat",
            "agent-1",
            Duration::from_millis(950),
            Duration::from_millis(200),
            3,
        );
    });
    assert_eq!(lines.len(), 1, "exactly one WARN event: {lines:?}");
    let (level, rendered) = &lines[0];
    assert_eq!(*level, tracing::Level::WARN);
    for needle in [
        "channel=\"chat\"",
        "scope=\"agent-1\"",
        "elapsed_ms=950.0",
        "threshold_ms=200",
        "in_flight=3",
        "exceeded duration budget",
    ] {
        assert!(
            rendered.contains(needle),
            "missing `{needle}` in {rendered}"
        );
    }
}

#[test]
fn slow_snapshot_warn_logs_fractional_millis_for_marginal_breach() {
    // A 200.5ms breach of a 200ms budget must not truncate to
    // elapsed_ms=200 == threshold_ms=200 (indistinguishable from a
    // non-breach in threshold-based log queries).
    let lines = crate::protocol::test_capture::capture_events(|| {
        maybe_warn_slow_snapshot(
            "note",
            "ws-1",
            Duration::from_micros(200_500),
            Duration::from_millis(200),
            1,
        );
    });
    assert_eq!(lines.len(), 1, "exactly one WARN event: {lines:?}");
    let rendered = &lines[0].1;
    assert!(
        rendered.contains("elapsed_ms=200.5"),
        "fractional elapsed_ms preserved in {rendered}"
    );
    assert!(
        rendered.contains("threshold_ms=200"),
        "threshold_ms present in {rendered}"
    );
}

#[test]
fn chat_lifecycle_records_carry_the_triage_fields() {
    let snapshot = json!({
        "agentId": "agent-1",
        "messages": [{ "id": "msg-1" }, { "id": "msg-2" }],
        "resumed": true,
    });
    let lines = crate::protocol::test_capture::capture_events(|| {
        trace_chat_subscribe("agent-1", "ws-sub-7", true);
        trace_chat_snapshot("agent-1", "ws-sub-7", &snapshot);
        trace_chat_forwarder_exit("agent-1", "ws-sub-7", "client_closed");
        trace_chat_teardown("agent-1", "ws-sub-7");
    });
    assert_eq!(lines.len(), 4, "one record per stage: {lines:?}");
    for (level, rendered) in &lines {
        assert_eq!(*level, tracing::Level::INFO);
        assert!(
            rendered.contains("channel=\"chat\"")
                && rendered.contains("scope=\"agent-1\"")
                && rendered.contains("subscription_id=\"ws-sub-7\""),
            "every stage carries channel/scope/subscription id: {rendered}"
        );
    }
    assert!(lines[0].1.contains("stage=\"subscribe\"") && lines[0].1.contains("since=true"));
    assert!(
        lines[1].1.contains("stage=\"snapshot\"")
            && lines[1].1.contains("resumed=true")
            && lines[1].1.contains("page_size=2"),
        "the snapshot record carries the resume result and page size: {}",
        lines[1].1
    );
    assert!(
        lines[2].1.contains("stage=\"forwarder_exit\"")
            && lines[2].1.contains("reason=\"client_closed\""),
        "the exit record names why the forwarder stopped: {}",
        lines[2].1
    );
    assert!(lines[3].1.contains("stage=\"teardown\""));
}

#[test]
fn chat_snapshot_record_keeps_resumed_tri_state() {
    // `resumed` mirrors the snapshot key verbatim: a snapshot without it (no
    // resume requested, or a page degraded by a read failure) omits the field
    // so it stays distinguishable from a FAILED resume, which logs an
    // explicit `false`. `page_size` still defaults to 0 rather than vanishing.
    let lines = crate::protocol::test_capture::capture_events(|| {
        trace_chat_snapshot("agent-1", "ws-sub-8", &json!({}));
        trace_chat_snapshot(
            "agent-1",
            "ws-sub-9",
            &json!({ "resumed": false, "messages": [] }),
        );
    });
    assert_eq!(lines.len(), 2, "exactly two INFO events: {lines:?}");
    let no_resume = &lines[0].1;
    assert!(
        !no_resume.contains("resumed=") && no_resume.contains("page_size=0"),
        "an absent resume key omits the field, page_size still defaults: {no_resume}"
    );
    let failed_resume = &lines[1].1;
    assert!(
        failed_resume.contains("resumed=false") && failed_resume.contains("page_size=0"),
        "a declined resume logs an explicit false: {failed_resume}"
    );
}

/// Conn-level lifecycle wiring: a REAL `chat.subscribe` through
/// [`crate::conn::handle_sub_fast_path`] under a capturing subscriber must
/// emit `subscribe` + `snapshot` records whose `resumed`/`page_size` stay in
/// sync with the emitted seq-0 frame (built by [`chat_snapshot`]),
/// `chat.unsubscribe` and connection close (registry drop) must each close a
/// chat entry with exactly one `teardown`, and a non-chat subscription must
/// contribute NO lifecycle records — so a refactor that drops a call site or
/// renames a snapshot key fails here, not in production triage.
mod conn_lifecycle {
    use std::sync::Arc;

    use intent_core::{AgentId, BoxFuture, Result, WorkspaceApi, WorkspaceId};
    use intent_services::EventBus;
    use intent_store::Store;
    use serde_json::{json, Value};

    use crate::conn::{
        handle_sub_fast_path, outbound_channel, ConnSubs, OutboundReceiver, OutboundSender,
    };
    use crate::subscriptions::classify;

    /// Two persisted messages, no live turn: the seq-0 page is deterministic.
    struct TwoMessageApi;

    impl WorkspaceApi for TwoMessageApi {
        fn agent_get_conversation(
            &self,
            agent_id: AgentId,
            _limit: Option<i64>,
            _workspace_id: Option<WorkspaceId>,
            _page_token: Option<String>,
            _around_message_id: Option<String>,
            _around_index: Option<i64>,
            _projection: Option<intent_core::ConversationProjection>,
            _include_in_progress: bool,
        ) -> BoxFuture<'_, Result<Value>> {
            Box::pin(async move {
                Ok(json!({
                    "agentId": agent_id.as_str(),
                    "messages": [
                        { "id": "m-1", "role": "user", "seq": 0 },
                        { "id": "m-2", "role": "assistant", "seq": 1 },
                    ],
                    "truncated": false,
                    "totalMessages": 2,
                    "nextToken": Value::Null,
                }))
            })
        }
    }

    /// Drive one classified subscribe frame through the real fast-path and
    /// return the priority-lane reply plus the seq-0 `subscription.push`.
    async fn subscribe(
        raw: &Value,
        api: &Arc<dyn WorkspaceApi>,
        bus: &EventBus,
        out_tx: &OutboundSender,
        rx: &mut OutboundReceiver,
        subs: &mut ConnSubs,
    ) -> (Value, Value) {
        let sub = classify(raw).expect("frame classifies as a fast-path subscribe");
        assert!(handle_sub_fast_path(sub, api, bus, out_tx, subs).await);
        let reply: Value = serde_json::from_str(&rx.priority.recv().await.unwrap()).unwrap();
        let push: Value = serde_json::from_str(&rx.recv().await.unwrap()).unwrap();
        (reply, push)
    }

    #[test]
    fn real_chat_subscribe_emits_in_sync_lifecycle_records() {
        // Current-thread runtime: every spawned task (bus delivery, chat
        // forwarder) runs on THIS thread while `block_on` polls, so the
        // thread-default capturing subscriber sees their records too.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut plain_snapshot = Value::Null;
        let mut resume_snapshot = Value::Null;
        let lines = crate::protocol::test_capture::capture_events(|| {
            rt.block_on(async {
                let dir = tempfile::Builder::new()
                    .prefix("intent-transport-conn-lifecycle-")
                    .tempdir()
                    .unwrap();
                let store = Store::open(&dir.path().join("bus.db")).await.unwrap();
                let bus = EventBus::new(store);
                let api: Arc<dyn WorkspaceApi> = Arc::new(TwoMessageApi);
                let (out_tx, mut rx) = outbound_channel();
                let mut subs = ConnSubs::default();

                // 1. A plain chat.subscribe: no resume requested.
                let (reply, push) = subscribe(
                    &json!({"jsonrpc":"2.0","id":1,"method":"chat.subscribe",
                            "params":{"agentId":"agent-1"}}),
                    &api,
                    &bus,
                    &out_tx,
                    &mut rx,
                    &mut subs,
                )
                .await;
                let chat_sub_id = reply["result"]["subscriptionId"]
                    .as_str()
                    .expect("reply carries the subscription id")
                    .to_string();
                plain_snapshot = push["params"]["snapshot"].clone();

                // 2. A resume that misses the page: `resumed: false` on the wire.
                let (_, push) = subscribe(
                    &json!({"jsonrpc":"2.0","id":2,"method":"chat.subscribe",
                            "params":{"agentId":"agent-1","sinceMessageId":"m-unknown"}}),
                    &api,
                    &bus,
                    &out_tx,
                    &mut rx,
                    &mut subs,
                )
                .await;
                resume_snapshot = push["params"]["snapshot"].clone();

                // 3. A non-chat subscription: no lifecycle records of its own.
                let sub = classify(&json!({"jsonrpc":"2.0","id":3,"method":"note.subscribe",
                                           "params":{"workspaceId":"ws-1"}}))
                .unwrap();
                assert!(handle_sub_fast_path(sub, &api, &bus, &out_tx, &mut subs).await);
                let _ = rx.priority.recv().await.unwrap();
                let _ = rx.bulk.recv().await.unwrap();

                // 4. A real chat.unsubscribe tears down the first subscription…
                let sub = classify(&json!({"jsonrpc":"2.0","id":4,"method":"chat.unsubscribe",
                                           "params":{"subscriptionId": chat_sub_id}}))
                .unwrap();
                assert!(handle_sub_fast_path(sub, &api, &bus, &out_tx, &mut subs).await);
                let _ = rx.priority.recv().await.unwrap();

                // 5. …and connection close (registry drop) tears down the rest:
                // one record for the remaining chat entry, none for note.
                drop(subs);
            });
        });

        let records: Vec<&str> = lines
            .iter()
            .map(|(_, rendered)| rendered.as_str())
            .filter(|rendered| rendered.contains("chat subscription lifecycle"))
            .collect();
        assert_eq!(
            records.len(),
            6,
            "2 subscribes + 2 snapshots + 2 teardowns, chat only: {records:#?}"
        );
        assert!(
            records[0].contains("stage=\"subscribe\"") && records[0].contains("since=false"),
            "plain subscribe record: {}",
            records[0]
        );
        // Snapshot record ↔ frame key sync: `page_size` counts the emitted
        // `messages` array, and `resumed` mirrors the frame's key — omitted
        // when the snapshot carries none, explicit `false` on a declined
        // resume. A renamed key in `chat_snapshot` breaks this pairing.
        assert_eq!(plain_snapshot["messages"].as_array().unwrap().len(), 2);
        assert!(plain_snapshot.get("resumed").is_none());
        assert!(
            records[1].contains("stage=\"snapshot\"")
                && records[1].contains("page_size=2")
                && !records[1].contains("resumed="),
            "no-resume snapshot record stays in sync with the frame: {}",
            records[1]
        );
        assert!(
            records[2].contains("stage=\"subscribe\"") && records[2].contains("since=true"),
            "resume subscribe record: {}",
            records[2]
        );
        assert_eq!(resume_snapshot["resumed"], json!(false));
        assert!(
            records[3].contains("stage=\"snapshot\"")
                && records[3].contains("resumed=false")
                && records[3].contains("page_size=2"),
            "declined-resume snapshot record stays in sync with the frame: {}",
            records[3]
        );
        assert!(
            records[4].contains("stage=\"teardown\""),
            "chat.unsubscribe closes the record: {}",
            records[4]
        );
        assert!(
            records[5].contains("stage=\"teardown\""),
            "registry drop closes the record: {}",
            records[5]
        );
    }
}

#[test]
fn snapshot_warn_threshold_parses_override_and_falls_back() {
    assert_eq!(
        snapshot_warn_threshold_from(Some("50".to_string())),
        Duration::from_millis(50)
    );
    assert_eq!(
        snapshot_warn_threshold_from(Some(" 75 ".to_string())),
        Duration::from_millis(75)
    );
    assert_eq!(
        snapshot_warn_threshold_from(Some("nonsense".to_string())),
        Duration::from_millis(DEFAULT_SNAPSHOT_DURATION_WARN_MS)
    );
    assert_eq!(
        snapshot_warn_threshold_from(None),
        Duration::from_millis(DEFAULT_SNAPSHOT_DURATION_WARN_MS)
    );
}

#[test]
fn snapshot_timer_tracks_in_flight_count() {
    let base = SNAPSHOT_IN_FLIGHT.load(Ordering::Relaxed);
    let t1 = SnapshotTimer::start(Channel::Chat, "agent-1");
    let t2 = SnapshotTimer::start(Channel::Note, "ws-1");
    assert_eq!(SNAPSHOT_IN_FLIGHT.load(Ordering::Relaxed), base + 2);
    t1.snapshot_emitted();
    assert_eq!(
        SNAPSHOT_IN_FLIGHT.load(Ordering::Relaxed),
        base + 1,
        "a completed snapshot releases its slot"
    );
    drop(t2);
    assert_eq!(
        SNAPSHOT_IN_FLIGHT.load(Ordering::Relaxed),
        base,
        "an abandoned timer (send failure) still releases its slot"
    );
}

#[test]
fn channel_event_types_exclude_chat_stream() {
    let agent = channel_event_types(Channel::Agent);
    assert!(agent.iter().any(|t| t == "agent:deleted"));
    assert!(
        !agent.iter().any(|t| t.starts_with("agent:stream:")),
        "chat-stream family must be excluded (design R7)"
    );
    assert!(channel_is_global(Channel::Workspace));
    assert!(!channel_is_global(Channel::Task));
}

#[test]
fn classify_falls_through_for_other_methods_and_bad_envelope() {
    // The legacy firehose method is NOT a subscription channel.
    assert!(classify(&parse(
        r#"{"jsonrpc":"2.0","id":1,"method":"events.subscribe","params":{"eventTypes":["note:*"]}}"#
    ))
    .is_none());
    // A request/response note method falls through to the dispatcher.
    assert!(classify(&parse(r#"{"jsonrpc":"2.0","id":1,"method":"note.list"}"#)).is_none());
    // Wrong jsonrpc version.
    assert!(classify(&parse(
        r#"{"jsonrpc":"1.0","id":1,"method":"note.subscribe"}"#
    ))
    .is_none());
    // Bad id type (object) → fall through so the dispatcher returns -32600.
    assert!(classify(&parse(
        r#"{"jsonrpc":"2.0","id":{},"method":"note.subscribe"}"#
    ))
    .is_none());
    // Not an object.
    assert!(classify(&parse("[]")).is_none());
}

#[test]
fn classify_notification_has_no_id() {
    let notif =
        parse(r#"{"jsonrpc":"2.0","method":"note.subscribe","params":{"workspaceId":"w"}}"#);
    match classify(&notif) {
        Some(SubFastPath::Subscribe { id, .. }) => {
            assert!(!id.present);
            assert_eq!(id.echo, Value::Null);
        }
        _ => panic!("expected subscribe"),
    }
}

#[test]
fn subscribe_params_require_workspace_id() {
    let ok = parse(r#"{"workspaceId":"ws-1","replaceGroup":"note:ws-1","sinceSeq":null}"#);
    let p = parse_subscribe_params(ok.as_object().unwrap()).unwrap();
    assert_eq!(p.workspace_id, "ws-1");
    assert_eq!(p.replace_group.as_deref(), Some("note:ws-1"));

    for bad in [r"{}", r#"{"workspaceId":""}"#, r#"{"workspaceId":5}"#] {
        let v = parse(bad);
        let err = parse_subscribe_params(v.as_object().unwrap()).unwrap_err();
        assert!(err.contains("workspaceId is required"));
    }
}

#[test]
fn note_subscribe_params_projection_mirrors_note_list() {
    // Absent / null / "full" → full rows (None); "slim" opts in (v8.2,
    // monorepo#3586 — the same semantics as note.list's param, §5.2).
    for (raw, want) in [
        (r#"{"workspaceId":"w"}"#, None),
        (r#"{"workspaceId":"w","projection":null}"#, None),
        (r#"{"workspaceId":"w","projection":"full"}"#, None),
        (
            r#"{"workspaceId":"w","projection":"slim"}"#,
            Some(NoteListProjection::Slim),
        ),
    ] {
        let v = parse(raw);
        let p = parse_note_subscribe_params(v.as_object().unwrap()).unwrap();
        assert_eq!(p.projection, want, "{raw}");
        assert_eq!(p.workspace_id, "w");
    }

    // Any other value is a -32602, never coerced.
    for bad in [
        r#"{"workspaceId":"w","projection":"bogus"}"#,
        r#"{"workspaceId":"w","projection":5}"#,
    ] {
        let v = parse(bad);
        let err = parse_note_subscribe_params(v.as_object().unwrap()).unwrap_err();
        assert!(err.contains("projection"), "{err}");
    }

    // `maxContentBytes` (truncated note reads): absent / null → unbounded;
    // a positive integer is the limit; the protocol's invalid vectors are a
    // -32602 before the ack.
    for (raw, want) in [
        (r#"{"workspaceId":"w"}"#, None),
        (r#"{"workspaceId":"w","maxContentBytes":null}"#, None),
        (
            r#"{"workspaceId":"w","maxContentBytes":512000}"#,
            Some(512_000),
        ),
        (r#"{"workspaceId":"w","maxContentBytes":7.0}"#, Some(7)),
    ] {
        let v = parse(raw);
        let p = parse_note_subscribe_params(v.as_object().unwrap()).unwrap();
        assert_eq!(p.max_content_bytes, want, "{raw}");
    }
    for bad in ["0", "-1", "1.5", "\"10\"", "true"] {
        let v = parse(&format!(r#"{{"workspaceId":"w","maxContentBytes":{bad}}}"#));
        let err = parse_note_subscribe_params(v.as_object().unwrap()).unwrap_err();
        assert_eq!(err, "maxContentBytes must be a positive integer", "{bad}");
    }

    // The shared parser (task/agent channels) keeps treating the key as an
    // ignored unknown param — no new validation on those channels.
    let v = parse(r#"{"workspaceId":"w","projection":"bogus"}"#);
    let p = parse_subscribe_params(v.as_object().unwrap()).unwrap();
    assert!(p.projection.is_none());
}

#[test]
fn snapshot_push_matches_protocol() {
    let snapshot = json!([{ "id": "spec", "title": "Spec" }]);
    let frame = build_snapshot_push("ws-sub-1", 0, &snapshot);
    let v: Value = serde_json::from_str(&frame).unwrap();
    assert_eq!(v["jsonrpc"], "2.0");
    assert_eq!(v["method"], "subscription.push");
    assert_eq!(v["params"]["subscriptionId"], "ws-sub-1");
    assert_eq!(v["params"]["kind"], "snapshot");
    assert_eq!(v["params"]["seq"], 0);
    assert_eq!(v["params"]["snapshot"][0]["id"], "spec");
    assert!(v["params"].get("delta").is_none());
}

#[test]
fn delta_push_matches_protocol() {
    let delta = json!({ "updated": [{ "id": "spec", "title": "Spec v2" }], "removedIds": ["n2"] });
    let frame = build_delta_push("ws-sub-7", 3, &delta);
    let v: Value = serde_json::from_str(&frame).unwrap();
    assert_eq!(v["jsonrpc"], "2.0");
    assert_eq!(v["method"], "subscription.push");
    assert_eq!(v["params"]["subscriptionId"], "ws-sub-7");
    assert_eq!(v["params"]["kind"], "delta");
    assert_eq!(v["params"]["seq"], 3);
    assert_eq!(v["params"]["delta"]["updated"][0]["id"], "spec");
    assert_eq!(v["params"]["delta"]["removedIds"][0], "n2");
    assert!(v["params"].get("snapshot").is_none());
}

// --- channel filter / predicate matrix -------------------------------------

#[test]
fn channel_event_types_full_matrix() {
    // Note channel — only the three note-CUD types.
    assert_eq!(
        channel_event_types(Channel::Note),
        vec![
            "note:created".to_string(),
            "note:updated".to_string(),
            "note:deleted".to_string(),
        ]
    );
    // Task channel — the note triad plus task:status-changed.
    let task = channel_event_types(Channel::Task);
    assert!(task.contains(&"note:created".to_string()));
    assert!(task.contains(&"note:updated".to_string()));
    assert!(task.contains(&"note:deleted".to_string()));
    assert!(task.contains(&"task:status-changed".to_string()));
    assert_eq!(task.len(), 4);
    // Workspace channel — global, includes the workspace lifecycle + PR family.
    let ws = channel_event_types(Channel::Workspace);
    for t in [
        "workspace:created",
        "workspace:updated",
        "workspace:deleted",
        "workspace:activity-changed",
        "workspace:attention-changed",
        "workspace:displayStatus-changed",
        "workspace:waiting-changed",
        "workspace:scriptsRunning-changed",
        "workspace:backgroundTasksRunning-changed",
        "pr:linked",
        "pr:updated",
        "pr:unlinked",
        "host:members-changed",
        "note:created",
        "note:updated",
        "agent:message",
    ] {
        assert!(ws.iter().any(|s| s == t), "workspace missing {t}");
    }
    assert_eq!(ws.len(), 23);
    // Comment channel — creation, deletion, and resolution refresh the affected thread.
    assert_eq!(
        channel_event_types(Channel::Comment),
        vec![
            "comment:added".to_string(),
            "comment:deleted".to_string(),
            "comment:resolved".to_string(),
        ]
    );
}

#[test]
fn channel_is_global_only_workspace() {
    assert!(channel_is_global(Channel::Workspace));
    assert!(!channel_is_global(Channel::Note));
    assert!(!channel_is_global(Channel::Task));
    assert!(!channel_is_global(Channel::Agent));
    assert!(!channel_is_global(Channel::Comment));
    assert!(!channel_is_global(Channel::Chat));
}

// --- classify falls-through edges -----------------------------------------

#[test]
fn classify_rejects_missing_or_wrong_method() {
    // No method at all.
    assert!(classify(&parse(r#"{"jsonrpc":"2.0","id":1}"#)).is_none());
    // Method is not a string.
    assert!(classify(&parse(r#"{"jsonrpc":"2.0","id":1,"method":5}"#)).is_none());
    // Unknown channel method.
    assert!(classify(&parse(
        r#"{"jsonrpc":"2.0","id":1,"method":"banana.subscribe"}"#
    ))
    .is_none());
}

#[test]
fn classify_carries_id_echo_for_string_and_number() {
    match classify(&parse(
        r#"{"jsonrpc":"2.0","id":"abc","method":"note.subscribe","params":{"workspaceId":"w"}}"#,
    )) {
        Some(SubFastPath::Subscribe { id, .. }) => {
            assert!(id.present);
            assert_eq!(id.echo, Value::String("abc".to_string()));
        }
        _ => panic!("expected Subscribe"),
    }
    match classify(&parse(
        r#"{"jsonrpc":"2.0","id":null,"method":"note.unsubscribe","params":{"subscriptionId":"s"}}"#,
    )) {
        Some(SubFastPath::Unsubscribe { id, .. }) => {
            assert!(id.present);
            assert_eq!(id.echo, Value::Null);
        }
        _ => panic!("expected Unsubscribe"),
    }
}

#[test]
fn classify_drops_non_object_params() {
    // `params: 5` is not an object → treated as empty map. The classifier still
    // routes the method; later param parsing will reject the missing fields.
    match classify(&parse(
        r#"{"jsonrpc":"2.0","id":1,"method":"note.subscribe","params":5}"#,
    )) {
        Some(SubFastPath::Subscribe { params, .. }) => assert!(params.is_empty()),
        _ => panic!("expected Subscribe with empty params"),
    }
}

// --- ChatDeltaState — pure (sync) paths -----------------------------------

fn agent() -> AgentId {
    AgentId::from("agent-1")
}

fn chunk_event(message_id: &str, block_id: &str, block_type: &str, content: &Value) -> Event {
    Event {
        id: "evt-1".into(),
        event_type: CHAT_STREAM_DELTA.to_string(),
        timestamp: now_iso(),
        workspace_id: WorkspaceId::from("w"),
        session_id: Some(message_id.to_string()),
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        actor: EventActor {
            actor_type: ActorType::System,
            ..Default::default()
        },
        data: json!({
            "messageId": message_id,
            "blockId": block_id,
            "blockType": block_type,
            "content": content,
        }),
    }
}

/// An `agent:tool:call` in the SEQUENTIAL layout — the result / proposal block
/// ids follow the `tool_use` id by one and two, the shape `record_tool`
/// produces when nothing interleaves between the call and its completion. Use
/// [`tool_event_with_ids`] for the interleaved / parallel layouts where they do
/// not follow.
fn tool_event(
    message_id: &str,
    block_id: &str,
    tool_call_id: &str,
    status: &str,
    output: Option<Value>,
) -> Event {
    let (prefix, idx) = block_id.rsplit_once(':').expect("block id `{msg}:{index}`");
    let n: usize = idx.parse().expect("numeric block index");
    tool_event_with_ids(
        message_id,
        block_id,
        tool_call_id,
        status,
        output,
        Some(format!("{prefix}:{}", n + 1)),
        vec![format!("{prefix}:{}", n + 2), format!("{prefix}:{}", n + 3)],
    )
}

/// An `agent:tool:call` with the real (`record_tool`-assigned) result and
/// proposal block ids stated explicitly.
fn tool_event_with_ids(
    message_id: &str,
    block_id: &str,
    tool_call_id: &str,
    status: &str,
    output: Option<Value>,
    result_block_id: Option<String>,
    proposal_block_ids: Vec<String>,
) -> Event {
    let mut data = serde_json::Map::new();
    data.insert("messageId".into(), Value::String(message_id.into()));
    data.insert("blockId".into(), Value::String(block_id.into()));
    if let Some(rid) = result_block_id {
        data.insert("resultBlockId".into(), Value::String(rid));
    }
    if !proposal_block_ids.is_empty() {
        data.insert(
            "proposalBlockIds".into(),
            Value::Array(proposal_block_ids.into_iter().map(Value::String).collect()),
        );
    }
    data.insert("toolCallId".into(), Value::String(tool_call_id.into()));
    data.insert("status".into(), Value::String(status.into()));
    data.insert("toolName".into(), Value::String("shell".into()));
    data.insert("title".into(), Value::String("shell: run ls".into()));
    data.insert("input".into(), json!({ "cmd": "ls" }));
    data.insert("toolKind".into(), Value::String("execute".into()));
    if let Some(out) = output {
        data.insert("output".into(), out);
    }
    Event {
        id: "evt-2".into(),
        event_type: AGENT_TOOL_CALL.to_string(),
        timestamp: now_iso(),
        workspace_id: WorkspaceId::from("w"),
        session_id: Some(message_id.to_string()),
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        actor: EventActor {
            actor_type: ActorType::System,
            ..Default::default()
        },
        data: Value::Object(data),
    }
}

#[test]
fn chat_chunk_delta_accumulates_text_and_flips_added_to_updated() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    // First text chunk for blk-0 → `added`, with the full text so far.
    let d1 = s
        .chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!("Hello")))
        .expect("text chunk delta");
    assert_eq!(d1["added"][0]["block"]["text"], "Hello");
    assert_eq!(d1["added"][0]["block"]["type"], "text");
    assert_eq!(d1["added"][0]["messageId"], "msg-1");
    assert_eq!(d1["added"][0]["agentId"], "agent-1");
    assert!(d1["updated"].as_array().unwrap().is_empty());
    // Second text chunk for same block → `updated`, with the FULL accumulated text.
    let d2 = s
        .chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!(", world")))
        .expect("text chunk delta 2");
    assert!(d2["added"].as_array().unwrap().is_empty());
    assert_eq!(d2["updated"][0]["block"]["text"], "Hello, world");
}

#[test]
fn chat_chunk_delta_handles_non_text_block() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let d = s
        .chunk_delta(&chunk_event(
            "msg-2",
            "msg-2:0",
            "image",
            &json!({ "url": "data:image/png;base64,..." }),
        ))
        .expect("non-text chunk delta");
    let block = &d["added"][0]["block"];
    assert_eq!(block["id"], "msg-2:0");
    assert_eq!(block["url"], "data:image/png;base64,...");
    assert!(
        block.get("type").is_none(),
        "non-text content passes through verbatim"
    );
}

#[test]
fn chat_chunk_delta_returns_none_for_missing_required_fields() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    // Missing blockId.
    let mut e = chunk_event("msg-3", "ignored", "text", &json!("x"));
    e.data.as_object_mut().unwrap().remove("blockId");
    assert!(s.chunk_delta(&e).is_none());
    // Missing messageId.
    let mut e = chunk_event("msg-3", "msg-3:0", "text", &json!("x"));
    e.data.as_object_mut().unwrap().remove("messageId");
    assert!(s.chunk_delta(&e).is_none());
    // Missing content.
    let mut e = chunk_event("msg-3", "msg-3:0", "text", &json!("x"));
    e.data.as_object_mut().unwrap().remove("content");
    assert!(s.chunk_delta(&e).is_none());
}

#[test]
fn chat_tool_delta_started_emits_only_use_block() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let d = s
        .tool_delta(&tool_event("msg-4", "msg-4:0", "tc-1", "started", None))
        .expect("tool started delta");
    let added = d["added"].as_array().unwrap();
    assert_eq!(added.len(), 1, "no result block while still started");
    assert_eq!(added[0]["block"]["type"], "tool_use");
    assert_eq!(added[0]["block"]["toolCallId"], "tc-1");
    assert_eq!(added[0]["block"]["metadata"]["status"], "started");
    assert_eq!(added[0]["block"]["metadata"]["toolKind"], "execute");
    assert!(d["removedIds"].as_array().unwrap().is_empty());
}

#[test]
fn chat_tool_delta_completed_emits_use_and_result_blocks() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let d = s
        .tool_delta(&tool_event(
            "msg-5",
            "msg-5:0",
            "tc-9",
            "completed",
            Some(json!("hello\nworld")),
        ))
        .expect("tool completed delta");
    let added = d["added"].as_array().unwrap();
    assert_eq!(added.len(), 2, "tool_use + tool_result");
    assert_eq!(added[0]["block"]["type"], "tool_use");
    assert_eq!(added[0]["block"]["id"], "msg-5:0");
    assert_eq!(added[1]["block"]["type"], "tool_result");
    assert_eq!(
        added[1]["block"]["id"], "msg-5:1",
        "result follows use by +1"
    );
    assert_eq!(added[1]["block"]["tool_use_id"], "tc-9");
    assert_eq!(added[1]["block"]["is_error"], false);
}

/// Live tool deltas are bounded under the slim projection (PR #1304 review):
/// the `agent:tool:call` payload carries the FULL input/output, and a slim
/// subscription must never forward them unslimmed — otherwise the live stream
/// reintroduces the oversized frames the projection opted out of, and the
/// accumulated client state diverges from the slim terminal-reconcile re-read.
#[test]
fn chat_tool_delta_slims_live_blocks_under_slim_projection() {
    use intent_core::SLIM_PROJECTION_BUDGET_BYTES;
    let big = "x".repeat(SLIM_PROJECTION_BUDGET_BYTES * 4);
    let mut event = tool_event("msg-5", "msg-5:0", "tc-9", "completed", Some(json!(big)));
    event.data["input"] = json!({ "path": "/tmp/a.txt", "content": big });

    // Full fidelity: blocks pass through unslimmed, no flags.
    let mut full = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let d = full.tool_delta(&event).expect("full tool delta");
    let added = d["added"].as_array().unwrap();
    assert!(added[0]["block"].get("inputTruncated").is_none());
    assert_eq!(
        added[1]["block"]["output"].as_str().unwrap().len(),
        big.len()
    );

    // Slim: both live blocks bounded with the same flags the read path stamps.
    let mut slim = ChatDeltaState::new(
        &agent(),
        DeltaEncoding::Full,
        Some(ConversationProjection::Slim),
    );
    let d = slim.tool_delta(&event).expect("slim tool delta");
    let added = d["added"].as_array().unwrap();
    let tu = &added[0]["block"];
    assert_eq!(tu["inputTruncated"], true);
    assert_eq!(tu["input"]["path"], "/tmp/a.txt", "small keys survive");
    assert_eq!(tu["toolCallId"], "tc-9", "pairing id intact");
    let served_input = serde_json::to_string(&tu["input"]).unwrap();
    assert!(served_input.len() <= SLIM_PROJECTION_BUDGET_BYTES * 2);
    let tr = &added[1]["block"];
    assert_eq!(tr["outputTruncated"], true);
    assert_eq!(
        usize::try_from(tr["outputBytes"].as_u64().unwrap()).expect("value fits in usize"),
        big.len()
    );
    assert!(tr["output"].as_str().unwrap().len() <= SLIM_PROJECTION_BUDGET_BYTES);
    assert_eq!(tr["tool_use_id"], "tc-9");
    assert_eq!(tr["is_error"], false);
}

#[test]
fn chat_tool_delta_error_status_marks_is_error_true() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let d = s
        .tool_delta(&tool_event(
            "msg-6",
            "msg-6:2",
            "tc-7",
            "error",
            Some(json!({ "message": "boom" })),
        ))
        .expect("tool error delta");
    let added = d["added"].as_array().unwrap();
    assert_eq!(added.len(), 2);
    assert_eq!(added[1]["block"]["type"], "tool_result");
    assert_eq!(added[1]["block"]["id"], "msg-6:3");
    assert_eq!(added[1]["block"]["is_error"], true);
}

#[test]
fn chat_tool_delta_synthesizes_name_and_acp_title_from_event() {
    // The delta stream must produce the same shape `record_tool` persists so
    // seq-0 snapshot and live deltas agree. `toolName` is the real derived
    // tool name on the wire and the raw ACP title travels separately as
    // `title`; the block's `name` is the toolName verbatim and the title is
    // echoed as `input._acpTitle`.
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let d = s
        .tool_delta(&tool_event("msg-9", "msg-9:0", "tc-1", "started", None))
        .expect("tool started delta");
    let block = &d["added"][0]["block"];
    assert_eq!(block["name"], "shell", "toolName used verbatim");
    assert_eq!(block["input"]["cmd"], "ls", "raw args preserved");
    assert_eq!(
        block["input"]["_acpTitle"], "shell: run ls",
        "ACP title echoed under `_acpTitle` when present"
    );
}

fn proposal_output_item() -> Value {
    json!({
        "type": "resource",
        "resource": {
            "uri": "intent-proposal://settings-change/Update",
            "name": "Update",
            "mimeType": "application/vnd.intent.proposal+json",
            "text": "{\"kind\":\"settings-change\"}",
        }
    })
}

#[test]
fn chat_tool_delta_proposal_output_emits_standalone_resource_block() {
    // A completed tool whose output carries a proposal-MIME resource item emits
    // the standalone proposal block right after the tool_result (§7.1), with
    // the resource left in `tool_result.output` untouched.
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let output = json!([{ "type": "text", "text": "shown" }, proposal_output_item()]);
    let d = s
        .tool_delta(&tool_event(
            "msg-p",
            "msg-p:0",
            "tc-p",
            "completed",
            Some(output.clone()),
        ))
        .expect("tool completed delta");
    let added = d["added"].as_array().unwrap();
    assert_eq!(added.len(), 3, "tool_use + tool_result + proposal resource");
    assert_eq!(added[1]["block"]["type"], "tool_result");
    assert_eq!(added[1]["block"]["output"], output, "output unchanged");
    let proposal = &added[2]["block"];
    assert_eq!(proposal["type"], "resource");
    assert_eq!(proposal["id"], "msg-p:2", "proposal follows result by +1");
    assert_eq!(
        proposal["resource"]["mimeType"],
        "application/vnd.intent.proposal+json"
    );
    assert_eq!(proposal["resource"], proposal_output_item()["resource"]);
}

#[test]
fn chat_tool_delta_collapsed_proposal_output_emits_standalone_resource_block() {
    // Provider-collapsed output (auggie flattens the MCP content items into
    // `{ "output": "<stringified {ok, proposal}>" }`, dropping the resource
    // item): the fallback lift still emits the standalone proposal block.
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let proposal = json!({
        "kind": "settings-change",
        "preview": { "title": "Update" },
        "payload": { "key": "k" },
    });
    let text = serde_json::to_string_pretty(&json!({ "ok": true, "proposal": proposal }))
        .expect("serialize");
    let output = json!({ "output": text });
    let d = s
        .tool_delta(&tool_event(
            "msg-c",
            "msg-c:0",
            "tc-c",
            "completed",
            Some(output.clone()),
        ))
        .expect("tool completed delta");
    let added = d["added"].as_array().unwrap();
    assert_eq!(added.len(), 3, "tool_use + tool_result + proposal resource");
    assert_eq!(added[1]["block"]["output"], output, "output unchanged");
    let block = &added[2]["block"];
    assert_eq!(block["type"], "resource");
    assert_eq!(block["id"], "msg-c:2", "proposal follows result by +1");
    assert_eq!(
        block["resource"]["mimeType"],
        "application/vnd.intent.proposal+json"
    );
    assert_eq!(
        block["resource"]["uri"],
        "intent-proposal://settings-change/Update"
    );
}

#[test]
fn chat_tool_delta_errored_tool_with_proposal_output_emits_no_extra_block() {
    // An errored tool must not surface an actionable ProposalCard, even when
    // its output still carries a proposal-MIME resource item.
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let d = s
        .tool_delta(&tool_event(
            "msg-e",
            "msg-e:0",
            "tc-e",
            "error",
            Some(json!([proposal_output_item()])),
        ))
        .expect("tool errored delta");
    assert_eq!(d["added"].as_array().unwrap().len(), 2, "use + result only");
}

#[test]
fn chat_tool_delta_error_preserves_registered_proposal_with_persisted_identity() {
    for registered in [false, true] {
        let mut state = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        let item = proposal_output_item();
        let mut event = tool_event_with_ids(
            "msg-e",
            "msg-e:0",
            "tc-e",
            "error",
            Some(json!([item.clone()])),
            Some("msg-e:3".to_string()),
            vec!["msg-e:5".to_string()],
        );
        event.data["registeredAttachments"] = if registered {
            json!([item.clone()])
        } else {
            json!([])
        };
        let delta = state.tool_delta(&event).unwrap();
        let added = delta["added"].as_array().unwrap();
        assert_eq!(added.len(), if registered { 3 } else { 2 });
        assert_eq!(added[1]["block"]["is_error"], true);
        if registered {
            let persisted =
                intent_services::tool_block::build_proposal_resource_block("msg-e:5", &item);
            assert_eq!(added[2]["block"], persisted);
        }
    }
}

#[test]
fn chat_tool_delta_status_only_preserves_registered_batch() {
    for status in ["error", "completed"] {
        for registered in [false, true] {
            let mut state = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
            let first = proposal_output_item();
            let mut second = first.clone();
            second["resource"]["uri"] = json!("intent-proposal://settings-change/second");
            let items = vec![first, second];
            let mut event = tool_event_with_ids(
                "msg-e",
                "msg-e:0",
                "tc-e",
                status,
                None,
                None,
                vec!["msg-e:3".to_string(), "msg-e:4".to_string()],
            );
            if registered {
                event.data["registeredAttachments"] = json!(items);
            }
            let delta = state.tool_delta(&event).unwrap();
            let added = delta["added"].as_array().unwrap();
            assert_eq!(added.len(), if registered { 3 } else { 1 });
            assert!(!added.iter().any(|e| e["block"]["type"] == "tool_result"));
            if registered {
                for (i, item) in items.iter().enumerate() {
                    let persisted = intent_services::tool_block::build_proposal_resource_block(
                        &format!("msg-e:{}", i + 3),
                        item,
                    );
                    assert_eq!(added[i + 1]["block"], persisted);
                }
                // Canonical items without persisted IDs cannot fabricate live blocks.
                event
                    .data
                    .as_object_mut()
                    .unwrap()
                    .remove("proposalBlockIds");
                let delta = state.tool_delta(&event).unwrap();
                assert!(delta["added"].as_array().unwrap().is_empty());
                assert_eq!(delta["updated"].as_array().unwrap().len(), 1);
            }
        }
    }
}

#[test]
fn chat_tool_delta_no_proposal_in_output_emits_no_extra_block() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let d = s
        .tool_delta(&tool_event(
            "msg-q",
            "msg-q:0",
            "tc-q",
            "completed",
            Some(json!([{ "type": "text", "text": "plain" }])),
        ))
        .expect("tool completed delta");
    assert_eq!(d["added"].as_array().unwrap().len(), 2, "use + result only");
}

#[test]
fn chat_tool_delta_malformed_proposal_resource_emits_no_extra_block() {
    // Wrong MIME / missing text → not a proposal resource; no standalone block.
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let mut wrong_mime = proposal_output_item();
    wrong_mime["resource"]["mimeType"] = json!("text/plain");
    let mut no_text = proposal_output_item();
    no_text["resource"].as_object_mut().unwrap().remove("text");
    let d = s
        .tool_delta(&tool_event(
            "msg-r",
            "msg-r:0",
            "tc-r",
            "completed",
            Some(json!([wrong_mime, no_text])),
        ))
        .expect("tool completed delta");
    assert_eq!(d["added"].as_array().unwrap().len(), 2, "use + result only");
}

#[test]
fn chat_tool_delta_completed_without_output_only_emits_use_block() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let d = s
        .tool_delta(&tool_event("msg-7", "msg-7:0", "tc-x", "completed", None))
        .expect("completed-no-output delta");
    let added = d["added"].as_array().unwrap();
    assert_eq!(added.len(), 1, "no output → no synthetic result block");
    assert_eq!(added[0]["block"]["type"], "tool_use");
}

#[test]
fn chat_tool_delta_returns_none_for_missing_required_fields() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let base = || tool_event("msg-8", "msg-8:0", "tc-1", "started", None);
    for key in ["blockId", "messageId", "toolCallId"] {
        let mut e = base();
        e.data.as_object_mut().unwrap().remove(key);
        assert!(s.tool_delta(&e).is_none(), "missing {key} must yield None");
    }
}

#[test]
fn chat_tool_delta_use_then_completed_marks_use_as_updated() {
    // Tool started, then completes: the second event re-emits the `tool_use` block
    // which is now a known id → goes into `updated`, while the `tool_result` block
    // is brand new → goes into `added`.
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let _ = s.tool_delta(&tool_event("msg-9", "msg-9:0", "tc-1", "started", None));
    let d = s
        .tool_delta(&tool_event(
            "msg-9",
            "msg-9:0",
            "tc-1",
            "completed",
            Some(json!("ok")),
        ))
        .unwrap();
    let added = d["added"].as_array().unwrap();
    let updated = d["updated"].as_array().unwrap();
    assert_eq!(added.len(), 1, "only the new tool_result is added");
    assert_eq!(added[0]["block"]["type"], "tool_result");
    assert_eq!(updated.len(), 1, "tool_use is re-emitted as updated");
    assert_eq!(updated[0]["block"]["type"], "tool_use");
}

/// An id-keyed client's view of the live stream: every delta's entities folded
/// into an ordered `(blockId, type)` list, `added` appending and `updated`
/// replacing in place — exactly what `ChatTranscriptReconciler.upsertBlock`
/// does on the FE.
fn reduce_deltas(deltas: &[Value]) -> Vec<(String, String)> {
    let mut blocks: Vec<(String, String)> = Vec::new();
    for delta in deltas {
        for key in ["added", "updated"] {
            for entity in delta[key].as_array().into_iter().flatten() {
                let block = &entity["block"];
                let id = block["id"].as_str().expect("block id").to_string();
                let ty = block["type"].as_str().unwrap_or("").to_string();
                match blocks.iter_mut().find(|(bid, _)| bid == &id) {
                    Some(slot) => slot.1 = ty,
                    None => blocks.push((id, ty)),
                }
            }
        }
    }
    blocks
}

/// monorepo#2029, shape (a): text INTERLEAVES between a tool call and its
/// completion. The durable transcript flushes that text into `{mid}:2` and
/// puts the real `tool_result` at `{mid}:3`; the mapper stamps the event's
/// `resultBlockId`, so the live ids equal the durable ones and the interleaved
/// text block — the one that can carry a `<group:Name>` opener — is never
/// overwritten. Predicting `tool_use + 1` clobbered it for the rest of the turn.
#[test]
fn chat_tool_delta_uses_the_event_result_id_when_text_interleaves() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let deltas = vec![
        s.chunk_delta(&chunk_event(
            "msg-i",
            "msg-i:0",
            "text",
            &json!("I'll run it. "),
        ))
        .expect("opening text"),
        s.tool_delta(&tool_event_with_ids(
            "msg-i",
            "msg-i:1",
            "tc-i",
            "started",
            None,
            None,
            Vec::new(),
        ))
        .expect("tool started"),
        s.chunk_delta(&chunk_event(
            "msg-i",
            "msg-i:2",
            "text",
            &json!("<group:Setup>\nChecking output. "),
        ))
        .expect("interleaved text"),
        s.tool_delta(&tool_event_with_ids(
            "msg-i",
            "msg-i:1",
            "tc-i",
            "completed",
            Some(json!("12 passed")),
            Some("msg-i:3".to_string()),
            Vec::new(),
        ))
        .expect("tool completed"),
    ];
    // The durable layout `record_tool` writes for this turn, verbatim.
    assert_eq!(
        reduce_deltas(&deltas),
        vec![
            ("msg-i:0".to_string(), "text".to_string()),
            ("msg-i:1".to_string(), "tool_use".to_string()),
            ("msg-i:2".to_string(), "text".to_string()),
            ("msg-i:3".to_string(), "tool_result".to_string()),
        ],
        "the live ids match the durable transcript; msg-i:2 stays the text block"
    );
}

/// monorepo#2029, shape (b): two PARALLEL calls completing in order. Both
/// `tool_use` blocks precede either result, so `tool_use + 1` named the second
/// call's `tool_use` — live, t2's tool row was replaced by t1's result until
/// `stream:end`. With the real ids on the event both rows survive.
#[test]
fn chat_tool_delta_uses_the_event_result_id_for_parallel_completions() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let started = |block_id: &str, tc: &str| {
        tool_event_with_ids("msg-p2", block_id, tc, "started", None, None, Vec::new())
    };
    let done = |block_id: &str, tc: &str, result_id: &str| {
        tool_event_with_ids(
            "msg-p2",
            block_id,
            tc,
            "completed",
            Some(json!("ok")),
            Some(result_id.to_string()),
            Vec::new(),
        )
    };
    let deltas = vec![
        s.chunk_delta(&chunk_event("msg-p2", "msg-p2:0", "text", &json!("Both. ")))
            .expect("opening text"),
        s.tool_delta(&started("msg-p2:1", "t1"))
            .expect("t1 started"),
        s.tool_delta(&started("msg-p2:2", "t2"))
            .expect("t2 started"),
        s.tool_delta(&done("msg-p2:1", "t1", "msg-p2:3"))
            .expect("t1 done"),
        s.tool_delta(&done("msg-p2:2", "t2", "msg-p2:4"))
            .expect("t2 done"),
    ];
    assert_eq!(
        reduce_deltas(&deltas),
        vec![
            ("msg-p2:0".to_string(), "text".to_string()),
            ("msg-p2:1".to_string(), "tool_use".to_string()),
            ("msg-p2:2".to_string(), "tool_use".to_string()),
            ("msg-p2:3".to_string(), "tool_result".to_string()),
            ("msg-p2:4".to_string(), "tool_result".to_string()),
        ],
        "t2's tool_use at msg-p2:2 survives t1's completion"
    );
}

/// The proposal-resource block ids come off the event too — they are NOT
/// chained from the `tool_result` id, which is wrong for the same reasons.
#[test]
fn chat_tool_delta_proposal_ids_come_from_the_event() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let output = json!([proposal_output_item()]);
    let d = s
        .tool_delta(&tool_event_with_ids(
            "msg-pi",
            "msg-pi:1",
            "tc-pi",
            "completed",
            Some(output),
            Some("msg-pi:4".to_string()),
            vec!["msg-pi:5".to_string()],
        ))
        .expect("tool completed delta");
    let added = d["added"].as_array().unwrap();
    assert_eq!(added.len(), 3, "tool_use + tool_result + proposal resource");
    assert_eq!(added[1]["block"]["id"], "msg-pi:4");
    assert_eq!(added[2]["block"]["type"], "resource");
    assert_eq!(
        added[2]["block"]["id"], "msg-pi:5",
        "the proposal block carries the id record_tool gave it"
    );
}

/// Defensive: an event carrying output but no `resultBlockId` (no result block
/// was materialized) synthesizes no result block live rather than inventing an
/// id — the terminal reconcile delivers whatever the turn actually persisted.
#[test]
fn chat_tool_delta_without_result_id_emits_only_the_use_block() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let d = s
        .tool_delta(&tool_event_with_ids(
            "msg-nr",
            "msg-nr:1",
            "tc-nr",
            "completed",
            Some(json!("ok")),
            None,
            Vec::new(),
        ))
        .expect("tool completed delta");
    let added = d["added"].as_array().unwrap();
    assert_eq!(added.len(), 1, "no result block without a real id");
    assert_eq!(added[0]["block"]["type"], "tool_use");
}

#[test]
fn chat_snapshot_overlap_does_not_duplicate_queued_text_chunks() {
    for encoding in [DeltaEncoding::Full, DeltaEncoding::Incremental] {
        for kind in ["text", "thinking"] {
            for streaming in [Some(true), Some(false), None] {
                let mut state = ChatDeltaState::new(&agent(), encoding, None);
                let mut row = json!({
                    "id": "live",
                    "contentBlocks": [{"id": "live:0", "type": kind, "text": "écho"}]
                });
                if let Some(streaming) = streaming {
                    row["isStreaming"] = json!(streaming);
                }
                state.seed_from_snapshot(&json!({"messages": [row]}));
                let mut queued = chunk_event("live", "live:0", kind, &json!("écho"));
                queued.data["textOffset"] = json!(0);
                assert!(state.chunk_delta(&queued).is_none());

                let mut next = chunk_event("live", "live:0", kind, &json!("écho"));
                next.data["textOffset"] = json!(5);
                let delta = state.chunk_delta(&next).expect("new repeated text");
                let block = &delta["updated"][0]["block"];
                match encoding {
                    DeltaEncoding::Full => assert_eq!(block["text"], "échoécho"),
                    DeltaEncoding::Incremental => assert_eq!(block["textDelta"], "écho"),
                }
                assert!(state.chunk_delta(&next).is_none());
                let mut overlap = chunk_event("live", "live:0", kind, &json!("écho!"));
                overlap.data["textOffset"] = json!(5);
                let delta = state.chunk_delta(&overlap).expect("unseen suffix");
                let block = &delta["updated"][0]["block"];
                match encoding {
                    DeltaEncoding::Full => assert_eq!(block["text"], "échoécho!"),
                    DeltaEncoding::Incremental => assert_eq!(block["textDelta"], "!"),
                }
            }
        }
    }
}

#[test]
fn chat_seed_from_snapshot_primes_in_flight_message_state() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let snapshot = json!({
        "agentId": "agent-1",
        "messages": [
            { "id": "old", "role": "user", "isStreaming": false },
            {
                "id": "msg-live",
                "role": "assistant",
                "isStreaming": true,
                "contentBlocks": [
                    { "id": "msg-live:0", "type": "text", "text": "Hello" },
                    { "id": "msg-live:1", "type": "tool_use", "name": "shell" }
                ]
            }
        ],
        "totalMessages": 2,
    });
    s.seed_from_snapshot(&snapshot);
    // After seeding, the next text chunk for an already-seen block id is `updated`
    // and carries the FULL accumulated text (seeded prefix + new fragment).
    let d = s
        .chunk_delta(&chunk_event(
            "msg-live",
            "msg-live:0",
            "text",
            &json!(", world"),
        ))
        .expect("post-seed chunk");
    assert!(d["added"].as_array().unwrap().is_empty());
    assert_eq!(d["updated"][0]["block"]["text"], "Hello, world");
}

/// `thinking` chunks accumulate like text ones: one block id, `added` then
/// `updated` with the full reasoning so far, and the block keeps its
/// `thinking` type.
#[test]
fn chat_chunk_delta_accumulates_thinking_blocks() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let d1 = s
        .chunk_delta(&chunk_event(
            "msg-6",
            "msg-6:0",
            "thinking",
            &json!("Let me "),
        ))
        .expect("thinking chunk delta");
    assert_eq!(d1["added"][0]["block"]["type"], "thinking");
    assert_eq!(d1["added"][0]["block"]["text"], "Let me ");
    let d2 = s
        .chunk_delta(&chunk_event(
            "msg-6",
            "msg-6:0",
            "thinking",
            &json!("think."),
        ))
        .expect("thinking chunk delta 2");
    assert!(d2["added"].as_array().unwrap().is_empty());
    assert_eq!(d2["updated"][0]["block"]["text"], "Let me think.");
    assert_eq!(d2["updated"][0]["block"]["type"], "thinking");
    // The text block that follows the reasoning is a separate accumulator.
    let d3 = s
        .chunk_delta(&chunk_event("msg-6", "msg-6:1", "text", &json!("42.")))
        .expect("text chunk delta");
    assert_eq!(d3["added"][0]["block"]["type"], "text");
    assert_eq!(d3["added"][0]["block"]["text"], "42.");
}

/// A mid-turn `chat.subscribe` seeds the accumulator from `thinking` blocks
/// too, so the resumed reasoning stream is not truncated to its tail.
#[test]
fn chat_seed_from_snapshot_primes_thinking_blocks() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    s.seed_from_snapshot(&json!({
        "agentId": "agent-1",
        "messages": [{
            "id": "msg-live",
            "role": "assistant",
            "isStreaming": true,
            "contentBlocks": [
                { "id": "msg-live:0", "type": "thinking", "text": "Let me " }
            ]
        }],
    }));
    let d = s
        .chunk_delta(&chunk_event(
            "msg-live",
            "msg-live:0",
            "thinking",
            &json!("think."),
        ))
        .expect("post-seed thinking chunk");
    assert!(d["added"].as_array().unwrap().is_empty());
    assert_eq!(d["updated"][0]["block"]["text"], "Let me think.");
    assert_eq!(d["updated"][0]["block"]["type"], "thinking");
}

#[test]
fn chat_seed_from_snapshot_is_noop_without_streaming_message() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    // No `messages` at all.
    s.seed_from_snapshot(&json!({ "agentId": "agent-1" }));
    // `messages` present but no streaming entry.
    s.seed_from_snapshot(&json!({
        "messages": [{ "id": "x", "isStreaming": false }]
    }));
    // Streaming entry missing id.
    s.seed_from_snapshot(&json!({
        "messages": [{ "isStreaming": true, "contentBlocks": [] }]
    }));
    // After all of the above, a fresh chunk is still `added` (state untouched).
    let d = s
        .chunk_delta(&chunk_event("msg-x", "msg-x:0", "text", &json!("hi")))
        .unwrap();
    assert_eq!(d["added"][0]["block"]["text"], "hi");
    assert!(d["updated"].as_array().unwrap().is_empty());
}

/// Incremental encoding (monorepo#2675): each text/thinking chunk delta
/// carries only the new fragment as `textDelta` (never the accumulated
/// `text`), with the same added→updated bucket flip as full mode.
#[test]
fn incremental_chunk_delta_carries_only_the_fragment() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Incremental, None);
    let d1 = s
        .chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!("Hello")))
        .expect("first chunk");
    assert_eq!(d1["added"][0]["block"]["textDelta"], "Hello");
    assert_eq!(d1["added"][0]["block"]["type"], "text");
    assert_eq!(d1["added"][0]["block"]["id"], "msg-1:0");
    assert!(
        d1["added"][0]["block"].get("text").is_none(),
        "incremental deltas never carry the accumulated text: {d1}"
    );
    let d2 = s
        .chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!(", world")))
        .expect("second chunk");
    assert!(d2["added"].as_array().unwrap().is_empty());
    assert_eq!(
        d2["updated"][0]["block"]["textDelta"], ", world",
        "only the NEW fragment travels, not the accumulation: {d2}"
    );
    // Thinking chunks take the same shape.
    let d3 = s
        .chunk_delta(&chunk_event("msg-1", "msg-1:1", "thinking", &json!("Hmm")))
        .expect("thinking chunk");
    assert_eq!(d3["added"][0]["block"]["textDelta"], "Hmm");
    assert_eq!(d3["added"][0]["block"]["type"], "thinking");
}

/// Non-text chunks are encoding-independent: they pass through as the full
/// block in incremental mode exactly as in full mode.
#[test]
fn incremental_chunk_delta_passes_non_text_blocks_through() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Incremental, None);
    let d = s
        .chunk_delta(&chunk_event(
            "msg-2",
            "msg-2:0",
            "image",
            &json!({ "url": "data:image/png;base64,..." }),
        ))
        .expect("non-text chunk delta");
    let block = &d["added"][0]["block"];
    assert_eq!(block["id"], "msg-2:0");
    assert_eq!(block["url"], "data:image/png;base64,...");
    assert!(block.get("textDelta").is_none());
}

/// D5 mid-turn resume in incremental mode: the snapshot already carries the
/// accumulated text, so the post-seed chunk is an `updated` fragment the
/// client appends — the daemon must NOT replay the seeded prefix.
#[test]
fn incremental_seed_from_snapshot_appends_fragments_after_the_snapshot_text() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Incremental, None);
    s.seed_from_snapshot(&json!({
        "agentId": "agent-1",
        "messages": [{
            "id": "msg-live",
            "role": "assistant",
            "isStreaming": true,
            "contentBlocks": [
                { "id": "msg-live:0", "type": "text", "text": "Hello" }
            ]
        }],
    }));
    let d = s
        .chunk_delta(&chunk_event(
            "msg-live",
            "msg-live:0",
            "text",
            &json!(", world"),
        ))
        .expect("post-seed chunk");
    assert!(d["added"].as_array().unwrap().is_empty());
    assert_eq!(
        d["updated"][0]["block"]["textDelta"], ", world",
        "the seeded prefix lives in the snapshot; only the fragment travels: {d}"
    );
}

/// A chunk event carrying `media` (§7.1 image dimension sidecar) travels on
/// the text block: full mode emits the running UNION on every chunk once
/// anything resolved; incremental mode emits only the chunk's own entries and
/// omits the key on chunks that resolved nothing.
#[test]
fn chunk_delta_forwards_media_by_encoding() {
    let with_media = |message_id: &str, block_id: &str, text: &str, media: Value| {
        let mut ev = chunk_event(message_id, block_id, "text", &json!(text));
        ev.data["media"] = media;
        ev
    };
    let a = json!({ "a.png": { "width": 640, "height": 480 } });
    let b = json!({ "docs/b.png": { "width": 8, "height": 9 } });
    let union = json!({
        "a.png": { "width": 640, "height": 480 },
        "docs/b.png": { "width": 8, "height": 9 },
    });

    // §7.1: in BOTH encodings a chunk delta carries only the entries that
    // chunk resolved — never the accumulated map — even though full mode
    // carries the full accumulated text.
    let mut full = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    let d = full
        .chunk_delta(&chunk_event("m", "m:0", "text", &json!("See ")))
        .unwrap();
    assert!(d["added"][0]["block"].get("media").is_none());
    let d = full
        .chunk_delta(&with_media("m", "m:0", "![a](a.png)", a.clone()))
        .unwrap();
    assert_eq!(d["updated"][0]["block"]["media"], a);
    let d = full
        .chunk_delta(&with_media("m", "m:0", " ![b](docs/b.png)", b.clone()))
        .unwrap();
    assert_eq!(
        d["updated"][0]["block"]["text"],
        json!("See ![a](a.png) ![b](docs/b.png)")
    );
    assert_eq!(
        d["updated"][0]["block"]["media"], b,
        "full mode: only the chunk's own entries travel: {d}"
    );
    let d = full
        .chunk_delta(&chunk_event("m", "m:0", "text", &json!(" tail")))
        .unwrap();
    assert!(
        d["updated"][0]["block"].get("media").is_none(),
        "full mode omits media on chunks that resolved nothing: {d}"
    );
    let d = full
        .chunk_delta(&chunk_event("m", "m:1", "text", &json!("next")))
        .unwrap();
    assert!(
        d["added"][0]["block"].get("media").is_none(),
        "media is per block: {d}"
    );
    assert_eq!(
        full.media_acc.get("m:0").map(|m| Value::Object(m.clone())),
        Some(union.clone()),
        "the accumulator still holds the union for the terminal frame"
    );

    let mut inc = ChatDeltaState::new(&agent(), DeltaEncoding::Incremental, None);
    let d = inc
        .chunk_delta(&with_media("m", "m:0", "![a](a.png)", a.clone()))
        .unwrap();
    assert_eq!(d["added"][0]["block"]["media"], a);
    let d = inc
        .chunk_delta(&with_media("m", "m:0", " ![b](docs/b.png)", b.clone()))
        .unwrap();
    assert_eq!(
        d["updated"][0]["block"]["media"], b,
        "incremental mode: only the chunk's own entries travel: {d}"
    );
    let d = inc
        .chunk_delta(&chunk_event("m", "m:0", "text", &json!(" tail")))
        .unwrap();
    assert!(
        d["updated"][0]["block"].get("media").is_none(),
        "incremental mode omits media on chunks that resolved nothing: {d}"
    );
}

/// A mid-turn resume seeds `media` from the snapshot's text blocks, so the
/// full-mode union after the seed includes what resolved before the client
/// subscribed.
#[test]
fn chat_seed_from_snapshot_primes_media() {
    let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
    s.seed_from_snapshot(&json!({
        "agentId": "agent-1",
        "messages": [{
            "id": "msg-live",
            "role": "assistant",
            "isStreaming": true,
            "contentBlocks": [{
                "id": "msg-live:0", "type": "text", "text": "![a](a.png)",
                "media": { "a.png": { "width": 1, "height": 2 } }
            }]
        }],
    }));
    let mut ev = chunk_event("msg-live", "msg-live:0", "text", &json!(" ![b](b.png)"));
    ev.data["media"] = json!({ "b.png": { "width": 3, "height": 4 } });
    let d = s.chunk_delta(&ev).expect("post-seed chunk");
    assert_eq!(
        d["updated"][0]["block"]["media"],
        json!({ "b.png": { "width": 3, "height": 4 } }),
        "the delta carries only what this chunk resolved (§7.1); the seeded entry \
         already reached the client in the snapshot"
    );
    assert_eq!(
        s.media_acc
            .get("msg-live:0")
            .map(|m| Value::Object(m.clone())),
        Some(json!({
            "a.png": { "width": 1, "height": 2 },
            "b.png": { "width": 3, "height": 4 },
        })),
        "the seeded entry primes the accumulator so the terminal frame carries the union"
    );
}

#[test]
fn merge_live_turn_appends_in_flight_message_idempotently() {
    let mut snapshot = json!({
        "agentId": "agent-1",
        "messages": [],
        "totalMessages": 0,
    });
    let live = json!({
        "messageId": "msg-live",
        "contentBlocks": [{ "id": "msg-live:0", "type": "text", "text": "partial" }],
    });
    merge_live_turn(
        &mut snapshot,
        &agent(),
        &live,
        true,
        None,
        CHAT_SNAPSHOT_MESSAGE_LIMIT,
    );
    let messages = snapshot["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["id"], "msg-live");
    assert_eq!(messages[0]["seq"], 0);
    assert_eq!(messages[0]["isStreaming"], true);
    assert_eq!(messages[0]["role"], "assistant");
    assert_eq!(snapshot["totalMessages"], 1);
    // Idempotent re-merge: same message id already present → no duplicate, no seq bump.
    merge_live_turn(
        &mut snapshot,
        &agent(),
        &live,
        true,
        None,
        CHAT_SNAPSHOT_MESSAGE_LIMIT,
    );
    assert_eq!(snapshot["messages"].as_array().unwrap().len(), 1);
    assert_eq!(snapshot["totalMessages"], 1);
}

/// monorepo#2104 — an orphaned (not-busy) slot's content is merged, flagged
/// `isStreaming: false`: real output, but nothing is coming for it.
#[test]
fn merge_live_turn_merges_an_orphan_slot_as_not_streaming() {
    let mut snapshot = json!({
        "agentId": "agent-1",
        "messages": [],
        "totalMessages": 0,
    });
    let live = json!({
        "messageId": "msg-orphan",
        "contentBlocks": [{ "id": "msg-orphan:0", "type": "text", "text": "partial" }],
    });
    merge_live_turn(
        &mut snapshot,
        &agent(),
        &live,
        false,
        None,
        CHAT_SNAPSHOT_MESSAGE_LIMIT,
    );
    let messages = snapshot["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["id"], "msg-orphan");
    assert_eq!(
        messages[0]["isStreaming"], false,
        "an orphaned slot must never claim to be streaming: {snapshot}"
    );
    assert_eq!(snapshot["totalMessages"], 1);
}

/// An orphan with nothing streamed is skipped — no blank assistant row — while a
/// still-streaming turn that has not produced blocks yet is still merged, so the
/// client learns the message id to reconcile the terminal event against.
#[test]
fn merge_live_turn_skips_an_empty_orphan_but_not_an_empty_live_turn() {
    let empty = json!({ "messageId": "msg-live", "contentBlocks": [] });

    let mut orphan = json!({ "messages": [], "totalMessages": 0 });
    merge_live_turn(
        &mut orphan,
        &agent(),
        &empty,
        false,
        None,
        CHAT_SNAPSHOT_MESSAGE_LIMIT,
    );
    assert!(
        orphan["messages"].as_array().unwrap().is_empty(),
        "an empty orphan slot adds no row: {orphan}"
    );
    assert_eq!(orphan["totalMessages"], 0);

    let mut streaming = json!({ "messages": [], "totalMessages": 0 });
    merge_live_turn(
        &mut streaming,
        &agent(),
        &empty,
        true,
        None,
        CHAT_SNAPSHOT_MESSAGE_LIMIT,
    );
    assert_eq!(streaming["messages"].as_array().unwrap().len(), 1);
    assert_eq!(streaming["messages"][0]["isStreaming"], true);
}

#[test]
fn merge_live_turn_noop_when_message_id_missing() {
    let mut snapshot = json!({ "messages": [], "totalMessages": 0 });
    merge_live_turn(
        &mut snapshot,
        &agent(),
        &json!({ "contentBlocks": [] }),
        true,
        None,
        CHAT_SNAPSHOT_MESSAGE_LIMIT,
    );
    assert!(snapshot["messages"].as_array().unwrap().is_empty());
    assert_eq!(snapshot["totalMessages"], 0);
}

#[test]
fn merge_live_turn_noop_when_snapshot_is_not_object() {
    let mut snapshot = json!([]);
    merge_live_turn(
        &mut snapshot,
        &agent(),
        &json!({ "messageId": "m", "contentBlocks": [] }),
        true,
        None,
        CHAT_SNAPSHOT_MESSAGE_LIMIT,
    );
    assert_eq!(snapshot, json!([]));
}

/// A slim subscription's live-turn merge bounds the in-flight blocks (§5.5):
/// an oversized live `tool_result` is truncated with flags, and an oversized
/// live image (no write-time thumbnail exists mid-turn) has `data` omitted.
/// A full-fidelity merge of the same slot stays untouched.
#[test]
fn merge_live_turn_slims_in_flight_blocks_under_slim_projection() {
    use intent_core::SLIM_PROJECTION_BUDGET_BYTES;
    let big = "x".repeat(SLIM_PROJECTION_BUDGET_BYTES * 4);
    let live = json!({
        "messageId": "msg-live",
        "contentBlocks": [
            { "id": "msg-live:0", "type": "text", "text": "partial" },
            { "id": "msg-live:1", "type": "tool_result", "tool_use_id": "tc-1",
              "output": big, "is_error": false },
            { "id": "msg-live:2", "type": "image", "mimeType": "image/png", "data": big },
        ],
    });

    let mut slim = json!({ "messages": [], "totalMessages": 0 });
    merge_live_turn(
        &mut slim,
        &agent(),
        &live,
        true,
        Some(ConversationProjection::Slim),
        CHAT_SNAPSHOT_MESSAGE_LIMIT,
    );
    let blocks = slim["messages"][0]["contentBlocks"].as_array().unwrap();
    assert_eq!(blocks[0]["text"], "partial", "text untouched");
    assert_eq!(blocks[1]["outputTruncated"], true);
    assert!(
        blocks[1]["output"].as_str().unwrap().len() <= SLIM_PROJECTION_BUDGET_BYTES,
        "live tool_result bounded"
    );
    assert_eq!(blocks[2]["dataTruncated"], true);
    assert!(
        blocks[2].get("data").is_none(),
        "no mid-turn thumbnail → data omitted: {}",
        blocks[2]
    );

    let mut full = json!({ "messages": [], "totalMessages": 0 });
    merge_live_turn(
        &mut full,
        &agent(),
        &live,
        true,
        None,
        CHAT_SNAPSHOT_MESSAGE_LIMIT,
    );
    let blocks = full["messages"][0]["contentBlocks"].as_array().unwrap();
    assert_eq!(
        blocks[1]["output"].as_str().unwrap().len(),
        big.len(),
        "full-fidelity merge untouched"
    );
    assert!(blocks[1].get("outputTruncated").is_none());
}

/// The §5.5 slim page budget survives the live-turn merge: a streaming turn
/// with many individually-capped blocks weighs more than the whole page
/// budget, so appending it beside an at-budget persisted page must evict the
/// oldest persisted rows (never the live turn — the newest row anchors) and
/// re-mint `truncated`/`nextToken` at the first evicted row so the client
/// pages the evicted history back via `agent.getConversation`.
#[test]
fn merge_live_turn_rebudgets_slim_page_evicting_oldest_persisted_rows() {
    use base64::Engine as _;
    use intent_core::{SLIM_PAGE_BUDGET_BYTES, SLIM_PROJECTION_BUDGET_BYTES};
    // Persisted page: 8 rows of ~128KB each (~1MB total mimics a page that
    // arrived at/near budget from the budgeted read).
    let row_text = "p".repeat(128 * 1024);
    let messages: Vec<Value> = (0..8)
        .map(|i| {
            json!({
                "id": format!("m-{i}"),
                "seq": 100 + i,
                "role": "user",
                "contentBlocks": [{ "type": "text", "text": row_text }],
            })
        })
        .collect();
    // Live turn: 400 capped tool_result blocks ≈ 800KB after slimming —
    // alone over the page budget.
    let capped = "x".repeat(SLIM_PROJECTION_BUDGET_BYTES);
    let live_blocks: Vec<Value> = (0..400)
        .map(|i| {
            json!({ "id": format!("msg-live:{i}"), "type": "tool_result",
                    "tool_use_id": format!("tc-{i}"), "output": capped, "is_error": false })
        })
        .collect();
    let live = json!({ "messageId": "msg-live", "contentBlocks": live_blocks });

    let mut snapshot = json!({
        "messages": messages,
        "totalMessages": 108,
        "truncated": true,
        "nextToken": "tok-old",
    });
    merge_live_turn(
        &mut snapshot,
        &agent(),
        &live,
        true,
        Some(ConversationProjection::Slim),
        CHAT_SNAPSHOT_MESSAGE_LIMIT,
    );
    let arr = snapshot["messages"].as_array().unwrap();
    // The live turn survives as the newest row (the budget anchor)…
    assert_eq!(arr.last().unwrap()["id"], "msg-live");
    assert_eq!(snapshot["totalMessages"], 109);
    // …and oldest persisted rows were evicted to make room.
    assert!(
        arr.len() < 9,
        "over-budget merge must evict oldest rows, kept {}",
        arr.len()
    );
    let page_bytes = serde_json::to_string(arr).unwrap().len();
    // The live turn (~0.9MB slim) alone is over the budget, so it is cut to
    // fit (§5.5 single-row bound): its newest blocks become contiguous
    // `bodyOmitted` stubs that keep their ids, and the page fits the budget.
    assert!(
        page_bytes <= SLIM_PAGE_BUDGET_BYTES + 64,
        "merged page must be re-budgeted, got {page_bytes} bytes"
    );
    let live_out = arr.last().unwrap()["contentBlocks"].as_array().unwrap();
    assert_eq!(live_out.len(), 400, "every live block keeps its slot");
    let first_kept = live_out
        .iter()
        .position(|b| b.get("bodyOmitted").is_none())
        .expect("newest live blocks kept");
    assert!(first_kept > 0, "oldest blocks stubbed");
    assert!(live_out[..first_kept].iter().enumerate().all(|(i, b)| *b
        == json!({ "id": format!("msg-live:{i}"), "type": "tool_result", "bodyOmitted": true })));
    // The continuation cursor was re-minted at the oldest KEPT row's seq, so
    // `agent.getConversation {{ nextToken }}` resumes at the first evicted row.
    assert_eq!(snapshot["truncated"], true);
    let token = snapshot["nextToken"].as_str().expect("re-minted token");
    assert_ne!(
        token, "tok-old",
        "cursor must move to the eviction boundary"
    );
    let cursor: Value = serde_json::from_slice(
        &base64::engine::general_purpose::STANDARD_NO_PAD
            .decode(token)
            .unwrap(),
    )
    .unwrap();
    let oldest_kept_seq = arr[0]["seq"].as_u64().unwrap();
    assert_eq!(cursor["b"].as_u64().unwrap(), oldest_kept_seq);
}

/// The merge-time re-budget is slim-only and fit-tolerant: a full-fidelity
/// merge within five rows never evicts (mirroring the unbudgeted full read), and a slim merge
/// whose page already fits keeps every row and the original cursor.
#[test]
fn merge_live_turn_rebudget_noop_for_full_projection_and_fitting_pages() {
    let heavy_text = "p".repeat(700 * 1024);
    let heavy_page = json!({
        "messages": [
            { "id": "m-0", "seq": 0, "role": "user",
              "contentBlocks": [{ "type": "text", "text": heavy_text }] },
        ],
        "totalMessages": 1,
        "truncated": false,
        "nextToken": Value::Null,
    });
    let live = json!({
        "messageId": "msg-live",
        "contentBlocks": [{ "id": "msg-live:0", "type": "text", "text": "partial" }],
    });

    // Full projection: the (over-budget) persisted row is untouched.
    let mut full = heavy_page.clone();
    merge_live_turn(
        &mut full,
        &agent(),
        &live,
        true,
        None,
        CHAT_SNAPSHOT_MESSAGE_LIMIT,
    );
    assert_eq!(full["messages"].as_array().unwrap().len(), 2);
    assert_eq!(full["truncated"], false);

    // Slim projection, small page: everything fits, nothing evicted, the
    // original cursor is preserved.
    let mut slim = json!({
        "messages": [
            { "id": "m-0", "seq": 5, "role": "user",
              "contentBlocks": [{ "type": "text", "text": "small" }] },
        ],
        "totalMessages": 6,
        "truncated": true,
        "nextToken": "tok-old",
    });
    merge_live_turn(
        &mut slim,
        &agent(),
        &live,
        true,
        Some(ConversationProjection::Slim),
        CHAT_SNAPSHOT_MESSAGE_LIMIT,
    );
    assert_eq!(slim["messages"].as_array().unwrap().len(), 2);
    assert_eq!(
        slim["nextToken"], "tok-old",
        "fitting page keeps its cursor"
    );
}

/// The count cap applies even without slim projection. Cursor re-minting must
/// work when a complete twenty-row transcript first gains an unpersisted row.
#[test]
fn twenty_message_live_overlay_caps_full_and_slim_pages_without_losing_history() {
    for projection in [None, Some(ConversationProjection::Slim)] {
        let messages: Vec<Value> = (0..20)
            .map(|seq| {
                json!({ "id": format!("m-{seq}"), "seq": seq,
                "role": "user", "contentBlocks": [{ "type": "text", "text": "small" }] })
            })
            .collect();
        let mut snapshot = json!({ "messages": messages, "totalMessages": 20,
            "truncated": false, "nextToken": null });
        let live = json!({ "messageId": "live", "contentBlocks": [] });
        merge_live_turn(
            &mut snapshot,
            &agent(),
            &live,
            true,
            projection,
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        );
        assert_eq!(snapshot["messages"].as_array().unwrap().len(), 20);
        assert_eq!(snapshot["messages"][0]["id"], "m-1");
        assert_eq!(snapshot["messages"][19]["id"], "live");
        assert_eq!(snapshot["totalMessages"], 21);
        assert_eq!(snapshot["truncated"], true);
        let older =
            intent_services::pagination::page_window(20, Some(20), snapshot["nextToken"].as_str());
        assert_eq!((older.start, older.end), (0, 1));
        // A persist/slot-clear race must not count or append the same row twice.
        let unchanged = snapshot.clone();
        merge_live_turn(
            &mut snapshot,
            &agent(),
            &live,
            true,
            projection,
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        );
        assert_eq!(snapshot, unchanged);
    }
}

/// Byte eviction can shorten a count-bounded page further. An oversized live
/// anchor is cut to fit (a text preview), so it no longer crowds the page
/// out, and every displaced persisted row is reachable.
#[test]
fn configured_live_overlay_preserves_byte_budget_and_one_message_floor() {
    for limit in [1, 5, 20, 50] {
        for live_bytes in [200 * 1024, 600 * 1024] {
            let messages: Vec<Value> = (0..5)
            .map(|seq| json!({ "id": format!("m-{seq}"), "seq": seq,
                "role": "user", "contentBlocks": [{ "type": "text", "text": "p".repeat(80 * 1024) }] }))
            .collect();
            let mut snapshot = json!({ "messages": messages, "totalMessages": 5,
            "truncated": false, "nextToken": null });
            let live = json!({ "messageId": "live", "contentBlocks": [
            { "type": "text", "text": "x".repeat(live_bytes) }] });
            merge_live_turn(
                &mut snapshot,
                &agent(),
                &live,
                true,
                Some(ConversationProjection::Slim),
                limit,
            );
            let rows = snapshot["messages"].as_array().unwrap();
            let oversized = live_bytes > SLIM_PAGE_BUDGET_BYTES;
            // An oversized live row is cut to a ~2KB preview, so all five
            // persisted rows fit beside it; a 200 KiB one leaves room for 3.
            assert_eq!(rows.len(), limit.min(if oversized { 6 } else { 4 }));
            assert_eq!(rows.last().unwrap()["id"], "live");
            let live_block = &rows.last().unwrap()["contentBlocks"][0];
            assert_eq!(live_block["textTruncated"] == true, oversized);
            let bytes: usize = rows
                .iter()
                .map(intent_services::pagination::serialized_size)
                .sum();
            assert!(bytes <= SLIM_PAGE_BUDGET_BYTES);
            assert_eq!(snapshot["totalMessages"], 6);
            if rows.len() == 6 {
                assert_eq!(snapshot["truncated"], false, "nothing was evicted");
                continue;
            }
            assert_eq!(snapshot["truncated"], true);
            let older = intent_services::pagination::page_window(
                5,
                Some(5),
                snapshot["nextToken"].as_str(),
            );
            assert_eq!(
                older.end,
                usize::try_from(rows[0]["seq"].as_u64().unwrap()).unwrap()
            );
            assert_eq!(older.start, 0);
            eprintln!(
                "five-message live overlay: rows={} message_bytes={bytes} older_end={}",
                rows.len(),
                older.end
            );
        }
    }
}

// --- task_delta re-read arm (channel-mapping regression) ------------------

mod task_delta_re_read {
    use super::*;
    use intent_core::{
        BoxFuture, ContentType, Error, Note, NoteId, NoteMetadata, NoteVisibility, Result,
        TaskMetadata, WorkspaceApi, WorkspaceId,
    };
    use std::collections::HashSet;

    /// Minimal `WorkspaceApi` that serves pre-canned [`Note`]s from `get_note`
    /// by id — `spec` for the spec fixture, `other`'s own id for the second
    /// task-note fixture, anything else for the primary task-note fixture
    /// (`NotFound` when the fixture is `None`) — and all fixtures from
    /// `list_notes` (the spec-flip path's one bounded read). Everything else
    /// falls through to the trait defaults, which is fine because
    /// `task_delta` only touches these two.
    struct StaticNoteApi {
        note: Option<Note>,
        spec: Option<Note>,
        other: Option<Note>,
    }

    impl StaticNoteApi {
        fn new(note: Option<Note>) -> Self {
            Self {
                note,
                spec: None,
                other: None,
            }
        }
    }

    impl WorkspaceApi for StaticNoteApi {
        fn get_note(
            &self,
            _workspace_id: WorkspaceId,
            note_id: NoteId,
        ) -> BoxFuture<'_, Result<Note>> {
            let note = if note_id.as_str() == "spec" {
                self.spec.clone()
            } else if self.other.as_ref().is_some_and(|n| n.id == note_id) {
                self.other.clone()
            } else {
                self.note.clone()
            };
            Box::pin(async move { note.ok_or_else(|| Error::NotFound("note".to_string())) })
        }

        fn list_notes<'a>(
            &'a self,
            _workspace_id: &'a WorkspaceId,
        ) -> BoxFuture<'a, Result<Vec<Note>>> {
            let notes: Vec<Note> = self
                .spec
                .iter()
                .chain(self.note.iter())
                .chain(self.other.iter())
                .cloned()
                .collect();
            Box::pin(async move { Ok(notes) })
        }
    }

    fn ws() -> WorkspaceId {
        WorkspaceId::from("w")
    }

    fn note_with(task: Option<TaskMetadata>) -> Note {
        Note {
            id: NoteId::from("n-1"),
            workspace_id: ws(),
            title: "T".to_string(),
            content: String::new(),
            content_type: ContentType::Markdown,
            tags: vec![],
            is_pinned: false,
            is_archived: false,
            is_default: false,
            parent_id: None,
            visibility: NoteVisibility::Workspace,
            metadata: NoteMetadata { task },
            created_at: "t0".to_string(),
            rev: 0,
            updated_at: "t0".to_string(),
        }
    }

    fn spec_note(content: &str) -> Note {
        Note {
            id: NoteId::from("spec"),
            content: content.to_string(),
            ..note_with(None)
        }
    }

    fn note_event(event_type: &str, note_id: &str) -> Event {
        Event {
            id: "evt-1".into(),
            event_type: event_type.to_string(),
            timestamp: now_iso(),
            workspace_id: ws(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            actor: EventActor {
                actor_type: ActorType::System,
                ..Default::default()
            },
            data: json!({ "noteId": note_id }),
        }
    }

    #[tokio::test]
    async fn note_delta_slim_projection_bounds_re_read_rows() {
        // The note channel's slim projection (v8.2, monorepo#3586) shapes the
        // `added`/`updated` delta re-reads like the seq-0 snapshot: `content`
        // omitted, `contentPreview` (500 chars) + `contentLength` in its
        // place; full (None) keeps the complete wire Note.
        let mut note = note_with(None);
        note.content = "x".repeat(1000);
        let api = StaticNoteApi::new(Some(note));
        for (event_type, key) in [(NOTE_CREATED, "added"), (NOTE_UPDATED, "updated")] {
            let delta = note_delta(
                &api,
                &ws(),
                &note_event(event_type, "n-1"),
                Some(NoteListProjection::Slim),
                None,
            )
            .await
            .expect("delta");
            let row = &delta[key][0];
            assert!(row.get("content").is_none(), "slim omits content: {row}");
            assert_eq!(row["contentPreview"].as_str().map(str::len), Some(500));
            assert_eq!(row["contentLength"].as_i64(), Some(1000));
        }
        let delta = note_delta(&api, &ws(), &note_event(NOTE_UPDATED, "n-1"), None, None)
            .await
            .expect("delta");
        let row = &delta["updated"][0];
        assert_eq!(row["content"].as_str().map(str::len), Some(1000));
        assert!(row.get("contentPreview").is_none(), "full row: {row}");
    }

    #[tokio::test]
    async fn note_delta_max_content_bytes_truncates_like_note_get() {
        // Truncated note reads: `added`/`updated` re-reads of a large note
        // carry the cut prefix plus the markers, the same row `note.get`
        // serves; a note under the limit arrives full without markers, and
        // slim rows ignore the limit.
        let mut note = note_with(None);
        note.content = "line one\nline two\nline three\n".to_string();
        let full_bytes = note.content.len();
        let api = StaticNoteApi::new(Some(note.clone()));
        for (event_type, key) in [(NOTE_CREATED, "added"), (NOTE_UPDATED, "updated")] {
            let delta = note_delta(&api, &ws(), &note_event(event_type, "n-1"), None, Some(20))
                .await
                .expect("delta");
            let row = &delta[key][0];
            assert_eq!(row["content"], "line one\nline two\n");
            assert_eq!(row["contentTruncated"], true);
            assert_eq!(row["contentBytes"], full_bytes);
            assert_eq!(row, &intent_core::note_bounded_row(note.clone(), 20));
        }
        let delta = note_delta(
            &api,
            &ws(),
            &note_event(NOTE_UPDATED, "n-1"),
            None,
            Some(1_000),
        )
        .await
        .expect("delta");
        assert_eq!(delta["updated"][0], serde_json::to_value(&note).unwrap());
        let delta = note_delta(
            &api,
            &ws(),
            &note_event(NOTE_UPDATED, "n-1"),
            Some(NoteListProjection::Slim),
            Some(5),
        )
        .await
        .expect("delta");
        let row = &delta["updated"][0];
        assert!(row.get("content").is_none() && row.get("contentTruncated").is_none());
        assert_eq!(row["contentLength"].as_u64(), Some(full_bytes as u64));
    }

    #[tokio::test]
    async fn note_updated_emits_removed_ids_when_task_was_demoted() {
        // The re-read note no longer projects a task → the delta must remove it
        // from every subscribed task list.
        let api = StaticNoteApi::new(Some(note_with(None)));
        let d = task_delta(
            &api,
            &ws(),
            &note_event(NOTE_UPDATED, "n-1"),
            &mut HashSet::new(),
        )
        .await
        .expect("delta must be emitted for demotion");
        assert_eq!(d["removedIds"][0], "n-1");
        assert!(d.get("updated").is_none());
        assert!(d.get("added").is_none());
    }

    #[tokio::test]
    async fn task_status_changed_also_emits_removed_ids_when_task_missing() {
        // The `task:status-changed` arm shares the re-read path with
        // `note:updated`; a demotion that races a status event must still be
        // reported as a removal, not silently dropped.
        let api = StaticNoteApi::new(Some(note_with(None)));
        let d = task_delta(
            &api,
            &ws(),
            &note_event(TASK_STATUS_CHANGED, "n-1"),
            &mut HashSet::new(),
        )
        .await
        .expect("delta must be emitted");
        assert_eq!(d["removedIds"][0], "n-1");
    }

    #[tokio::test]
    async fn note_updated_still_emits_updated_when_task_present() {
        // Regression guard: the removal path must not swallow legitimate
        // `updated` deltas when the note is still a task. With no spec note
        // readable, `specLinked` degrades to false (matching `task.list`).
        let api = StaticNoteApi::new(Some(note_with(Some(TaskMetadata::default()))));
        let d = task_delta(
            &api,
            &ws(),
            &note_event(NOTE_UPDATED, "n-1"),
            &mut HashSet::new(),
        )
        .await
        .expect("delta must be emitted");
        assert_eq!(d["updated"][0]["id"], "n-1");
        assert_eq!(d["updated"][0]["specLinked"], false);
        assert!(d.get("removedIds").is_none());
    }

    #[tokio::test]
    async fn updated_row_carries_spec_linked_true_when_spec_links_the_task() {
        // `specLinked` semantics match `task.list` (§5.4): true iff the task
        // id appears in the spec body's `intent://local/task/{id}` links.
        let mut api = StaticNoteApi::new(Some(note_with(Some(TaskMetadata::default()))));
        api.spec = Some(spec_note("- [ ] [T](intent://local/task/n-1)"));
        let mut linked = HashSet::new();
        let d = task_delta(&api, &ws(), &note_event(NOTE_UPDATED, "n-1"), &mut linked)
            .await
            .expect("delta must be emitted");
        assert_eq!(d["updated"][0]["specLinked"], true, "delta: {d}");
        assert!(
            linked.contains("n-1"),
            "the per-task spec read must refresh the tracked link set"
        );
    }

    #[tokio::test]
    async fn added_row_carries_spec_linked_flag() {
        // The `note:created` arm stamps the flag too — false when the spec
        // links a different task.
        let mut api = StaticNoteApi::new(Some(note_with(Some(TaskMetadata::default()))));
        api.spec = Some(spec_note("- [ ] [Other](intent://local/task/n-2)"));
        let d = task_delta(
            &api,
            &ws(),
            &note_event(NOTE_CREATED, "n-1"),
            &mut HashSet::new(),
        )
        .await
        .expect("delta must be emitted");
        assert_eq!(d["added"][0]["specLinked"], false, "delta: {d}");
    }

    // --- spec-body edits refresh flipped `specLinked` flags (monorepo#2407) --

    #[tokio::test]
    async fn spec_edit_adding_a_link_emits_updated_row_with_spec_linked_true() {
        // A spec `note:updated` no longer maps to the junk
        // `removedIds: ["spec"]`: the link set is diffed against the tracked
        // one and the newly linked task's row is re-emitted with
        // `specLinked: true`.
        let mut api = StaticNoteApi::new(Some(note_with(Some(TaskMetadata::default()))));
        api.spec = Some(spec_note("- [ ] [T](intent://local/task/n-1)"));
        let mut linked = HashSet::new();
        let d = task_delta(&api, &ws(), &note_event(NOTE_UPDATED, "spec"), &mut linked)
            .await
            .expect("flip delta must be emitted");
        assert_eq!(d["updated"].as_array().map(Vec::len), Some(1), "delta: {d}");
        assert_eq!(d["updated"][0]["id"], "n-1");
        assert_eq!(d["updated"][0]["specLinked"], true, "delta: {d}");
        assert!(d.get("removedIds").is_none(), "delta: {d}");
        assert!(d.get("added").is_none(), "delta: {d}");
    }

    #[tokio::test]
    async fn spec_edit_removing_a_link_emits_updated_row_with_spec_linked_false() {
        let mut api = StaticNoteApi::new(Some(note_with(Some(TaskMetadata::default()))));
        api.spec = Some(spec_note("no links left"));
        let mut linked = HashSet::from(["n-1".to_string()]);
        let d = task_delta(&api, &ws(), &note_event(NOTE_UPDATED, "spec"), &mut linked)
            .await
            .expect("flip delta must be emitted");
        assert_eq!(d["updated"][0]["id"], "n-1");
        assert_eq!(d["updated"][0]["specLinked"], false, "delta: {d}");
    }

    #[tokio::test]
    async fn spec_edit_not_touching_links_emits_no_delta() {
        // Same link set before and after → nothing flipped → no rows at all
        // (unrelated tasks must not be re-emitted on every spec keystroke).
        let mut api = StaticNoteApi::new(Some(note_with(Some(TaskMetadata::default()))));
        api.spec = Some(spec_note("edited body\n- [ ] [T](intent://local/task/n-1)"));
        let mut linked = HashSet::from(["n-1".to_string()]);
        let d = task_delta(&api, &ws(), &note_event(NOTE_UPDATED, "spec"), &mut linked).await;
        assert!(d.is_none(), "no delta expected: {d:?}");
    }

    #[tokio::test]
    async fn spec_edit_flip_is_emitted_once_then_settles() {
        // The tracked set is replaced by the flip, so replaying the same spec
        // state emits nothing further.
        let mut api = StaticNoteApi::new(Some(note_with(Some(TaskMetadata::default()))));
        api.spec = Some(spec_note("- [ ] [T](intent://local/task/n-1)"));
        let mut linked = HashSet::new();
        task_delta(&api, &ws(), &note_event(NOTE_UPDATED, "spec"), &mut linked)
            .await
            .expect("first flip delta");
        let d = task_delta(&api, &ws(), &note_event(NOTE_UPDATED, "spec"), &mut linked).await;
        assert!(d.is_none(), "replay must settle: {d:?}");
    }

    #[tokio::test]
    async fn spec_link_to_a_non_task_id_emits_no_row() {
        // A dangling `intent://local/task/{id}` link (no such task note)
        // flips silently — there is no row to refresh.
        let mut api = StaticNoteApi::new(Some(note_with(Some(TaskMetadata::default()))));
        api.spec = Some(spec_note("- [ ] [Ghost](intent://local/task/ghost)"));
        let mut linked = HashSet::new();
        let d = task_delta(&api, &ws(), &note_event(NOTE_UPDATED, "spec"), &mut linked).await;
        assert!(d.is_none(), "no delta expected: {d:?}");
        assert!(linked.contains("ghost"), "the tracked set still advances");
    }

    #[tokio::test]
    async fn per_task_stamp_must_not_adopt_other_tasks_link_changes() {
        // Interleaving race (PR #1224 review, r3784216992): a spec write that
        // links n-2 commits, then n-1's own event is processed BEFORE the
        // spec's `note:updated` reaches the forwarder. The per-task arm's
        // fresh spec read already sees n-2's link, but must update only n-1
        // in the tracked set — adopting n-2's membership without re-emitting
        // its row would make the later flip diff see no difference, leaving
        // the subscriber's n-2 flag permanently stale.
        let mut api = StaticNoteApi::new(Some(note_with(Some(TaskMetadata::default()))));
        api.other = Some(Note {
            id: NoteId::from("n-2"),
            ..note_with(Some(TaskMetadata::default()))
        });
        api.spec = Some(spec_note("- [ ] [Other](intent://local/task/n-2)"));
        let mut linked = HashSet::new();
        let d = task_delta(&api, &ws(), &note_event(NOTE_UPDATED, "n-1"), &mut linked)
            .await
            .expect("delta must be emitted");
        assert_eq!(d["updated"][0]["specLinked"], false, "delta: {d}");
        assert!(
            !linked.contains("n-2"),
            "per-task stamp must not adopt n-2's membership: {linked:?}"
        );
        // The spec event arrives next: its flip diff still sees n-2 as new
        // and re-emits the row the subscriber has never seen linked.
        let d = task_delta(&api, &ws(), &note_event(NOTE_UPDATED, "spec"), &mut linked)
            .await
            .expect("flip delta must be emitted");
        assert_eq!(d["updated"][0]["id"], "n-2", "delta: {d}");
        assert_eq!(d["updated"][0]["specLinked"], true, "delta: {d}");
    }

    #[tokio::test]
    async fn spec_deletion_emits_updated_rows_unlinking_tracked_tasks() {
        // Spec `note:deleted` routes through the same flip diff against the
        // now-empty link set (PR #1224 review, r3784217143): every tracked
        // task is re-emitted `specLinked: false` instead of the subscriber
        // holding stale flags forever.
        let api = StaticNoteApi::new(Some(note_with(Some(TaskMetadata::default()))));
        let mut linked = HashSet::from(["n-1".to_string()]);
        let d = task_delta(&api, &ws(), &note_event(NOTE_DELETED, "spec"), &mut linked)
            .await
            .expect("flip delta must be emitted");
        assert_eq!(d["updated"][0]["id"], "n-1");
        assert_eq!(d["updated"][0]["specLinked"], false, "delta: {d}");
        assert!(d.get("removedIds").is_none(), "delta: {d}");
        assert!(linked.is_empty(), "tracked set must drain: {linked:?}");
    }
}

// --- workspace channel — retired workspaces are opt-in (includeRetired) ----

mod workspace_retired_opt_in {
    use super::*;
    use intent_core::{
        chief_workspace, BoxFuture, Result, Workspace, WorkspaceApi, WorkspaceId,
        WorkspaceListFilter, WorkspaceStatus,
    };

    /// `ws-live` is Active, `ws-retired` is Retired; the list honors the
    /// filter like the store does.
    struct RetiredApi;

    fn row(id: &str) -> Workspace {
        let mut ws = Workspace {
            id: WorkspaceId::from(id),
            ..chief_workspace()
        };
        if id == "ws-retired" {
            ws.status = WorkspaceStatus::Retired;
            ws.archived = true;
            ws.retired_at = Some("2026-10-22T00:00:00Z".to_string());
        }
        ws
    }

    impl WorkspaceApi for RetiredApi {
        fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
            Box::pin(async move { Ok(row(id.as_str())) })
        }

        fn list_workspaces(
            &self,
            filter: WorkspaceListFilter,
        ) -> BoxFuture<'_, Result<Vec<Workspace>>> {
            Box::pin(async move {
                Ok(["ws-live", "ws-retired"]
                    .into_iter()
                    .map(row)
                    .filter(|w| filter.admits(w))
                    .collect())
            })
        }
    }

    fn event(event_type: &str, id: &str) -> Event {
        Event {
            id: "evt-1".into(),
            event_type: event_type.to_string(),
            timestamp: now_iso(),
            workspace_id: WorkspaceId::from(id),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            actor: EventActor {
                actor_type: ActorType::System,
                ..Default::default()
            },
            data: json!({ "workspaceId": id }),
        }
    }

    fn snapshot_ids(v: &Value) -> Vec<String> {
        v.as_array()
            .unwrap()
            .iter()
            .map(|w| w["id"].as_str().unwrap().to_string())
            .collect()
    }

    /// The seq-0 snapshot excludes retired rows unless the subscriber opted
    /// in; the generic channel snapshot never includes them.
    #[tokio::test]
    async fn snapshot_excludes_retired_unless_opted_in() {
        assert_eq!(
            snapshot_ids(&workspace_snapshot(&RetiredApi, false).await),
            vec!["ws-live"]
        );
        assert_eq!(
            snapshot_ids(&workspace_snapshot(&RetiredApi, true).await),
            vec!["ws-live", "ws-retired"]
        );
        let generic = channel_snapshot(
            &RetiredApi,
            Channel::Workspace,
            &WorkspaceId::from(String::new()),
            None,
        )
        .await;
        assert_eq!(snapshot_ids(&generic), vec!["ws-live"]);
    }

    /// For a subscriber that did not opt in, a retire transition arrives as a
    /// removal and a retired row is never added; an opted-in subscriber gets
    /// the retired row as an update.
    #[tokio::test]
    async fn retire_is_a_removal_unless_opted_in() {
        let retire = event(WORKSPACE_UPDATED, "ws-retired");
        let d = workspace_delta(&RetiredApi, &retire, None, false)
            .await
            .unwrap();
        assert_eq!(d, json!({ "removedIds": ["ws-retired"] }));

        let mut visible: HashSet<String> = ["ws-retired".to_string()].into();
        let d = workspace_delta(&RetiredApi, &retire, Some(&mut visible), false)
            .await
            .unwrap();
        assert_eq!(d, json!({ "removedIds": ["ws-retired"] }));
        assert!(visible.is_empty(), "removed from the shown set");
        assert!(
            workspace_delta(&RetiredApi, &retire, Some(&mut visible), false)
                .await
                .is_none(),
            "a non-administrator never gets a tombstone for an id it was not shown"
        );
        assert!(workspace_delta(
            &RetiredApi,
            &event(WORKSPACE_CREATED, "ws-retired"),
            None,
            false
        )
        .await
        .is_none());

        let d = workspace_delta(&RetiredApi, &retire, None, true)
            .await
            .unwrap();
        assert_eq!(d["updated"][0]["id"], "ws-retired", "{d}");
        assert_eq!(d["updated"][0]["status"], "Retired", "{d}");
        let d = workspace_delta(
            &RetiredApi,
            &event(WORKSPACE_UPDATED, "ws-live"),
            None,
            false,
        )
        .await
        .unwrap();
        assert_eq!(d["updated"][0]["id"], "ws-live", "{d}");
    }

    /// `workspace.subscribe { includeRetired }` is an optional strict bool:
    /// only omission means `false`; any supplied non-boolean, `null`
    /// included, is rejected (PROTOCOL §5.1).
    #[test]
    fn subscribe_params_parse_include_retired() {
        let parse = |v: Value| parse_workspace_subscribe_params(v.as_object().unwrap());
        assert!(!parse(json!({})).unwrap().include_retired);
        assert!(
            !parse(json!({ "includeRetired": false }))
                .unwrap()
                .include_retired
        );
        assert!(parse(json!({ "includeRetired": null })).is_err());
        assert!(parse(json!({ "includeRetired": 1 })).is_err());
        assert!(
            parse(json!({ "includeRetired": true }))
                .unwrap()
                .include_retired
        );
        assert!(parse(json!({ "includeRetired": "yes" })).is_err());
    }
}

// --- workspace_delta — the virtual Chief workspace never rides a delta -----

mod workspace_delta_chief {
    use super::*;
    use intent_core::{
        chief_workspace, BoxFuture, Result, Workspace, WorkspaceApi, WorkspaceId,
        CHIEF_WORKSPACE_ID,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// `get_workspace` answers EVERY id (Chief included, mirroring the
    /// services' synthesized Chief shape) and counts its calls, so a test can
    /// prove the Chief guard short-circuits before the re-read.
    struct AnyWorkspaceApi {
        reads: AtomicUsize,
    }

    impl WorkspaceApi for AnyWorkspaceApi {
        fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                Ok(Workspace {
                    id,
                    ..chief_workspace()
                })
            })
        }
    }

    fn workspace_event(event_type: &str, workspace_id: &str, data_id: Option<&str>) -> Event {
        Event {
            id: "evt-1".into(),
            event_type: event_type.to_string(),
            timestamp: now_iso(),
            workspace_id: WorkspaceId::from(workspace_id),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            actor: EventActor {
                actor_type: ActorType::System,
                ..Default::default()
            },
            data: match data_id {
                Some(id) => json!({ "workspaceId": id }),
                None => json!({}),
            },
        }
    }

    #[tokio::test]
    async fn chief_scoped_events_map_to_no_delta_without_a_re_read() {
        // `workspace.list` and the seq-0 snapshot filter `__chief__` at the
        // store; the delta path must agree or a Chief-scoped status event
        // upserts the virtual workspace into subscribed clients' lists.
        let api = AnyWorkspaceApi {
            reads: AtomicUsize::new(0),
        };
        for event_type in [
            WORKSPACE_CREATED,
            WORKSPACE_UPDATED,
            WORKSPACE_DELETED,
            WORKSPACE_ACTIVITY_CHANGED,
            WORKSPACE_ATTENTION_CHANGED,
            WORKSPACE_DISPLAY_STATUS_CHANGED,
            WORKSPACE_WAITING_CHANGED,
            PR_LINKED,
            PR_UPDATED,
            PR_UNLINKED,
        ] {
            // Id resolved from `data.workspaceId` …
            let from_data = workspace_event(event_type, "w", Some(CHIEF_WORKSPACE_ID));
            assert!(
                workspace_delta(&api, &from_data, None, false)
                    .await
                    .is_none(),
                "{event_type} with data.workspaceId=__chief__ must map to no delta"
            );
            // … and from the event's own `workspaceId` fallback.
            let from_event = workspace_event(event_type, CHIEF_WORKSPACE_ID, None);
            assert!(
                workspace_delta(&api, &from_event, None, false)
                    .await
                    .is_none(),
                "{event_type} scoped to __chief__ must map to no delta"
            );
        }
        assert_eq!(
            api.reads.load(Ordering::SeqCst),
            0,
            "the Chief guard must short-circuit before the get_workspace re-read"
        );
    }

    #[tokio::test]
    async fn real_workspace_events_still_map_to_deltas() {
        let api = AnyWorkspaceApi {
            reads: AtomicUsize::new(0),
        };
        let d = workspace_delta(
            &api,
            &workspace_event(WORKSPACE_UPDATED, "w", Some("w")),
            None,
            false,
        )
        .await
        .expect("real workspace update maps to a delta");
        assert_eq!(d["updated"][0]["id"], "w", "delta: {d}");
        let d = workspace_delta(
            &api,
            &workspace_event(WORKSPACE_CREATED, "w", None),
            None,
            false,
        )
        .await
        .expect("real workspace create maps to a delta");
        assert_eq!(d["added"][0]["id"], "w", "delta: {d}");
        let d = workspace_delta(
            &api,
            &workspace_event(WORKSPACE_DELETED, "w", None),
            None,
            false,
        )
        .await
        .expect("real workspace delete maps to a delta");
        assert_eq!(d["removedIds"][0], "w", "delta: {d}");
        assert_eq!(api.reads.load(Ordering::SeqCst), 2);
    }
}

// --- workspace_delta rows carry the list projection (slim_for_list) --------

mod workspace_delta_list_projection {
    use super::*;
    use intent_core::{
        chief_workspace, BoxFuture, PullRequestInfo, PullRequestStatus, Result, SetupScript,
        TokenUsage, Workspace, WorkspaceApi, WorkspaceId, WORKSPACE_LIST_PR_CAP,
        WORKSPACE_LIST_PR_KEYS, WORKSPACE_LIST_ROW_KEYS,
    };

    /// `get_workspace` serves the FULL detail row (`workspace.get` shape):
    /// detail-only `tokenUsage` / `setupScript` / `contextLinks`, and a PR
    /// pool over [`WORKSPACE_LIST_PR_CAP`] whose entries carry the detail-only
    /// `headSha` / `author`.
    struct DetailWorkspaceApi;

    /// Pool length served by the detail read: over the list cap so the
    /// truncation (and `pullRequestsTotal`) is exercised on the delta path.
    const POOL_LEN: usize = WORKSPACE_LIST_PR_CAP + 3;

    fn pr(number: usize) -> PullRequestInfo {
        PullRequestInfo {
            id: format!("pr-{number}"),
            number: u64::try_from(number).expect("small"),
            url: format!("https://github.com/o/r/pull/{number}"),
            title: format!("PR {number}"),
            status: PullRequestStatus::Open,
            created_at: "t0".to_string(),
            updated_at: format!("t{number}"),
            base_ref: Some("main".to_string()),
            head_ref: Some(format!("feat/{number}")),
            head_sha: Some("0123456789abcdef0123456789abcdef01234567".to_string()),
            author: Some("octocat".to_string()),
            mergeable: Some(true),
            mergeable_state: Some("clean".to_string()),
            is_draft: Some(false),
            is_in_merge_queue: None,
        }
    }

    impl WorkspaceApi for DetailWorkspaceApi {
        fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
            Box::pin(async move {
                Ok(Workspace {
                    id,
                    token_usage: Some(TokenUsage::default()),
                    setup_script: Some(SetupScript {
                        script: "npm install".to_string(),
                        project_type: None,
                        updated_at: 1,
                        generated_by: None,
                    }),
                    context_links: Some(vec![]),
                    active_pull_request: Some(pr(1)),
                    pull_requests: Some((1..=POOL_LEN).map(pr).collect()),
                    ..chief_workspace()
                })
            })
        }
    }

    fn workspace_event(event_type: &str) -> Event {
        Event {
            id: "evt-1".into(),
            event_type: event_type.to_string(),
            timestamp: now_iso(),
            workspace_id: WorkspaceId::from("w"),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            actor: EventActor {
                actor_type: ActorType::System,
                ..Default::default()
            },
            data: json!({ "workspaceId": "w" }),
        }
    }

    #[tokio::test]
    async fn external_pr_changes_refresh_home_rows_without_a_status_transition() {
        use intent_core::events::{
            GIT_ROOT_REGISTERED, GIT_ROOT_UNREGISTERED, GIT_ROOT_UPDATED, PR_MONITOR_CANCELLED,
            PR_MONITOR_CHANGED, PR_MONITOR_COMPLETED, PR_MONITOR_REGISTERED,
        };
        for event_type in [
            GIT_ROOT_REGISTERED,
            GIT_ROOT_UPDATED,
            GIT_ROOT_UNREGISTERED,
            PR_MONITOR_REGISTERED,
            PR_MONITOR_CHANGED,
            PR_MONITOR_COMPLETED,
            PR_MONITOR_CANCELLED,
        ] {
            assert!(
                channel_event_types(Channel::Workspace)
                    .iter()
                    .any(|t| t == event_type),
                "Home must subscribe to {event_type}"
            );
            let delta = workspace_delta(
                &DetailWorkspaceApi,
                &workspace_event(event_type),
                None,
                false,
            )
            .await
            .expect("external PR changes refresh the background list row");
            assert_eq!(delta["updated"][0]["id"], "w");
            assert_eq!(
                delta["updated"][0]["pullRequests"]
                    .as_array()
                    .unwrap()
                    .len(),
                WORKSPACE_LIST_PR_CAP
            );
        }
    }

    #[tokio::test]
    async fn delta_rows_are_slimmed_like_the_seq_0_snapshot() {
        // The `workspace` channel re-reads via `workspace.get` (full detail
        // row); the pushed `added` / `updated` row must nonetheless be the
        // `slim_for_list` shape the lite seq-0 snapshot serves, so a delta
        // never re-hydrates `tokenUsage` / `setupScript` / `contextLinks`
        // or an uncapped PR pool into subscribed clients' lists.
        for (event_type, key) in [
            (WORKSPACE_CREATED, "added"),
            (WORKSPACE_UPDATED, "updated"),
            (PR_UPDATED, "updated"),
        ] {
            let d = workspace_delta(
                &DetailWorkspaceApi,
                &workspace_event(event_type),
                None,
                false,
            )
            .await
            .expect("delta");
            let row = &d[key][0];
            let obj = row.as_object().expect("row object");
            for detail in ["tokenUsage", "setupScript", "contextLinks", "diskUsage"] {
                assert!(
                    !obj.contains_key(detail),
                    "{event_type}: delta row carries detail-only `{detail}`: {row}"
                );
            }
            let unlisted: Vec<&str> = obj
                .keys()
                .map(String::as_str)
                .filter(|k| !WORKSPACE_LIST_ROW_KEYS.contains(k))
                .collect();
            assert!(
                unlisted.is_empty(),
                "{event_type}: delta row carries keys outside WORKSPACE_LIST_ROW_KEYS: \
                 {unlisted:?}: {row}"
            );
            let prs = row["pullRequests"].as_array().expect("pullRequests");
            assert_eq!(prs.len(), WORKSPACE_LIST_PR_CAP, "{event_type}: {row}");
            assert_eq!(
                row["pullRequestsTotal"].as_u64().map(usize::try_from),
                Some(Ok(POOL_LEN)),
                "{event_type}: {row}"
            );
            for entry in prs.iter().chain(std::iter::once(&row["activePullRequest"])) {
                let unlisted: Vec<&str> = entry
                    .as_object()
                    .expect("pr object")
                    .keys()
                    .map(String::as_str)
                    .filter(|k| !WORKSPACE_LIST_PR_KEYS.contains(k))
                    .collect();
                assert!(
                    unlisted.is_empty(),
                    "{event_type}: PR entry carries keys outside WORKSPACE_LIST_PR_KEYS: \
                     {unlisted:?}: {entry}"
                );
            }
        }
    }
}

// --- agent_delta rows carry the list projection (intent-hq/intent#5383) ----

mod agent_delta_list_projection {
    use super::*;
    use intent_core::{
        format_key_bytes_table, serialized_key_bytes, AgentId, AgentLite, BoxFuture, Result,
        WorkspaceApi, WorkspaceId, AGENT_LIST_PREVIEW_BUDGET_BYTES, AGENT_LIST_ROW_BUDGET_BYTES,
        AGENT_LIST_ROW_KEYS, AGENT_LIST_ROW_METADATA_KEYS,
    };

    const DETAIL_ONLY_ROW_KEYS: &[&str] = &[
        "harnessFeatures",
        "effortLevels",
        "contextReferences",
        "fileBlocks",
        "stats",
    ];
    const DETAIL_ONLY_METADATA_KEYS: &[&str] = &[
        "pendingProposals",
        "proposalResolutions",
        "secretRequestResolutions",
    ];

    /// `agent_get` serves the FULL `agent.get` detail row: every detail-only
    /// field populated and every render-preview string far over
    /// [`AGENT_LIST_PREVIEW_BUDGET_BYTES`] — what the seq-0 `agent.list`
    /// snapshot would have stripped and capped.
    struct DetailAgentApi;

    fn detail_row() -> AgentLite {
        // Sized from the row budget so the unprojected row stays over it
        // whatever the budget is; the projection caps these to the preview
        // budget.
        let big = "x".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES.max(AGENT_LIST_ROW_BUDGET_BYTES / 2));
        let metadata = json!({
            "isBackground": true,
            "specialist": "implementor",
            "createdByAgentId": "agent-parent",
            "taskNoteId": "n-1",
            "completionReport": big,
            "completionReportTimestamp": "t1",
            "attentionRequestKind": "discussion",
            "attentionRequestReason": big,
            "attentionRequestTimestamp": "t1",
            "delegationDepth": 2,
            "sandboxId": "sbx-1",
            "sandboxPath": "/home/u/.sandboxes/sbx-1",
            "sandboxBranch": "sandbox/sbx-1",
            "dismissedQuestionsMessageId": "msg-q",
            "pendingQuestionsMessageId": "msg-p",
            "pendingProposals": [{ "proposalId": "prop-1", "messageId": "msg-1" }],
            "proposalResolutions": { "prop-0": "applied" },
            "secretRequestResolutions": { "sec-0": "declined" },
            "lastSeenMessageId": "msg-seen",
            "isInitialAgent": true,
            "sponsorAgentId": "agent-sponsor",
            "chiefPromptVersion": u32::MAX,
        });
        serde_json::from_value(json!({
            "id": "agent-1",
            "workspaceId": "w",
            "parentAgentId": "agent-parent",
            "backendSessionId": "agent-backend",
            "acpSessionId": "acp-1",
            "name": "Worker",
            "nameExplicitlySet": true,
            "model": "claude-sonnet-4-5",
            "reasoningEffort": "medium",
            "effortLevels": ["low", "medium", "high"],
            "provider": "auggie",
            "status": "active",
            "isActive": true,
            "waitingForAgentIds": ["agent-child"],
            "waitingOnHooks": [{ "hookId": "h-1", "name": "Wait for CI" }],
            "waitingOnPrMonitors": [{ "monitorId": "m-1", "prNumber": 1 }],
            "lastStreamActivityAt": "t1",
            "contextUsage": { "used": 1, "size": 2, "updatedAt": "t1" },
            "stats": { "creditsUsed": 1.5, "messageCount": 3, "toolCount": 2 },
            "createdAt": "t0",
            "updatedAt": "t1",
            "lastActivity": "t1",
            "messageCount": 3,
            "lastAgentResponse": big,
            "lastUserMessage": big,
            "lastMessageRole": "assistant",
            "lastMessageId": "msg-1",
            "lastToolUse": { "name": "str-replace-editor", "input": { "old_str_1": big } },
            "digest": big,
            "contextReferences": [{ "type": "file", "path": "src/lib.rs" }],
            "fileBlocks": [{ "type": "file", "path": "docs/a.md", "size": 1200 }],
            "stopReason": "end_turn",
            "stopReasonTimestamp": "t1",
            "pendingDeleteAt": "t9",
            "retiredAt": "t9",
            "notificationsMuted": true,
            "harnessVersion": "1",
            "harnessFeatures": { "hooks": true },
            "metadata": metadata,
        }))
        .expect("agent.get detail row deserializes")
    }

    impl WorkspaceApi for DetailAgentApi {
        fn agent_get(
            &self,
            _agent_id: AgentId,
            _workspace_id: Option<WorkspaceId>,
        ) -> BoxFuture<'_, Result<AgentLite>> {
            Box::pin(async { Ok(detail_row()) })
        }
    }

    fn agent_event(event_type: &str) -> Event {
        Event {
            id: "evt-1".into(),
            event_type: event_type.to_string(),
            timestamp: now_iso(),
            workspace_id: WorkspaceId::from("w"),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            actor: EventActor {
                actor_type: ActorType::System,
                ..Default::default()
            },
            data: json!({ "agentId": "agent-1" }),
        }
    }

    #[tokio::test]
    async fn delta_rows_satisfy_the_agent_list_allowlist_and_row_budget() {
        // The `agent` channel re-reads via `agent.get` (full detail row); the
        // pushed `added` / `updated` row must nonetheless be the `agent.list`
        // projection (`strip_detail_only_fields` + `cap_list_previews`): the
        // same key allowlist goldens and row budget the seq-0 snapshot rows
        // satisfy, so a delta never re-hydrates what the snapshot stripped.
        let sanity = serde_json::to_value(detail_row()).unwrap();
        assert!(
            serialized_key_bytes(&sanity).0 > AGENT_LIST_ROW_BUDGET_BYTES,
            "fixture must be over budget before projection"
        );
        for (event_type, key) in [
            (AGENT_CREATED, "added"),
            (AGENT_RESTORED, "added"),
            (AGENT_STATUS_CHANGED, "updated"),
            (AGENT_UPDATED, "updated"),
            (AGENT_COMPLETED, "updated"),
        ] {
            let d = agent_delta(&DetailAgentApi, &agent_event(event_type))
                .await
                .expect("delta");
            let row = &d[key][0];
            let obj = row.as_object().expect("row object");
            let meta = row["metadata"].as_object().expect("metadata object");
            for detail in DETAIL_ONLY_ROW_KEYS {
                assert!(
                    !obj.contains_key(*detail),
                    "{event_type}: delta row carries detail-only `{detail}`: {row}"
                );
            }
            for detail in DETAIL_ONLY_METADATA_KEYS {
                assert!(
                    !meta.contains_key(*detail),
                    "{event_type}: delta metadata carries detail-only `{detail}`: {row}"
                );
            }
            for (label, object, allow) in [
                ("row", obj, AGENT_LIST_ROW_KEYS),
                ("metadata", meta, AGENT_LIST_ROW_METADATA_KEYS),
            ] {
                let unlisted: Vec<&str> = object
                    .keys()
                    .map(String::as_str)
                    .filter(|k| !allow.contains(k))
                    .collect();
                assert!(
                    unlisted.is_empty(),
                    "{event_type}: agent delta {label} carries keys outside the agent.list \
                     allowlist golden: {unlisted:?}: {row}"
                );
            }
            for (label, s) in [
                ("lastAgentResponse", &row["lastAgentResponse"]),
                ("lastUserMessage", &row["lastUserMessage"]),
                ("digest", &row["digest"]),
                (
                    "metadata.completionReport",
                    &row["metadata"]["completionReport"],
                ),
                (
                    "metadata.attentionRequestReason",
                    &row["metadata"]["attentionRequestReason"],
                ),
            ] {
                assert_eq!(
                    s.as_str().map(str::len),
                    Some(AGENT_LIST_PREVIEW_BUDGET_BYTES),
                    "{event_type}: `{label}` must be capped like an agent.list row"
                );
            }
            assert_eq!(row["lastToolUse"]["inputTruncated"], json!(true));
            let (total, per_key) = serialized_key_bytes(row);
            assert!(
                total <= AGENT_LIST_ROW_BUDGET_BYTES,
                "{event_type}: agent delta row is {total} B, over AGENT_LIST_ROW_BUDGET_BYTES \
                 ({AGENT_LIST_ROW_BUDGET_BYTES} B) — the delta must apply the same list \
                 projection as agent.list.\n{}",
                format_key_bytes_table(total, &per_key)
            );
        }
    }

    /// `agent_get` for one agent whose remote placement is `isolation`
    /// (`None`: a local agent, no placement fields at all).
    struct PlacedAgentApi {
        isolation: Option<&'static str>,
    }

    impl WorkspaceApi for PlacedAgentApi {
        fn agent_get(
            &self,
            _agent_id: AgentId,
            _workspace_id: Option<WorkspaceId>,
        ) -> BoxFuture<'_, Result<AgentLite>> {
            let mut row = json!({
                "id": "agent-1",
                "workspaceId": "w",
                "name": "Worker",
                "status": "active",
                "createdAt": "t0",
                "updatedAt": "t1",
                "messageCount": 0,
                "metadata": { "isBackground": false },
            });
            if let Some(isolation) = self.isolation {
                let placed = json!({
                    "nodeId": "node-1",
                    "leaseId": "lease-1",
                    "nodeName": "Mac mini",
                    "placement": { "target": "remote", "os": "macos", "nodeId": "node-1" },
                    "effectiveIsolation": isolation,
                    "placementError": { "code": "node-capacity", "detail": "full" },
                });
                row.as_object_mut()
                    .unwrap()
                    .extend(placed.as_object().unwrap().clone());
            }
            Box::pin(async move { Ok(serde_json::from_value(row).expect("placed row")) })
        }
    }

    /// Remote agents showed "Provisioning" on their list row until opened
    /// (cloudlands-fe v2.268.0): the list delta stripped the placement
    /// fields, so the `pending` → `isolated` change never reached the list.
    /// The delta row now carries them (all but the detail-only `leaseId`),
    /// and a local agent's row carries none.
    #[tokio::test]
    async fn delta_rows_carry_the_remote_placement_and_its_isolation_change() {
        for isolation in ["pending", "isolated"] {
            let api = PlacedAgentApi {
                isolation: Some(isolation),
            };
            let d = agent_delta(&api, &agent_event(AGENT_UPDATED))
                .await
                .expect("delta");
            let row = &d["updated"][0];
            assert_eq!(row["effectiveIsolation"], json!(isolation), "{row}");
            assert_eq!(row["nodeId"], json!("node-1"), "{row}");
            assert_eq!(row["nodeName"], json!("Mac mini"), "{row}");
            assert_eq!(
                row["placement"],
                json!({ "target": "remote", "os": "macos", "nodeId": "node-1" })
            );
            assert_eq!(row["placementError"]["code"], json!("node-capacity"));
            assert!(
                row.get("leaseId").is_none(),
                "leaseId is detail-only: {row}"
            );
        }

        let d = agent_delta(
            &PlacedAgentApi { isolation: None },
            &agent_event(AGENT_UPDATED),
        )
        .await
        .expect("delta");
        let row = d["updated"][0].as_object().expect("row object");
        for key in [
            "nodeId",
            "leaseId",
            "nodeName",
            "placement",
            "effectiveIsolation",
            "placementError",
        ] {
            assert!(!row.contains_key(key), "local agent row carries `{key}`");
        }
    }
}

// --- chat_snapshot bounded seq-0 read (monorepo#958 regression) ------------

mod chat_snapshot_bounded {
    use super::*;
    use intent_core::{BoxFuture, Result, WorkspaceApi};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Minimal `WorkspaceApi` standing in for the SQL-paginated
    /// `agent.getConversation` over a large (120-message) transcript: it
    /// serves the bounded newest page (`truncated: true` + a `nextToken`)
    /// and counts calls. The bounded-snapshot contract (monorepo#958) is
    /// that `chat_snapshot` performs exactly ONE read — no token follow-up
    /// to re-hydrate older pages — and forwards the page verbatim.
    struct BoundedPageApi {
        calls: AtomicUsize,
        busy: bool,
    }

    impl BoundedPageApi {
        fn new(busy: bool) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                busy,
            }
        }
    }

    impl WorkspaceApi for BoundedPageApi {
        fn agent_get_conversation(
            &self,
            agent_id: AgentId,
            limit: Option<i64>,
            _workspace_id: Option<WorkspaceId>,
            page_token: Option<String>,
            _around_message_id: Option<String>,
            _around_index: Option<i64>,
            _projection: Option<intent_core::ConversationProjection>,
            _include_in_progress: bool,
        ) -> BoxFuture<'_, Result<Value>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            // The snapshot must ask for the newest page (no cursor) and must
            // not override the server-clamped bounded limit ([1,200]).
            assert!(page_token.is_none(), "snapshot must not walk older pages");
            assert!(
                limit.is_none_or(|l| (1..=200).contains(&l)),
                "snapshot limit must stay within the server clamp, got {limit:?}"
            );
            Box::pin(async move {
                Ok(json!({
                    "agentId": agent_id.as_str(),
                    "messages": [
                        { "id": "m-118", "role": "user", "seq": 118 },
                        { "id": "m-119", "role": "assistant", "seq": 119 },
                    ],
                    "truncated": true,
                    "totalMessages": 120,
                    "nextToken": "tok-older",
                    "turnInFlight": false,
                    "lastStreamActivityAt": Value::Null,
                }))
            })
        }

        fn agent_is_busy(&self, _agent_id: AgentId) -> bool {
            self.busy
        }

        fn agent_live_turn(&self, _agent_id: AgentId) -> Option<Value> {
            self.busy.then(|| {
                json!({
                    "messageId": "msg-live",
                    "contentBlocks": [
                        { "id": "msg-live:0", "type": "text", "text": "partial" }
                    ],
                })
            })
        }
    }

    #[tokio::test]
    async fn chat_snapshot_reads_exactly_one_bounded_page_for_large_transcript() {
        let api = BoundedPageApi::new(false);
        let snap = chat_snapshot(&api, &agent(), None, None, CHAT_SNAPSHOT_MESSAGE_LIMIT).await;
        assert_eq!(
            api.calls.load(Ordering::SeqCst),
            1,
            "seq-0 snapshot must issue exactly one bounded conversation read"
        );
        // The bounded page is forwarded verbatim: pagination fields intact,
        // no attempt to inline the older history.
        assert_eq!(snap["messages"].as_array().unwrap().len(), 2);
        assert_eq!(snap["truncated"], true);
        assert_eq!(snap["totalMessages"], 120);
        assert_eq!(snap["nextToken"], "tok-older");
        // No `sinceMessageId` → no `resumed` key at all (§7.1).
        assert!(
            snap.get("resumed").is_none(),
            "standard snapshot carries no resumed key: {snap}"
        );
        // Activity flags are overlaid (all-false via the trait default here).
        assert_eq!(snap["isResponding"], false);
        assert_eq!(snap["waitingForAgentIds"], json!([]));
    }

    #[tokio::test]
    async fn chat_snapshot_merges_live_turn_on_truncated_page() {
        let api = BoundedPageApi::new(true);
        let snap = chat_snapshot(&api, &agent(), None, None, CHAT_SNAPSHOT_MESSAGE_LIMIT).await;
        assert_eq!(api.calls.load(Ordering::SeqCst), 1);
        // The in-flight message is appended after the bounded page with the
        // next monotonic seq (CS-0 D5) — truncation does not disable the merge.
        let messages = snap["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 3);
        assert_eq!(messages[2]["id"], "msg-live");
        assert_eq!(messages[2]["seq"], 120);
        assert_eq!(messages[2]["isStreaming"], true);
        assert_eq!(snap["totalMessages"], 121);
        assert_eq!(snap["truncated"], true);
        assert_eq!(snap["nextToken"], "tok-older");
    }

    #[tokio::test]
    async fn chat_snapshot_resume_serves_only_messages_after_since_id() {
        let api = BoundedPageApi::new(false);
        let snap = chat_snapshot(
            &api,
            &agent(),
            Some("m-118"),
            None,
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        )
        .await;
        // Resume is a post-filter, never a second fetch.
        assert_eq!(api.calls.load(Ordering::SeqCst), 1);
        let messages = snap["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1, "only rows after m-118: {snap}");
        assert_eq!(messages[0]["id"], "m-119");
        assert_eq!(snap["resumed"], true);
        // No gap toward older history: the client already holds it.
        assert_eq!(snap["truncated"], false);
        assert_eq!(snap["nextToken"], Value::Null);
        // totalMessages stays the transcript-wide count.
        assert_eq!(snap["totalMessages"], 120);
    }

    #[tokio::test]
    async fn chat_snapshot_resume_at_newest_id_yields_empty_page() {
        let api = BoundedPageApi::new(false);
        let snap = chat_snapshot(
            &api,
            &agent(),
            Some("m-119"),
            None,
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        )
        .await;
        assert_eq!(snap["messages"].as_array().unwrap().len(), 0);
        assert_eq!(snap["resumed"], true);
        assert_eq!(snap["truncated"], false);
        assert_eq!(snap["nextToken"], Value::Null);
    }

    #[tokio::test]
    async fn chat_snapshot_resume_unknown_id_falls_back_to_full_page() {
        let api = BoundedPageApi::new(false);
        let snap = chat_snapshot(
            &api,
            &agent(),
            Some("msg-nope"),
            None,
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        )
        .await;
        // Still exactly one bounded read — no lookup follow-up.
        assert_eq!(api.calls.load(Ordering::SeqCst), 1);
        // The standard page is served intact; `resumed: false` tells the
        // client to discard its cache and rehydrate.
        let messages = snap["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(snap["resumed"], false);
        assert_eq!(snap["truncated"], true);
        assert_eq!(snap["nextToken"], "tok-older");
        assert_eq!(snap["totalMessages"], 120);
    }

    #[tokio::test]
    async fn chat_snapshot_resume_keeps_live_turn_merge() {
        let api = BoundedPageApi::new(true);
        let snap = chat_snapshot(
            &api,
            &agent(),
            Some("m-119"),
            None,
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        )
        .await;
        // The filter trims the persisted page to empty, then the in-flight
        // message is merged AFTER the filter, so it is never trimmed away.
        let messages = snap["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["id"], "msg-live");
        assert_eq!(messages[0]["isStreaming"], true);
        assert_eq!(snap["resumed"], true);
    }

    /// Exercise the existing snapshot entry points against the SAME page-window
    /// helper as the conversation service. Unlike `BoundedPageApi`'s fixed two
    /// rows, this fixture observes the requested limit (including its default).
    struct TranscriptPageApi {
        rows: Vec<Value>,
        limits: std::sync::Mutex<Vec<Option<i64>>>,
        live: BoundedPageApi,
    }

    impl TranscriptPageApi {
        fn new(busy: bool) -> Self {
            Self {
                rows: (0..120)
                    .map(|seq| {
                        json!({
                            "id": format!("m-{seq}"), "role": "assistant", "seq": seq,
                            "contentBlocks": [{ "type": "text", "text": format!("message {seq}") }],
                        })
                    })
                    .collect(),
                limits: std::sync::Mutex::new(Vec::new()),
                live: BoundedPageApi::new(busy),
            }
        }
    }

    impl WorkspaceApi for TranscriptPageApi {
        fn agent_get_conversation(
            &self,
            agent_id: AgentId,
            limit: Option<i64>,
            _workspace_id: Option<WorkspaceId>,
            page_token: Option<String>,
            around_message_id: Option<String>,
            around_index: Option<i64>,
            _projection: Option<intent_core::ConversationProjection>,
            _include_in_progress: bool,
        ) -> BoxFuture<'_, Result<Value>> {
            self.limits.lock().unwrap().push(limit);
            assert!(page_token.is_none(), "snapshot must not walk older pages");
            assert!(around_message_id.is_none() && around_index.is_none());
            let window = intent_services::pagination::page_window(self.rows.len(), limit, None);
            Box::pin(async move {
                Ok(json!({
                    "agentId": agent_id.as_str(),
                    "messages": self.rows[window.start..window.end],
                    "totalMessages": self.rows.len(),
                    "truncated": window.start > 0,
                    "nextToken": window.next_token,
                }))
            })
        }

        fn agent_is_busy(&self, agent_id: AgentId) -> bool {
            self.live.agent_is_busy(agent_id)
        }

        fn agent_live_turn(&self, agent_id: AgentId) -> Option<Value> {
            self.live.agent_live_turn(agent_id)
        }
    }

    fn assert_twenty_message_snapshot(api: &TranscriptPageApi, snapshot: &Value, busy: bool) {
        let messages = snapshot["messages"].as_array().unwrap();
        eprintln!(
            "snapshot rows={} bytes={} requested_limits={:?}",
            messages.len(),
            serde_json::to_vec(snapshot).unwrap().len(),
            api.limits.lock().unwrap()
        );
        assert_eq!(messages.len(), 20, "newest page includes any live-turn row");
        assert_eq!(messages[0]["id"], if busy { "m-101" } else { "m-100" });
        assert_eq!(messages[19]["id"], if busy { "msg-live" } else { "m-119" });
        assert_eq!(snapshot["truncated"], true);
        assert!(snapshot["nextToken"].is_string());
        let limits = api.limits.lock().unwrap();
        assert_eq!(limits.len(), 1, "one bounded read, no history walk");
        assert_eq!(limits[0], Some(20));
        // The next backward page includes every row evicted by the live overlay.
        let older =
            intent_services::pagination::page_window(120, Some(20), snapshot["nextToken"].as_str());
        assert_eq!(older.end, if busy { 101 } else { 100 });
    }

    #[tokio::test]
    async fn twenty_message_initial_snapshot_uses_the_newest_page() {
        let api = TranscriptPageApi::new(false);
        let snapshot = chat_snapshot(
            &api,
            &agent(),
            None,
            Some(ConversationProjection::Slim),
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        )
        .await;
        assert_twenty_message_snapshot(&api, &snapshot, false);
        assert!(snapshot.get("resumed").is_none());
    }

    #[tokio::test]
    async fn twenty_message_stale_resume_resets_to_the_newest_page() {
        let api = TranscriptPageApi::new(false);
        let snapshot = chat_snapshot(
            &api,
            &agent(),
            Some("m-80"),
            None,
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        )
        .await;
        assert_eq!(
            snapshot["resumed"], false,
            "anchor outside newest twenty must reset"
        );
        assert_twenty_message_snapshot(&api, &snapshot, false);
    }

    #[tokio::test]
    async fn twenty_message_snapshot_includes_live_turn_within_the_budget() {
        let api = TranscriptPageApi::new(true);
        let snapshot = chat_snapshot(
            &api,
            &agent(),
            None,
            Some(ConversationProjection::Slim),
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        )
        .await;
        assert_twenty_message_snapshot(&api, &snapshot, true);
        assert_eq!(snapshot["messages"][19]["isStreaming"], true);
        assert_eq!(snapshot["totalMessages"], 121);
    }

    #[tokio::test]
    async fn twenty_message_recovery_snapshot_uses_the_same_budget() {
        let api = TranscriptPageApi::new(true);
        let snapshot = chat_recovery_snapshot(
            &api,
            &agent(),
            Some(ConversationProjection::Slim),
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        )
        .await
        .unwrap();
        assert_twenty_message_snapshot(&api, &snapshot, true);
    }

    #[tokio::test]
    async fn twenty_message_recent_resume_keeps_suffix_and_live_turn() {
        let api = TranscriptPageApi::new(true);
        let snapshot = chat_snapshot(
            &api,
            &agent(),
            Some("m-105"),
            None,
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        )
        .await;
        let ids: Vec<_> = snapshot["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect();
        let mut expected: Vec<_> = (106..120).map(|seq| format!("m-{seq}")).collect();
        expected.push("msg-live".into());
        assert_eq!(ids, expected);
        assert_eq!(snapshot["resumed"], true);
        assert_eq!(snapshot["nextToken"], Value::Null);
        assert_eq!(api.limits.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn configured_snapshot_limits_bound_initial_and_recovery_with_live_cursor() {
        for limit in [1, 5, 20, 50, 200] {
            for busy in [false, true] {
                for recovery in [false, true] {
                    let api = TranscriptPageApi::new(busy);
                    let snapshot = if recovery {
                        chat_recovery_snapshot(
                            &api,
                            &agent(),
                            Some(ConversationProjection::Slim),
                            limit,
                        )
                        .await
                        .unwrap()
                    } else {
                        chat_snapshot(
                            &api,
                            &agent(),
                            None,
                            Some(ConversationProjection::Slim),
                            limit,
                        )
                        .await
                    };
                    let total = 120 + usize::from(busy);
                    let count = limit.min(total);
                    let rows = snapshot["messages"].as_array().unwrap();
                    assert_eq!(rows.len(), count);
                    assert_eq!(rows[0]["seq"], total - count);
                    assert_eq!(
                        rows.last().unwrap()["id"],
                        if busy { "msg-live" } else { "m-119" }
                    );
                    assert_eq!(snapshot["totalMessages"], total);
                    assert_eq!(snapshot["truncated"], count < total);
                    if count < total {
                        let older = intent_services::pagination::page_window(
                            120,
                            Some(50),
                            snapshot["nextToken"].as_str(),
                        );
                        assert_eq!(older.end, total - count, "cursor includes all evicted rows");
                    } else {
                        assert!(snapshot["nextToken"].is_null());
                    }
                    assert_eq!(
                        *api.limits.lock().unwrap(),
                        vec![Some(i64::try_from(limit).unwrap())],
                        "one bounded read"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn configured_snapshot_limit_resumes_inside_the_larger_window() {
        for (since, count, resumed) in [("m-80", 40, true), ("m-60", 50, false)] {
            let api = TranscriptPageApi::new(true);
            let snapshot = chat_snapshot(
                &api,
                &agent(),
                Some(since),
                Some(ConversationProjection::Slim),
                50,
            )
            .await;
            let rows = snapshot["messages"].as_array().unwrap();
            assert_eq!(rows.len(), count);
            assert_eq!(rows[0]["seq"], 121 - count);
            assert_eq!(rows.last().unwrap()["id"], "msg-live");
            assert_eq!(snapshot["resumed"], resumed);
            assert_eq!(snapshot["nextToken"].is_null(), resumed);
            assert_eq!(*api.limits.lock().unwrap(), vec![Some(50)]);
        }
    }

    #[tokio::test]
    async fn configured_snapshot_limit_serves_short_or_empty_transcripts() {
        for len in [0, 3] {
            let mut api = TranscriptPageApi::new(false);
            api.rows.truncate(len);
            let snapshot =
                chat_snapshot(&api, &agent(), None, Some(ConversationProjection::Slim), 50).await;
            assert_eq!(snapshot["messages"].as_array().unwrap().len(), len);
            assert_eq!(snapshot["totalMessages"], len);
            assert_eq!(snapshot["truncated"], false);
            assert!(snapshot["nextToken"].is_null());
            assert_eq!(*api.limits.lock().unwrap(), vec![Some(50)]);
        }
    }

    /// A `WorkspaceApi` that records the `projection` each conversation read
    /// was asked for — the snapshot paths must forward the subscription's
    /// projection so slim subscribers never receive a full-fidelity page.
    struct ProjectionRecordingApi {
        seen: std::sync::Mutex<Vec<Option<intent_core::ConversationProjection>>>,
    }

    impl ProjectionRecordingApi {
        fn new() -> Self {
            Self {
                seen: std::sync::Mutex::new(Vec::new()),
            }
        }
    }

    impl WorkspaceApi for ProjectionRecordingApi {
        fn agent_get_conversation(
            &self,
            agent_id: AgentId,
            _limit: Option<i64>,
            _workspace_id: Option<WorkspaceId>,
            _page_token: Option<String>,
            _around_message_id: Option<String>,
            _around_index: Option<i64>,
            projection: Option<intent_core::ConversationProjection>,
            _include_in_progress: bool,
        ) -> BoxFuture<'_, Result<Value>> {
            self.seen.lock().unwrap().push(projection);
            Box::pin(async move {
                Ok(json!({
                    "agentId": agent_id.as_str(),
                    "messages": [],
                    "truncated": false,
                    "totalMessages": 0,
                    "nextToken": Value::Null,
                }))
            })
        }
    }

    /// Both the seq-0 snapshot and the lag-recovery snapshot forward the
    /// subscription's projection to the conversation read (and absent stays
    /// absent — back-compat).
    #[tokio::test]
    async fn snapshots_forward_subscription_projection() {
        use intent_core::ConversationProjection;
        let api = ProjectionRecordingApi::new();
        chat_snapshot(
            &api,
            &agent(),
            None,
            Some(ConversationProjection::Slim),
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        )
        .await;
        chat_snapshot(&api, &agent(), None, None, CHAT_SNAPSHOT_MESSAGE_LIMIT).await;
        chat_recovery_snapshot(
            &api,
            &agent(),
            Some(ConversationProjection::Slim),
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        )
        .await;
        assert_eq!(
            *api.seen.lock().unwrap(),
            vec![
                Some(ConversationProjection::Slim),
                None,
                Some(ConversationProjection::Slim)
            ],
        );
    }
}

// --- ChatDeltaState — agent:message user-row deltas ------------------------

mod chat_message_delta {
    use super::*;
    use intent_core::events::AGENT_MESSAGE;
    use intent_core::{BoxFuture, Result, WorkspaceApi};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Minimal `WorkspaceApi` serving a pre-canned `agent.getConversation`
    /// page, counting reads and recording each read's `projection`, standing
    /// in for the persisted transcript the `agent:message` re-read path
    /// consults.
    struct ConvApi {
        calls: AtomicUsize,
        conversation: Value,
        projections: std::sync::Mutex<Vec<Option<intent_core::ConversationProjection>>>,
    }

    impl ConvApi {
        fn new(conversation: Value) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                conversation,
                projections: std::sync::Mutex::new(Vec::new()),
            }
        }
    }

    impl WorkspaceApi for ConvApi {
        fn agent_get_conversation(
            &self,
            _agent_id: AgentId,
            _limit: Option<i64>,
            _workspace_id: Option<WorkspaceId>,
            _page_token: Option<String>,
            _around_message_id: Option<String>,
            _around_index: Option<i64>,
            projection: Option<intent_core::ConversationProjection>,
            _include_in_progress: bool,
        ) -> BoxFuture<'_, Result<Value>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.projections.lock().unwrap().push(projection);
            let conv = self.conversation.clone();
            Box::pin(async move { Ok(conv) })
        }
    }

    /// An `agent:message` bus event as `publish_agent_mutation_event` emits it
    /// (payload from `agent_message_event_payload`; `session_id == agentId`).
    fn message_event(agent_id: &str, message_id: &str, role: &str) -> Event {
        Event {
            id: "evt-3".into(),
            event_type: AGENT_MESSAGE.to_string(),
            timestamp: now_iso(),
            workspace_id: WorkspaceId::from("w"),
            session_id: Some(agent_id.to_string()),
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            actor: EventActor {
                actor_type: ActorType::System,
                ..Default::default()
            },
            data: json!({
                "agentId": agent_id,
                "messageId": message_id,
                "role": role,
            }),
        }
    }

    fn user_row_conversation() -> Value {
        json!({
            "agentId": "agent-1",
            "messages": [
                {
                    "id": "user-msg-1",
                    "role": "user",
                    "seq": 4,
                    "timestamp": "2026-07-30T00:00:00Z",
                    "contentBlocks": [
                        { "type": "text", "text": "queued message one" },
                        { "type": "image", "data": "abc", "mimeType": "image/png" }
                    ]
                }
            ],
            "truncated": false,
            "totalMessages": 5,
            "nextToken": Value::Null,
        })
    }

    #[tokio::test]
    async fn user_row_message_emits_added_entities_with_real_role() {
        let api = ConvApi::new(user_row_conversation());
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        let d = s
            .delta(&api, &message_event("agent-1", "user-msg-1", "user"))
            .await
            .expect("user-row agent:message must map to a delta");
        assert_eq!(api.calls.load(Ordering::SeqCst), 1, "one bounded re-read");
        let added = d["added"].as_array().unwrap();
        assert_eq!(added.len(), 2, "one entity per persisted block: {d}");
        for e in added {
            assert_eq!(e["agentId"], "agent-1");
            assert_eq!(e["messageId"], "user-msg-1");
            assert_eq!(e["role"], "user", "entity carries the row's REAL role");
            assert_eq!(e["messageSeq"], 4);
            assert_eq!(e["timestamp"], "2026-07-30T00:00:00Z");
            assert_eq!(e["streamingComplete"], true);
        }
        // Stable synthetic ids `{messageId}:{index}` stamped on blocks that
        // persisted without one, so re-delivery upserts by id.
        assert_eq!(added[0]["block"]["id"], "user-msg-1:0");
        assert_eq!(added[0]["block"]["text"], "queued message one");
        assert_eq!(added[1]["block"]["id"], "user-msg-1:1");
        assert!(d["updated"].as_array().unwrap().is_empty());
        assert!(d["removedIds"].as_array().unwrap().is_empty());
    }

    /// The two delta re-read paths — the `agent:message` user-row re-read and
    /// the terminal reconcile — forward the subscription's projection to
    /// `agent.getConversation`, so a slim subscriber's deltas are built from
    /// the SAME bounded page a fresh slim snapshot would serve (and absent
    /// stays absent — back-compat).
    #[tokio::test]
    async fn delta_re_reads_forward_subscription_projection() {
        use intent_core::ConversationProjection;
        let end_event = |agent_id: &str, message_id: &str| Event {
            id: "evt-end".into(),
            event_type: intent_core::events::AGENT_STREAM_END.to_string(),
            timestamp: now_iso(),
            workspace_id: WorkspaceId::from("w"),
            session_id: Some(agent_id.to_string()),
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            actor: EventActor {
                actor_type: ActorType::System,
                ..Default::default()
            },
            data: json!({ "agentId": agent_id, "messageId": message_id }),
        };

        let api = ConvApi::new(user_row_conversation());
        let mut slim = ChatDeltaState::new(
            &agent(),
            DeltaEncoding::Full,
            Some(ConversationProjection::Slim),
        );
        slim.delta(&api, &message_event("agent-1", "user-msg-1", "user"))
            .await
            .expect("user-row delta");
        slim.delta(&api, &end_event("agent-1", "user-msg-1")).await;
        let mut full = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        full.delta(&api, &message_event("agent-1", "user-msg-1", "user"))
            .await
            .expect("user-row delta");
        assert_eq!(
            *api.projections.lock().unwrap(),
            vec![
                Some(ConversationProjection::Slim),
                Some(ConversationProjection::Slim),
                None
            ],
            "message re-read, terminal reconcile, then default-subscription read"
        );
    }

    #[tokio::test]
    async fn user_row_message_entities_carry_row_metadata() {
        // A child→coordinator send persists the user row with
        // `metadata: { type: "agent_message", fromAgentId, fromAgentName }`
        // (sender attribution). The live delta entities must lift that row
        // metadata so subscribers render the sender chip with no refetch —
        // rows without metadata keep the pre-existing entity shape (additive).
        let metadata = json!({
            "type": "agent_message",
            "fromAgentId": "agent-child",
            "fromAgentName": "Child Agent",
        });
        let conv = json!({
            "agentId": "agent-1",
            "messages": [
                {
                    "id": "user-msg-1",
                    "role": "user",
                    "seq": 4,
                    "timestamp": "2026-07-30T00:00:00Z",
                    "metadata": metadata,
                    "contentBlocks": [ { "type": "text", "text": "child report" } ]
                }
            ],
            "truncated": false,
            "totalMessages": 5,
            "nextToken": Value::Null,
        });
        let api = ConvApi::new(conv);
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        let d = s
            .delta(&api, &message_event("agent-1", "user-msg-1", "user"))
            .await
            .expect("user-row agent:message must map to a delta");
        let added = d["added"].as_array().unwrap();
        assert_eq!(added.len(), 1);
        assert_eq!(
            added[0]["metadata"], metadata,
            "entity must carry the persisted row metadata: {d}"
        );
    }

    #[tokio::test]
    async fn user_row_message_without_metadata_omits_the_field() {
        let api = ConvApi::new(user_row_conversation());
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        let d = s
            .delta(&api, &message_event("agent-1", "user-msg-1", "user"))
            .await
            .expect("user-row agent:message must map to a delta");
        for e in d["added"].as_array().unwrap() {
            assert!(
                e.get("metadata").is_none(),
                "rows without metadata keep the lean entity shape: {e}"
            );
        }
    }

    #[tokio::test]
    async fn user_row_message_entities_carry_app_message_id() {
        // monorepo#1157: a user row persisted with a client-minted
        // `userAppMessageId` serves it top-level as `appMessageId` on the
        // re-read; the live delta entities must lift it so subscribers can
        // dedup optimistic user rows by id on the delta path — every entity
        // of the row carries it.
        let conv = json!({
            "agentId": "agent-1",
            "messages": [
                {
                    "id": "user-msg-1",
                    "role": "user",
                    "seq": 4,
                    "timestamp": "2026-07-30T00:00:00Z",
                    "appMessageId": "app-msg-1",
                    "contentBlocks": [
                        { "type": "text", "text": "optimistic send" },
                        { "type": "image", "data": "abc", "mimeType": "image/png" }
                    ]
                }
            ],
            "truncated": false,
            "totalMessages": 5,
            "nextToken": Value::Null,
        });
        let api = ConvApi::new(conv);
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        let d = s
            .delta(&api, &message_event("agent-1", "user-msg-1", "user"))
            .await
            .expect("user-row agent:message must map to a delta");
        let added = d["added"].as_array().unwrap();
        assert_eq!(added.len(), 2);
        for e in added {
            assert_eq!(
                e["appMessageId"], "app-msg-1",
                "entity must carry the row's appMessageId: {d}"
            );
        }
    }

    #[tokio::test]
    async fn user_row_message_without_app_message_id_omits_the_field() {
        // Rows without a client id keep the lean entity shape — the field is
        // omitted entirely, never serialized as null.
        let api = ConvApi::new(user_row_conversation());
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        let d = s
            .delta(&api, &message_event("agent-1", "user-msg-1", "user"))
            .await
            .expect("user-row agent:message must map to a delta");
        for e in d["added"].as_array().unwrap() {
            assert!(
                e.get("appMessageId").is_none(),
                "rows without a client id omit appMessageId: {e}"
            );
        }
    }

    #[tokio::test]
    async fn assistant_row_message_maps_to_none_without_re_read() {
        // Assistant rows are owned by the stream + terminal reconcile; an
        // `agent:message` echo for one must NOT emit (double-emission guard)
        // and must not even cost a conversation read.
        let api = ConvApi::new(user_row_conversation());
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        let d = s
            .delta(&api, &message_event("agent-1", "asst-msg-1", "assistant"))
            .await;
        assert!(d.is_none());
        assert_eq!(api.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn unknown_message_id_maps_to_none() {
        let api = ConvApi::new(user_row_conversation());
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        let d = s
            .delta(&api, &message_event("agent-1", "user-msg-GONE", "user"))
            .await;
        assert!(d.is_none(), "re-read miss must emit no frame");
    }

    #[tokio::test]
    async fn redelivery_upserts_known_blocks_as_updated() {
        let api = ConvApi::new(user_row_conversation());
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        let e = message_event("agent-1", "user-msg-1", "user");
        let first = s.delta(&api, &e).await.expect("first delivery");
        assert_eq!(first["added"].as_array().unwrap().len(), 2);
        let second = s.delta(&api, &e).await.expect("re-delivery");
        assert!(
            second["added"].as_array().unwrap().is_empty(),
            "known block ids re-route to updated: {second}"
        );
        assert_eq!(second["updated"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn mid_turn_user_row_does_not_corrupt_assistant_accumulation() {
        // In-flight assistant text is accumulating when an interrupt-priority
        // user row lands. The user-row delta must not disturb the text
        // accumulator, and the terminal reconcile must NOT remove the user
        // blocks (they were never part of the assistant turn's emitted set).
        let conv = json!({
            "agentId": "agent-1",
            "messages": [
                {
                    "id": "user-msg-1",
                    "role": "user",
                    "seq": 4,
                    "timestamp": "2026-07-30T00:00:00Z",
                    "contentBlocks": [ { "type": "text", "text": "interrupt!" } ]
                },
                {
                    "id": "msg-1",
                    "role": "assistant",
                    "seq": 5,
                    "timestamp": "2026-07-30T00:00:01Z",
                    "contentBlocks": [
                        { "type": "text", "id": "msg-1:0", "text": "Hello, world" }
                    ]
                }
            ],
            "truncated": false,
            "totalMessages": 6,
            "nextToken": Value::Null,
        });
        let api = ConvApi::new(conv);
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        // Turn in flight: first assistant chunk accumulated.
        s.chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!("Hello")))
            .expect("chunk 1");
        // User row lands mid-turn.
        let d = s
            .delta(&api, &message_event("agent-1", "user-msg-1", "user"))
            .await
            .expect("user-row delta");
        assert_eq!(d["added"][0]["role"], "user");
        // The next chunk still carries the FULL accumulated assistant text.
        let d2 = s
            .chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!(", world")))
            .expect("chunk 2");
        assert_eq!(
            d2["updated"][0]["block"]["text"], "Hello, world",
            "user-row emission must not reset the text accumulator"
        );
        // Terminal reconcile: user block ids are NOT orphan-removed.
        let end = Event {
            event_type: intent_core::events::AGENT_STREAM_END.to_string(),
            ..message_event("agent-1", "msg-1", "assistant")
        };
        let terminal = s.delta(&api, &end).await.expect("terminal reconcile");
        assert_eq!(
            terminal["removedIds"],
            json!([]),
            "user-row block ids must never surface as orphans: {terminal}"
        );
        assert_eq!(terminal["updated"][0]["block"]["text"], "Hello, world");
        assert_eq!(terminal["updated"][0]["role"], "assistant");
    }

    /// A steer splits the running turn (PROTOCOL §5.5): the output so far is
    /// persisted as its own row right before the steered user row. The user
    /// row's echo closes the in-flight row in the same frame, so it settles
    /// above the steered row, and the next chunk opens the new row.
    #[tokio::test]
    async fn steered_user_row_closes_the_in_flight_assistant_row() {
        let api = ConvApi::new(json!({
            "agentId": "agent-1",
            "messages": [
                { "id": "user-1", "role": "user", "seq": 1,
                  "contentBlocks": [{ "id": "user-1:0", "type": "text", "text": "please HOLD" }] },
                { "id": "asst-a", "role": "assistant", "seq": 2, "timestamp": "2026-12-02T00:00:01Z",
                  "contentBlocks": [{ "id": "asst-a:0", "type": "text", "text": "before" }] },
                { "id": "steer-1", "role": "user", "seq": 3, "metadata": { "delivery": "steer" },
                  "contentBlocks": [{ "id": "steer-1:0", "type": "text", "text": "steer" }] }
            ],
            "truncated": false,
            "totalMessages": 3,
            "nextToken": Value::Null,
        }));
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        s.delta(
            &api,
            &chunk_event("asst-a", "asst-a:0", "text", &json!("before")),
        )
        .await
        .expect("live chunk");
        let d = s
            .delta(&api, &message_event("agent-1", "steer-1", "user"))
            .await
            .expect("steered row delta");
        let updated = d["updated"].as_array().unwrap();
        assert_eq!(updated.len(), 1, "{d}");
        assert_eq!(updated[0]["messageId"], "asst-a");
        assert_eq!(updated[0]["messageSeq"], 2);
        assert_eq!(updated[0]["streamingComplete"], true);
        let added = d["added"].as_array().unwrap();
        assert_eq!(added.len(), 1, "{d}");
        assert_eq!(added[0]["messageId"], "steer-1");
        assert_eq!(added[0]["metadata"]["delivery"], "steer");
        // The new row's first chunk is a fresh `added` block of its own row.
        let next = s
            .delta(
                &api,
                &chunk_event("asst-b", "asst-b:0", "text", &json!("after")),
            )
            .await
            .expect("next row chunk");
        assert_eq!(next["added"][0]["messageId"], "asst-b", "{next}");
        assert!(next["removedIds"].as_array().unwrap().is_empty(), "{next}");
    }

    /// When the steered row's echo is not seen first, the new row's first
    /// chunk closes the previous row; a block the persisted row lacks is
    /// removed.
    #[tokio::test]
    async fn chunk_of_a_new_row_closes_the_previous_row() {
        let api = ConvApi::new(json!({
            "agentId": "agent-1",
            "messages": [
                { "id": "asst-a", "role": "assistant", "seq": 2,
                  "contentBlocks": [{ "id": "asst-a:0", "type": "text", "text": "before" }] }
            ],
            "truncated": false,
            "totalMessages": 1,
            "nextToken": Value::Null,
        }));
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        s.delta(
            &api,
            &chunk_event("asst-a", "asst-a:0", "text", &json!("before")),
        )
        .await
        .expect("live chunk");
        s.delta(
            &api,
            &chunk_event("asst-a", "asst-a:1", "image", &json!({ "url": "moved" })),
        )
        .await
        .expect("live block that moved to the next row");
        let d = s
            .delta(
                &api,
                &chunk_event("asst-b", "asst-b:0", "text", &json!("after")),
            )
            .await
            .expect("closing frame plus the new chunk");
        assert_eq!(d["updated"][0]["messageId"], "asst-a", "{d}");
        assert_eq!(d["updated"][0]["streamingComplete"], true);
        assert_eq!(d["removedIds"], json!(["asst-a:1"]), "{d}");
        assert_eq!(d["added"][0]["messageId"], "asst-b", "{d}");
    }

    /// Regression: moving an open streaming text block across a steer split
    /// strips the moved block from the old row (`removedIds`), emits its
    /// already-streamed prefix on the new row at `textOffset: 0`, and appends
    /// later chunks seamlessly in both Full and Incremental encodings.
    #[tokio::test]
    async fn steer_moving_open_text_transfers_prefix_without_loss() {
        fn text_chunk(message_id: &str, block_id: &str, text: &str, offset: usize) -> Event {
            let mut ev = chunk_event(message_id, block_id, "text", &json!(text));
            ev.data["textOffset"] = json!(offset);
            ev
        }

        for encoding in [DeltaEncoding::Full, DeltaEncoding::Incremental] {
            let api = ConvApi::new(json!({
                "agentId": "agent-1",
                "messages": [
                    { "id": "asst-a", "role": "assistant", "seq": 2,
                      "contentBlocks": [{ "id": "asst-a:0", "type": "tool_use", "name": "Read" }] }
                ],
                "truncated": false,
                "totalMessages": 1,
                "nextToken": Value::Null,
            }));
            let mut s = ChatDeltaState::new(&agent(), encoding, None);
            let prefix = "1. **PR #404 (`LUL";
            let suffix = "-111`):** done";
            s.delta(&api, &text_chunk("asst-a", "asst-a:1", prefix, 0))
                .await
                .expect("open chunk on old row");

            // Moved-prefix delta on the new row closes `asst-a` (removing
            // `asst-a:1`) and opens `asst-b:0` with `prefix`.
            let moved = s
                .delta(&api, &text_chunk("asst-b", "asst-b:0", prefix, 0))
                .await
                .expect("moved prefix delta");
            assert_eq!(moved["removedIds"], json!(["asst-a:1"]), "{moved}");
            let moved_entity = moved["added"]
                .as_array()
                .expect("added array")
                .iter()
                .find(|e| e["messageId"] == "asst-b")
                .expect("moved block on asst-b");
            assert_eq!(moved_entity["block"]["id"], "asst-b:0", "{moved}");
            match encoding {
                DeltaEncoding::Full => {
                    assert_eq!(moved_entity["block"]["text"], prefix, "{moved}");
                }
                DeltaEncoding::Incremental => {
                    assert_eq!(moved_entity["block"]["textDelta"], prefix, "{moved}");
                }
            }

            // Remaining tokens append with zero overlap/loss.
            let tail = s
                .delta(
                    &api,
                    &text_chunk("asst-b", "asst-b:0", suffix, prefix.len()),
                )
                .await
                .expect("tail chunk");
            match encoding {
                DeltaEncoding::Full => {
                    assert_eq!(
                        tail["updated"][0]["block"]["text"],
                        format!("{prefix}{suffix}"),
                        "{tail}"
                    );
                }
                DeltaEncoding::Incremental => {
                    assert_eq!(tail["updated"][0]["block"]["textDelta"], suffix, "{tail}");
                }
            }
        }
    }

    /// Regression: in condensed Incremental mode, after `reset_turn` +
    /// `seed_from_condensed_items` settles a superseded row (steer moving open
    /// text to `asst-b`), the triggering moved-prefix event is deduplicated via
    /// `textOffset` and only subsequent chunks emit `textDelta`.
    #[test]
    fn condensed_reset_settlement_deduplicates_moved_open_text_prefix() {
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Incremental, None);
        let prefix = "1. **PR #404 (`LUL";
        let suffix = "-111`):** done";
        let mut old_ev = chunk_event("asst-a", "asst-a:0", "text", &json!(prefix));
        old_ev.data["textOffset"] = json!(0);
        assert!(s.live_delta(&old_ev).is_some());

        let mut moved_ev = chunk_event("asst-b", "asst-b:0", "text", &json!(prefix));
        moved_ev.data["textOffset"] = json!(0);
        assert!(s.is_superseded_message(&moved_ev));

        s.reset_turn();
        let items = json!([
            {
                "kind": "reply",
                "isStreaming": true,
                "messages": [{
                    "id": "asst-b",
                    "role": "assistant",
                    "contentBlocks": [{ "id": "asst-b:0", "type": "text", "text": prefix }]
                }]
            }
        ]);
        s.seed_from_condensed_items(&items, false);

        assert!(
            s.live_delta(&moved_ev).is_none(),
            "moved prefix already delivered by timeline_delta must not duplicate"
        );
        let mut tail_ev = chunk_event("asst-b", "asst-b:0", "text", &json!(suffix));
        tail_ev.data["textOffset"] = json!(prefix.len());
        assert!(!s.is_superseded_message(&tail_ev));
        let tail = s.live_delta(&tail_ev).expect("suffix delta");
        assert_eq!(tail["updated"][0]["block"]["textDelta"], suffix, "{tail}");
    }
}

// --- chat_snapshot — the interrupt-flush drop window (monorepo#2056) -------

mod chat_snapshot_interrupt_window {
    use super::*;
    use intent_core::{BoxFuture, Result, WorkspaceApi};

    /// The three states an interrupted turn passes through, in order, as
    /// `AgentManager::interrupt_inner` / `detach_with_redelivery` tear it down.
    /// The busy claim is held across ALL of them — it is released by `end_turn`
    /// only after the flush — so `agent_is_busy` is `true` throughout.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Phase {
        /// Mid-turn: the live-turn slot carries the partial content, nothing
        /// is persisted yet.
        Streaming,
        /// The window: `worker.abort()` dropped the `LiveTurnGuard` and
        /// `flush_partial_turn_on_interruption` has not yet written the
        /// interrupted assistant row. The teardown path pinned the slot before
        /// the abort (monorepo#2056), so it is still published here.
        PinnedRowNotYetPersisted,
        /// The flush landed: the interrupted row is in the conversation page
        /// and the flush cleared the slot (releasing the pin).
        Flushed,
    }

    /// Minimal `WorkspaceApi` that replays the teardown sequence above
    /// deterministically — no sleeps, no scheduler races: the test steps the
    /// phase by hand and takes a snapshot at each step.
    struct InterruptWindowApi {
        phase: std::sync::Mutex<Phase>,
    }

    impl InterruptWindowApi {
        fn new() -> Self {
            Self {
                phase: std::sync::Mutex::new(Phase::Streaming),
            }
        }

        fn set(&self, phase: Phase) {
            *self.phase.lock().unwrap() = phase;
        }

        fn phase(&self) -> Phase {
            *self.phase.lock().unwrap()
        }
    }

    impl WorkspaceApi for InterruptWindowApi {
        fn agent_get_conversation(
            &self,
            agent_id: AgentId,
            _limit: Option<i64>,
            _workspace_id: Option<WorkspaceId>,
            _page_token: Option<String>,
            _around_message_id: Option<String>,
            _around_index: Option<i64>,
            _projection: Option<intent_core::ConversationProjection>,
            _include_in_progress: bool,
        ) -> BoxFuture<'_, Result<Value>> {
            let flushed = self.phase() == Phase::Flushed;
            Box::pin(async move {
                let mut messages = vec![json!({
                    "id": "m-0",
                    "role": "user",
                    "seq": 0,
                    "contentBlocks": [{ "id": "m-0:0", "type": "text", "text": "Run the tests" }],
                })];
                if flushed {
                    messages.push(json!({
                        "id": "msg-live",
                        "role": "assistant",
                        "seq": 1,
                        "contentBlocks": [
                            { "id": "msg-live:0", "type": "text", "text": "I'll run " }
                        ],
                        "metadata": { "interrupted": true, "interruptReason": "user_stop" },
                    }));
                }
                let total = messages.len();
                Ok(json!({
                    "agentId": agent_id.as_str(),
                    "messages": messages,
                    "truncated": false,
                    "totalMessages": total,
                    "nextToken": Value::Null,
                }))
            })
        }

        /// Held across the whole teardown: `end_turn` runs only after the
        /// flush, so the busy gate never opens inside the window.
        fn agent_is_busy(&self, _agent_id: AgentId) -> bool {
            true
        }

        /// Published until the flush clears it: mid-turn by the streaming
        /// path, and across the abort→flush window by the teardown path's pin
        /// (`Services::pin_live_turn`, which makes the slot survive the
        /// `LiveTurnGuard` drop).
        fn agent_live_turn(&self, _agent_id: AgentId) -> Option<Value> {
            (self.phase() != Phase::Flushed).then(|| {
                json!({
                    "messageId": "msg-live",
                    "contentBlocks": [
                        { "id": "msg-live:0", "type": "text", "text": "I'll run " }
                    ],
                })
            })
        }
    }

    /// A genuinely orphaned slot: content is still published but no worker is
    /// in flight (the turn died with no flush behind it, and the busy claim is
    /// gone). Its content is real and is served — just never as "streaming".
    struct OrphanSlotApi {
        /// `false` for a turn that died before streaming anything.
        populated: bool,
    }

    impl WorkspaceApi for OrphanSlotApi {
        fn agent_get_conversation(
            &self,
            agent_id: AgentId,
            _limit: Option<i64>,
            _workspace_id: Option<WorkspaceId>,
            _page_token: Option<String>,
            _around_message_id: Option<String>,
            _around_index: Option<i64>,
            _projection: Option<intent_core::ConversationProjection>,
            _include_in_progress: bool,
        ) -> BoxFuture<'_, Result<Value>> {
            Box::pin(async move {
                Ok(json!({
                    "agentId": agent_id.as_str(),
                    "messages": [{
                        "id": "m-0",
                        "role": "user",
                        "seq": 0,
                        "contentBlocks": [{ "id": "m-0:0", "type": "text", "text": "Run the tests" }],
                    }],
                    "truncated": false,
                    "totalMessages": 1,
                    "nextToken": Value::Null,
                }))
            })
        }

        fn agent_is_busy(&self, _agent_id: AgentId) -> bool {
            false
        }

        fn agent_live_turn(&self, _agent_id: AgentId) -> Option<Value> {
            let blocks = if self.populated {
                json!([{ "id": "msg-orphan:0", "type": "text", "text": "I'll run " }])
            } else {
                json!([])
            };
            Some(json!({
                "messageId": "msg-orphan",
                "contentBlocks": blocks,
            }))
        }
    }

    /// The permanent variant of the same hole: `flush_partial_turn_on_interruption`
    /// hit a non-UNIQUE store error, so it warned and deliberately KEPT the slot
    /// as the only copy of the content — then `end_turn` released the busy claim.
    /// The conversation page never gains the row, and the slot never goes away
    /// on its own.
    struct FlushFailureApi {
        /// `true` once `end_turn` has released the busy claim (post-flush-failure).
        flush_failed: std::sync::atomic::AtomicBool,
    }

    impl WorkspaceApi for FlushFailureApi {
        /// The interrupted assistant row is NEVER written — the store rejected it.
        fn agent_get_conversation(
            &self,
            agent_id: AgentId,
            _limit: Option<i64>,
            _workspace_id: Option<WorkspaceId>,
            _page_token: Option<String>,
            _around_message_id: Option<String>,
            _around_index: Option<i64>,
            _projection: Option<intent_core::ConversationProjection>,
            _include_in_progress: bool,
        ) -> BoxFuture<'_, Result<Value>> {
            Box::pin(async move {
                Ok(json!({
                    "agentId": agent_id.as_str(),
                    "messages": [{
                        "id": "m-0",
                        "role": "user",
                        "seq": 0,
                        "contentBlocks": [{ "id": "m-0:0", "type": "text", "text": "Run the tests" }],
                    }],
                    "truncated": false,
                    "totalMessages": 1,
                    "nextToken": Value::Null,
                }))
            })
        }

        fn agent_is_busy(&self, _agent_id: AgentId) -> bool {
            !self.flush_failed.load(std::sync::atomic::Ordering::SeqCst)
        }

        /// Kept forever: on a store error the flush leaves the slot in place
        /// precisely because it is the only copy of the streamed content.
        fn agent_live_turn(&self, _agent_id: AgentId) -> Option<Value> {
            Some(json!({
                "messageId": "msg-live",
                "contentBlocks": [
                    { "id": "msg-live:0", "type": "text", "text": "I'll run " }
                ],
            }))
        }
    }

    /// Replays the exact interleaving from the #1161 review: a following turn
    /// claims `busy` in the instant BETWEEN the snapshot's two reads, while the
    /// slot still holds the PREVIOUS turn's flush-failure orphan (its worker
    /// replaces the slot only in `begin_live_turn`, many awaits later).
    ///
    /// The claim is modelled as a side effect of the SLOT read: whichever read
    /// `chat_snapshot` performs first, the claim lands immediately after it. So
    /// the order is what the assertion actually pins — read the slot first and
    /// the busy read that follows returns the new turn's claim, labelling the old
    /// turn's content `isStreaming: true`; read busy first and it cannot be
    /// influenced by the claim at all.
    struct ClaimsBusyBetweenReadsApi {
        busy: std::sync::atomic::AtomicBool,
    }

    impl WorkspaceApi for ClaimsBusyBetweenReadsApi {
        fn agent_get_conversation(
            &self,
            agent_id: AgentId,
            _limit: Option<i64>,
            _workspace_id: Option<WorkspaceId>,
            _page_token: Option<String>,
            _around_message_id: Option<String>,
            _around_index: Option<i64>,
            _projection: Option<intent_core::ConversationProjection>,
            _include_in_progress: bool,
        ) -> BoxFuture<'_, Result<Value>> {
            Box::pin(async move {
                Ok(json!({
                    "agentId": agent_id.as_str(),
                    "messages": [{
                        "id": "m-0",
                        "role": "user",
                        "seq": 0,
                        "contentBlocks": [{ "id": "m-0:0", "type": "text", "text": "Run the tests" }],
                    }],
                    "truncated": false,
                    "totalMessages": 1,
                    "nextToken": Value::Null,
                }))
            })
        }

        fn agent_is_busy(&self, _agent_id: AgentId) -> bool {
            self.busy.load(std::sync::atomic::Ordering::SeqCst)
        }

        /// Reading the slot lets the next turn win the claim right afterwards.
        fn agent_live_turn(&self, _agent_id: AgentId) -> Option<Value> {
            self.busy.store(true, std::sync::atomic::Ordering::SeqCst);
            Some(json!({
                "messageId": "msg-previous-turn",
                "contentBlocks": [
                    { "id": "msg-previous-turn:0", "type": "text", "text": "I'll run " }
                ],
            }))
        }
    }

    fn assistant_ids(snap: &Value) -> Vec<String> {
        snap["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["role"] == "assistant")
            .map(|m| m["id"].as_str().unwrap().to_string())
            .collect()
    }

    /// monorepo#2056 — a `chat.subscribe` landing anywhere in an interrupt
    /// teardown serves the partial turn, with no gap: mid-turn from the live
    /// slot, across the abort→flush window from the SAME slot (kept published
    /// by the teardown path's pin, since the interrupted row is not durable
    /// yet), and after the flush from the persisted row. Before the pin the
    /// middle snapshot carried no in-flight message at all, so a
    /// wholesale-rebuilding reconciler dropped the whole partial turn — and
    /// never healed, because a subscription that merged nothing learns no
    /// `messageId` to reconcile the terminal `agent:stream:end` against.
    ///
    /// Note which gate is load-bearing: `agent_is_busy` is `true` in all three
    /// phases (the busy slot is released by `end_turn` only AFTER the flush),
    /// so the hypothesized "busy cleared before the row persisted" ordering was
    /// never what opened the window — the live-turn slot vanishing before the
    /// row landed was.
    #[tokio::test]
    async fn chat_snapshot_keeps_the_partial_turn_across_the_abort_to_flush_window() {
        let api = InterruptWindowApi::new();

        // Phase 1 — mid-turn: the partial turn is served from the live slot.
        let mid = chat_snapshot(&api, &agent(), None, None, CHAT_SNAPSHOT_MESSAGE_LIMIT).await;
        assert_eq!(assistant_ids(&mid), vec!["msg-live".to_string()]);
        assert_eq!(mid["messages"][1]["isStreaming"], true);

        // Phase 2 — the window: the guard dropped on abort and the row is not
        // yet written, but the pinned slot is still published, so the snapshot
        // carries the same in-flight message.
        api.set(Phase::PinnedRowNotYetPersisted);
        let gap = chat_snapshot(&api, &agent(), None, None, CHAT_SNAPSHOT_MESSAGE_LIMIT).await;
        assert_eq!(
            assistant_ids(&gap),
            vec!["msg-live".to_string()],
            "monorepo#2056: the partial turn survives the abort→flush window: {gap}"
        );
        assert_eq!(
            gap["messages"][1]["contentBlocks"],
            json!([{ "id": "msg-live:0", "type": "text", "text": "I'll run " }]),
            "…with the streamed-so-far blocks intact: {gap}"
        );
        assert_eq!(
            gap["messages"][1]["isStreaming"], true,
            "…still flagged in-flight (the turn's busy claim is still held): {gap}"
        );
        assert_eq!(
            gap["totalMessages"], 2,
            "…and counted, so the client's seq stays contiguous: {gap}"
        );

        // Phase 3 — the flush landed: the row is durable and the flush cleared
        // the slot, so the content is served ONCE, as a persisted,
        // NON-streaming row.
        api.set(Phase::Flushed);
        let after = chat_snapshot(&api, &agent(), None, None, CHAT_SNAPSHOT_MESSAGE_LIMIT).await;
        assert_eq!(assistant_ids(&after), vec!["msg-live".to_string()]);
        assert_eq!(
            after["totalMessages"], 2,
            "the persisted row replaces the overlay rather than duplicating it: {after}"
        );
        assert!(
            after["messages"][1].get("isStreaming").is_none(),
            "the persisted interrupted row carries no streaming hint: {after}"
        );
    }

    /// monorepo#2104 — deliberately supersedes #1150's
    /// `chat_snapshot_never_merges_an_orphaned_slot_from_an_idle_agent`, which
    /// asserted an orphaned slot is not merged AT ALL. The objection it encoded
    /// was to labelling orphan content `isStreaming`, not to showing it: a
    /// crashed or failed-to-flush turn's partial output is real content the user
    /// watched arrive. So the merge now always happens and `agent_is_busy` only
    /// decides the flag — the invariant that survives, asserted below, is that an
    /// orphaned slot never claims to be streaming.
    #[tokio::test]
    async fn chat_snapshot_serves_an_orphaned_slot_as_a_non_streaming_message() {
        let snap = chat_snapshot(
            &OrphanSlotApi { populated: true },
            &agent(),
            None,
            None,
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        )
        .await;
        assert_eq!(
            assistant_ids(&snap),
            vec!["msg-orphan".to_string()],
            "an orphan slot's streamed content is real and must be served: {snap}"
        );
        assert_eq!(
            snap["messages"][1]["isStreaming"], false,
            "…but never as a phantom streaming message: {snap}"
        );
        assert_eq!(
            snap["messages"][1]["contentBlocks"],
            json!([{ "id": "msg-orphan:0", "type": "text", "text": "I'll run " }]),
            "…with the streamed-so-far blocks intact: {snap}"
        );
        assert_eq!(
            snap["totalMessages"], 2,
            "…and counted, so the client's seq stays contiguous: {snap}"
        );
    }

    /// The other half of that invariant: an orphaned slot with nothing streamed
    /// adds no blank assistant row (there is no content to rescue, and an empty
    /// bubble is strictly worse than nothing).
    #[tokio::test]
    async fn chat_snapshot_skips_an_empty_orphaned_slot() {
        let snap = chat_snapshot(
            &OrphanSlotApi { populated: false },
            &agent(),
            None,
            None,
            CHAT_SNAPSHOT_MESSAGE_LIMIT,
        )
        .await;
        assert!(
            assistant_ids(&snap).is_empty(),
            "an empty orphan slot must not surface at all: {snap}"
        );
        assert_eq!(snap["totalMessages"], 1, "…and does not inflate the count");
    }

    /// #1161 review, medium: the busy read must come BEFORE the slot read.
    ///
    /// Both reads take their own lock, so a following turn can claim `busy`
    /// between them. In the reversed order the snapshot would pair the previous
    /// turn's orphaned content with the new turn's claim and serve it as
    /// `isStreaming: true` — exactly the phantom-streaming state the merge rule
    /// promises to prevent, and the one case where showing orphan content could
    /// be worse than hiding it. Reading busy first makes that pairing
    /// unrepresentable, and `try_begin` clears a stale slot under the busy lock
    /// before publishing the claim, so `busy == true` implies the stale slot is
    /// already gone.
    #[tokio::test]
    async fn chat_snapshot_reads_busy_before_the_slot_so_a_new_claim_cannot_gild_stale_content() {
        let api = ClaimsBusyBetweenReadsApi {
            busy: std::sync::atomic::AtomicBool::new(false),
        };

        let snap = chat_snapshot(&api, &agent(), None, None, CHAT_SNAPSHOT_MESSAGE_LIMIT).await;

        assert_eq!(
            assistant_ids(&snap),
            vec!["msg-previous-turn".to_string()],
            "the orphaned content is still served: {snap}"
        );
        assert_eq!(
            snap["messages"][1]["isStreaming"], false,
            "a turn claiming busy after the snapshot's busy read must NOT relabel \
             the previous turn's content as streaming: {snap}"
        );
    }

    /// monorepo#2104, the case that makes this worth changing: the flush hit a
    /// non-UNIQUE store error, kept the slot as the only copy of the content, and
    /// `end_turn` then cleared busy. Under the old busy-as-merge-gate the daemon
    /// held real streamed output that NO snapshot could ever show — permanently,
    /// not for a millisecond. Now it is visible, as a non-streaming message.
    #[tokio::test]
    async fn chat_snapshot_shows_content_the_failed_flush_left_in_the_slot() {
        let api = FlushFailureApi {
            flush_failed: std::sync::atomic::AtomicBool::new(false),
        };

        // Mid-turn: served from the slot as usual, flagged in-flight.
        let mid = chat_snapshot(&api, &agent(), None, None, CHAT_SNAPSHOT_MESSAGE_LIMIT).await;
        assert_eq!(assistant_ids(&mid), vec!["msg-live".to_string()]);
        assert_eq!(mid["messages"][1]["isStreaming"], true);

        // The flush failed and `end_turn` released the busy claim. The row is
        // not in the page and never will be; the slot is the only copy.
        api.flush_failed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let after = chat_snapshot(&api, &agent(), None, None, CHAT_SNAPSHOT_MESSAGE_LIMIT).await;
        assert_eq!(
            assistant_ids(&after),
            vec!["msg-live".to_string()],
            "content kept in the slot by a failed flush must stay visible: {after}"
        );
        assert_eq!(
            after["messages"][1]["contentBlocks"],
            json!([{ "id": "msg-live:0", "type": "text", "text": "I'll run " }]),
            "…with the streamed-so-far blocks intact: {after}"
        );
        assert_eq!(
            after["messages"][1]["isStreaming"], false,
            "…and not as a phantom streaming message — the turn is over: {after}"
        );
        assert_eq!(after["totalMessages"], 2);
    }
}

/// monorepo#2105 — the terminal reconcile falls back to the `stream:end`
/// payload's `messageId` when the turn's id was never learned live, so a
/// subscription whose seq-0 snapshot missed the in-flight message self-heals at
/// turn end instead of staying short a whole turn until the client resubscribes.
mod chat_terminal_message_id_fallback {
    use super::*;
    use intent_core::events::AGENT_STREAM_END;
    use intent_core::{BoxFuture, Result, WorkspaceApi};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Minimal `WorkspaceApi` serving the persisted transcript the terminal
    /// reconcile re-reads, counting reads.
    struct ConvApi {
        calls: AtomicUsize,
        conversation: Value,
    }

    impl ConvApi {
        fn new(conversation: Value) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                conversation,
            }
        }
    }

    impl WorkspaceApi for ConvApi {
        fn agent_get_conversation(
            &self,
            _agent_id: AgentId,
            _limit: Option<i64>,
            _workspace_id: Option<WorkspaceId>,
            _page_token: Option<String>,
            _around_message_id: Option<String>,
            _around_index: Option<i64>,
            _projection: Option<intent_core::ConversationProjection>,
            _include_in_progress: bool,
        ) -> BoxFuture<'_, Result<Value>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let conv = self.conversation.clone();
            Box::pin(async move { Ok(conv) })
        }
    }

    /// The turn's persisted assistant row (plus the user row that prompted it).
    fn conversation() -> Value {
        json!({
            "agentId": "agent-1",
            "messages": [
                {
                    "id": "user-msg-1",
                    "role": "user",
                    "seq": 7,
                    "timestamp": "2026-08-11T00:00:00Z",
                    "contentBlocks": [ { "type": "text", "id": "user-msg-1:0", "text": "Run it" } ]
                },
                {
                    "id": "msg-1",
                    "role": "assistant",
                    "seq": 8,
                    "timestamp": "2026-08-11T00:00:01Z",
                    "contentBlocks": [
                        { "type": "text", "id": "msg-1:0", "text": "Working on it" },
                        { "type": "text", "id": "msg-1:1", "text": "Interrupted" }
                    ]
                }
            ],
            "truncated": false,
            "totalMessages": 9,
            "nextToken": Value::Null,
        })
    }

    /// The terminal `agent:stream:end` as `run_prompt_turn` /
    /// `flush_partial_turn_on_interruption` emit it: `messageId` present when
    /// the turn persisted an assistant row, absent when it did not.
    fn end_event(message_id: Option<&str>) -> Event {
        let mut data = json!({ "agentId": "agent-1" });
        if let Some(id) = message_id {
            data["messageId"] = json!(id);
        }
        Event {
            id: "evt-end".into(),
            event_type: AGENT_STREAM_END.to_string(),
            timestamp: now_iso(),
            workspace_id: WorkspaceId::from("w"),
            session_id: Some("agent-1".to_string()),
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            actor: EventActor {
                actor_type: ActorType::System,
                ..Default::default()
            },
            data,
        }
    }

    #[tokio::test]
    async fn snapshot_miss_recovers_the_whole_turn_at_stream_end() {
        // The subscription opened inside the interrupt window (monorepo#2056):
        // the seq-0 snapshot carried no in-flight message, so `seed_from_snapshot`
        // learned no id, and no further chunk arrives for the already-dead turn.
        // Pre-fix the terminal event mapped to `None` and the partial turn stayed
        // missing for the rest of the subscription's life.
        let api = ConvApi::new(conversation());
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        s.seed_from_snapshot(&conversation()); // no `isStreaming` row → no id learned
        let d = s
            .delta(&api, &end_event(Some("msg-1")))
            .await
            .expect("stream:end must reconcile against the event's messageId");
        assert_eq!(api.calls.load(Ordering::SeqCst), 1, "one bounded re-read");
        let added = d["added"].as_array().unwrap();
        assert_eq!(added.len(), 2, "every persisted block is delivered: {d}");
        for e in added {
            assert_eq!(e["agentId"], "agent-1");
            assert_eq!(e["messageId"], "msg-1");
            assert_eq!(e["role"], "assistant");
            assert_eq!(e["messageSeq"], 8);
            assert_eq!(e["timestamp"], "2026-08-11T00:00:01Z");
            assert_eq!(e["streamingComplete"], true);
        }
        assert_eq!(added[0]["block"]["id"], "msg-1:0");
        assert_eq!(added[1]["block"]["text"], "Interrupted");
        assert!(
            d["updated"].as_array().unwrap().is_empty(),
            "nothing was emitted live, so nothing is an update: {d}"
        );
        assert_eq!(
            d["removedIds"],
            json!([]),
            "no live-emitted ids means no orphans: {d}"
        );
    }

    #[tokio::test]
    async fn the_learned_id_wins_and_the_turn_is_delivered_once() {
        // The normal case is untouched: the id learned from the live stream is
        // used (not the event's), the blocks the client already saw come back as
        // `updated` — one terminal frame, no re-added duplicates.
        let api = ConvApi::new(conversation());
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        s.chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!("Working")))
            .expect("first chunk");
        let d = s
            .delta(&api, &end_event(Some("other-msg")))
            .await
            .expect("terminal reconcile");
        assert_eq!(
            d["updated"][0]["messageId"], "msg-1",
            "the live-learned id must win over the event payload: {d}"
        );
        assert_eq!(
            d["updated"].as_array().unwrap().len(),
            1,
            "the live-emitted block returns as an update, not an add: {d}"
        );
        assert_eq!(
            d["added"].as_array().unwrap().len(),
            1,
            "msg-1:1 is new: {d}"
        );
        assert_eq!(d["added"][0]["block"]["id"], "msg-1:1");
    }

    #[tokio::test]
    async fn an_end_event_without_a_message_id_still_emits_nothing() {
        // A turn that persisted no assistant row (e.g. an empty interrupted
        // turn) omits `messageId` — there is nothing to reconcile against.
        let api = ConvApi::new(conversation());
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        assert!(s.delta(&api, &end_event(None)).await.is_none());
        assert_eq!(
            api.calls.load(Ordering::SeqCst),
            0,
            "no id, no conversation read"
        );
    }

    #[tokio::test]
    async fn the_fallback_id_does_not_leak_into_the_next_turn() {
        // `finalize` resets the per-turn accumulation whichever way the id was
        // resolved, so the recovered id cannot reconcile a later turn.
        let api = ConvApi::new(conversation());
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        s.delta(&api, &end_event(Some("msg-1")))
            .await
            .expect("first turn recovered");
        assert!(
            s.delta(&api, &end_event(None)).await.is_none(),
            "the next turn starts with no id"
        );
    }
}

/// The terminal reconcile must never silently skip the terminal frame: when
/// the `agent.getConversation` re-read fails at turn end (transient store
/// failure), it is retried once, and a persistent failure still emits a
/// best-effort terminal frame — the accumulated live state stamped
/// `streamingComplete: true` — plus a WARN, so the transcript converges
/// instead of staying silently stale while the turn looks ended.
mod chat_terminal_reconcile_failure {
    use super::*;
    use crate::protocol::test_capture::Capture;
    use intent_core::events::AGENT_STREAM_END;
    use intent_core::{BoxFuture, Error, Result, WorkspaceApi};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Minimal `WorkspaceApi` whose conversation read fails the first
    /// `fail_first` calls, then serves `conversation` (a `Value::Null`
    /// conversation keeps failing forever). Counts the attempts.
    struct FailingConvApi {
        calls: AtomicUsize,
        fail_first: usize,
        conversation: Value,
    }

    impl FailingConvApi {
        fn new() -> Self {
            Self {
                calls: AtomicUsize::new(0),
                fail_first: usize::MAX,
                conversation: Value::Null,
            }
        }

        fn failing_once_then(conversation: Value) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                fail_first: 1,
                conversation,
            }
        }
    }

    impl WorkspaceApi for FailingConvApi {
        fn agent_get_conversation(
            &self,
            _agent_id: AgentId,
            _limit: Option<i64>,
            _workspace_id: Option<WorkspaceId>,
            _page_token: Option<String>,
            _around_message_id: Option<String>,
            _around_index: Option<i64>,
            _projection: Option<intent_core::ConversationProjection>,
            _include_in_progress: bool,
        ) -> BoxFuture<'_, Result<Value>> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            let conv = self.conversation.clone();
            let fail = call < self.fail_first;
            Box::pin(async move {
                if fail {
                    Err(Error::Internal("store read failed".to_string()))
                } else {
                    Ok(conv)
                }
            })
        }
    }

    /// The turn's persisted assistant row, as served once a read succeeds.
    fn conversation() -> Value {
        json!({
            "agentId": "agent-1",
            "messages": [
                {
                    "id": "msg-1",
                    "role": "assistant",
                    "seq": 8,
                    "timestamp": "2026-08-11T00:00:01Z",
                    "contentBlocks": [
                        { "type": "text", "id": "msg-1:0", "text": "Hello, world" }
                    ]
                }
            ],
            "truncated": false,
            "totalMessages": 9,
            "nextToken": Value::Null,
        })
    }

    fn end_event(message_id: &str) -> Event {
        Event {
            id: "evt-end".into(),
            event_type: AGENT_STREAM_END.to_string(),
            timestamp: now_iso(),
            workspace_id: WorkspaceId::from("w"),
            session_id: Some("agent-1".to_string()),
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            actor: EventActor {
                actor_type: ActorType::System,
                ..Default::default()
            },
            data: json!({ "agentId": "agent-1", "messageId": message_id }),
        }
    }

    #[tokio::test]
    async fn a_failed_re_read_retries_once_then_emits_the_best_effort_frame() {
        let api = FailingConvApi::new();
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        s.chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!("Hello")))
            .expect("first chunk");
        s.chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!(", world")))
            .expect("second chunk");
        s.tool_delta(&tool_event("msg-1", "msg-1:1", "call-1", "started", None))
            .expect("tool call");

        let capture = Capture::default();
        let d = {
            let _guard = tracing::subscriber::set_default(capture.clone());
            s.delta(&api, &end_event("msg-1"))
                .await
                .expect("a failed reconcile must still emit a terminal frame")
        };

        assert_eq!(
            api.calls.load(Ordering::SeqCst),
            2,
            "the re-read is retried exactly once"
        );
        let updated = d["updated"].as_array().unwrap();
        assert_eq!(
            updated.len(),
            2,
            "every live-accumulated block returns in the frame: {d}"
        );
        for e in updated {
            assert_eq!(e["messageId"], "msg-1");
            assert_eq!(e["role"], "assistant");
            assert_eq!(
                e["streamingComplete"], true,
                "the frame must flip streamingComplete: {d}"
            );
            assert!(
                e.get("messageSeq").is_none(),
                "no authoritative seq without the store read: {d}"
            );
        }
        assert_eq!(
            updated[0]["block"]["text"], "Hello, world",
            "text blocks carry the FULL accumulated text: {d}"
        );
        assert_eq!(updated[1]["block"]["type"], "tool_use");
        assert_eq!(d["added"], json!([]));
        assert_eq!(
            d["removedIds"],
            json!([]),
            "no orphan is provable without the persisted message: {d}"
        );
        assert!(
            capture
                .lines()
                .iter()
                .any(|(level, line)| *level == tracing::Level::WARN
                    && line.contains("terminal reconcile")),
            "the persistent failure logs a WARN: {:?}",
            capture.lines()
        );
    }

    #[tokio::test]
    async fn the_per_turn_state_resets_after_the_best_effort_frame() {
        let api = FailingConvApi::new();
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        s.chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!("Hello")))
            .expect("first chunk");
        s.delta(&api, &end_event("msg-1"))
            .await
            .expect("terminal frame");

        // The next turn starts clean: its first chunk arrives as `added` with
        // the text restarted from the fragment…
        let d = s
            .chunk_delta(&chunk_event("msg-2", "msg-2:0", "text", &json!("Next")))
            .expect("next turn chunk");
        assert_eq!(d["added"][0]["block"]["text"], "Next");
        // …and its own failed reconcile carries only ITS accumulated blocks.
        let d = s
            .delta(&api, &end_event("msg-2"))
            .await
            .expect("terminal frame");
        let updated = d["updated"].as_array().unwrap();
        assert_eq!(
            updated.len(),
            1,
            "the previous turn's live state was cleared: {d}"
        );
        assert_eq!(updated[0]["block"]["id"], "msg-2:0");
        assert_eq!(updated[0]["messageId"], "msg-2");
    }

    /// The terminal reconcile is encoding-independent (monorepo#2675): it
    /// re-reads the persisted message and emits authoritative FULL blocks
    /// (`text`, never `textDelta`), converging the client whatever the live
    /// encoding was (§7.1 / CS-3).
    #[tokio::test]
    async fn incremental_terminal_reconcile_emits_full_authoritative_blocks() {
        let api = FailingConvApi::failing_once_then(conversation());
        api.calls.store(1, Ordering::SeqCst); // consume the failing call
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Incremental, None);
        s.chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!("Hello")))
            .expect("first chunk");
        s.chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!(", world")))
            .expect("second chunk");
        let d = s
            .delta(&api, &end_event("msg-1"))
            .await
            .expect("terminal reconcile");
        let updated = d["updated"].as_array().unwrap();
        assert_eq!(updated.len(), 1);
        assert_eq!(
            updated[0]["block"]["text"], "Hello, world",
            "the terminal frame carries the persisted FULL text: {d}"
        );
        assert!(
            updated[0]["block"].get("textDelta").is_none(),
            "the terminal frame is never incremental: {d}"
        );
        assert_eq!(updated[0]["streamingComplete"], true);
    }

    /// The degraded best-effort terminal frame (re-read failed twice) also
    /// carries authoritative FULL text in incremental mode — a fragment there
    /// would clobber the client's accumulation. This is why the mapper keeps
    /// `text_acc` up to date in incremental mode too.
    #[tokio::test]
    async fn incremental_best_effort_terminal_carries_the_full_accumulated_text() {
        let api = FailingConvApi::new();
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Incremental, None);
        s.chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!("Hello")))
            .expect("first chunk");
        s.chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!(", world")))
            .expect("second chunk");
        let d = s
            .delta(&api, &end_event("msg-1"))
            .await
            .expect("a failed reconcile must still emit a terminal frame");
        let updated = d["updated"].as_array().unwrap();
        assert_eq!(updated.len(), 1);
        assert_eq!(
            updated[0]["block"]["text"], "Hello, world",
            "the degraded frame rebuilds the FULL text from text_acc: {d}"
        );
        assert!(updated[0]["block"].get("textDelta").is_none());
        assert_eq!(updated[0]["streamingComplete"], true);
    }

    /// The degraded best-effort terminal frame carries the `media` union the
    /// live chunks delivered (§7.1) — in incremental mode each chunk carried
    /// only its own entries, so the terminal must rebuild the union.
    #[tokio::test]
    async fn incremental_best_effort_terminal_carries_the_media_union() {
        let api = FailingConvApi::new();
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Incremental, None);
        let mut first = chunk_event("msg-1", "msg-1:0", "text", &json!("![a](a.png)"));
        first.data["media"] = json!({ "a.png": { "width": 1, "height": 2 } });
        let mut second = chunk_event("msg-1", "msg-1:0", "text", &json!(" ![b](b.png)"));
        second.data["media"] = json!({ "b.png": { "width": 3, "height": 4 } });
        s.chunk_delta(&first).expect("first chunk");
        s.chunk_delta(&second).expect("second chunk");
        let d = s
            .delta(&api, &end_event("msg-1"))
            .await
            .expect("a failed reconcile must still emit a terminal frame");
        let updated = d["updated"].as_array().unwrap();
        assert_eq!(updated.len(), 1);
        assert_eq!(updated[0]["block"]["text"], "![a](a.png) ![b](b.png)");
        assert_eq!(
            updated[0]["block"]["media"],
            json!({
                "a.png": { "width": 1, "height": 2 },
                "b.png": { "width": 3, "height": 4 },
            }),
            "the degraded frame carries the media union: {d}"
        );
    }

    #[tokio::test]
    async fn a_transient_failure_recovers_on_the_retry_with_the_authoritative_frame() {
        // First read fails, the retry succeeds → the AUTHORITATIVE terminal
        // frame is emitted (persisted seq/timestamp), not the degraded one.
        let api = FailingConvApi::failing_once_then(conversation());
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        s.chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!("Hello")))
            .expect("first chunk");
        let d = s
            .delta(&api, &end_event("msg-1"))
            .await
            .expect("terminal frame");

        assert_eq!(
            api.calls.load(Ordering::SeqCst),
            2,
            "the transient failure consumed the one retry"
        );
        let updated = d["updated"].as_array().unwrap();
        assert_eq!(updated.len(), 1, "the persisted block, reconciled: {d}");
        assert_eq!(updated[0]["block"]["text"], "Hello, world");
        assert_eq!(
            updated[0]["messageSeq"], 8,
            "the authoritative frame carries the persisted seq: {d}"
        );
        assert_eq!(updated[0]["timestamp"], "2026-08-11T00:00:01Z");
        assert_eq!(updated[0]["streamingComplete"], true);
    }

    #[tokio::test]
    async fn a_blank_streaming_snapshot_still_gets_a_terminal_entity_on_failure() {
        // monorepo#2105-adjacent: the seq-0 snapshot carried a just-started
        // streaming row with NO blocks yet. If the terminal re-read then fails
        // twice, the degraded frame must still carry one `streamingComplete`
        // entity for that row — an empty frame would leave the blank row
        // permanently streaming.
        let api = FailingConvApi::new();
        let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
        s.seed_from_snapshot(&json!({
            "agentId": "agent-1",
            "messages": [{
                "id": "msg-1",
                "role": "assistant",
                "isStreaming": true,
                "contentBlocks": []
            }],
        }));
        let d = s
            .delta(&api, &end_event("msg-1"))
            .await
            .expect("terminal frame");

        let updated = d["updated"].as_array().unwrap();
        assert_eq!(updated.len(), 1, "one placeholder entity for the row: {d}");
        assert_eq!(updated[0]["block"]["id"], "msg-1:0");
        assert_eq!(updated[0]["block"]["type"], "text");
        assert_eq!(updated[0]["block"]["text"], "");
        assert_eq!(
            updated[0]["streamingComplete"], true,
            "the blank row flips out of streaming: {d}"
        );
    }

    /// The lag-recovery snapshot must never degrade to an empty page: it is
    /// emitted at a LATER seq than content the client already rendered, so an
    /// empty value would rebuild the transcript as blank. It retries the read
    /// once and reports failure (`None`) instead of degrading.
    mod chat_recovery_snapshot_fallible {
        use super::*;

        #[tokio::test]
        async fn a_persistent_read_failure_returns_none_after_one_retry() {
            let api = FailingConvApi::new();
            let snapshot =
                chat_recovery_snapshot(&api, &agent(), None, CHAT_SNAPSHOT_MESSAGE_LIMIT).await;
            assert!(
                snapshot.is_none(),
                "a persistent failure must NOT degrade to an empty page"
            );
            assert_eq!(
                api.calls.load(Ordering::SeqCst),
                2,
                "the read is retried exactly once"
            );
        }

        #[tokio::test]
        async fn a_transient_failure_recovers_on_the_retry() {
            let api = FailingConvApi::failing_once_then(conversation());
            let snapshot =
                chat_recovery_snapshot(&api, &agent(), None, CHAT_SNAPSHOT_MESSAGE_LIMIT)
                    .await
                    .expect("the retry served the page");
            assert_eq!(api.calls.load(Ordering::SeqCst), 2);
            assert_eq!(
                snapshot["messages"][0]["contentBlocks"][0]["text"], "Hello, world",
                "the recovered snapshot carries the persisted page: {snapshot}"
            );
        }

        #[tokio::test]
        async fn a_healthy_read_serves_the_page_first_try() {
            let api = FailingConvApi::failing_once_then(conversation());
            api.calls.store(1, Ordering::SeqCst); // consume the failing call
            let before = api.calls.load(Ordering::SeqCst);
            let snapshot =
                chat_recovery_snapshot(&api, &agent(), None, CHAT_SNAPSHOT_MESSAGE_LIMIT)
                    .await
                    .expect("healthy read");
            assert_eq!(
                api.calls.load(Ordering::SeqCst) - before,
                1,
                "exactly one bounded page read on the happy path"
            );
            assert_eq!(snapshot["messages"][0]["id"], "msg-1");
        }
    }

    /// intent#4409 — the terminal reconcile lifts the persisted assistant
    /// row's `metadata` onto every entity it emits (mirroring the
    /// `agent:message` re-read), so a chat.subscribe-only client renders
    /// interrupted / finish-reason state identically to
    /// `agent.getConversation`. Rows without metadata keep the lean shape,
    /// and the best-effort fallback frame — built with no persisted row —
    /// carries none.
    mod chat_terminal_metadata {
        use super::*;

        fn serving(conversation: Value) -> FailingConvApi {
            FailingConvApi {
                calls: AtomicUsize::new(0),
                fail_first: 0,
                conversation,
            }
        }

        fn conversation_with_metadata(metadata: Value) -> Value {
            let mut conv = conversation();
            conv["messages"][0]["metadata"] = metadata;
            conv["messages"][0]["contentBlocks"] = json!([
                { "type": "text", "id": "msg-1:0", "text": "Hello, world" },
                { "type": "text", "id": "msg-1:1", "text": "Interrupted" }
            ]);
            conv
        }

        #[tokio::test]
        async fn terminal_entities_carry_the_persisted_row_metadata() {
            // An interrupted turn persists the assistant row with
            // `metadata.interrupted/stopReason/interruptReason`. Both the block
            // the client already saw live (`updated`) and the one it never saw
            // (`added`) must carry that metadata verbatim.
            let metadata = json!({
                "interrupted": true,
                "stopReason": "interrupted",
                "interruptReason": "user_stop",
            });
            let api = serving(conversation_with_metadata(metadata.clone()));
            let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
            s.chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!("Hello")))
                .expect("first chunk");
            let d = s
                .delta(&api, &end_event("msg-1"))
                .await
                .expect("terminal reconcile");
            let updated = d["updated"].as_array().unwrap();
            let added = d["added"].as_array().unwrap();
            assert_eq!(updated.len(), 1, "the live block returns as an update: {d}");
            assert_eq!(added.len(), 1, "msg-1:1 is new: {d}");
            for e in updated.iter().chain(added.iter()) {
                assert_eq!(
                    e["metadata"], metadata,
                    "every terminal entity carries the persisted row metadata: {d}"
                );
                assert_eq!(e["messageSeq"], 8);
                assert_eq!(e["streamingComplete"], true);
            }
            assert_eq!(d["removedIds"], json!([]));
        }

        #[tokio::test]
        async fn a_fallback_id_reconcile_carries_the_persisted_row_metadata() {
            // monorepo#2105 path: nothing was learned live, the id comes from
            // the terminal event — the recovered entities still carry metadata.
            let metadata = json!({ "interrupted": true, "interruptReason": "user_stop" });
            let api = serving(conversation_with_metadata(metadata.clone()));
            let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
            let d = s
                .delta(&api, &end_event("msg-1"))
                .await
                .expect("terminal reconcile");
            let added = d["added"].as_array().unwrap();
            assert_eq!(added.len(), 2, "every persisted block is delivered: {d}");
            for e in added {
                assert_eq!(e["metadata"], metadata, "{d}");
            }
        }

        #[tokio::test]
        async fn rows_without_metadata_keep_the_lean_entity_shape() {
            for conv in [conversation(), conversation_with_metadata(Value::Null)] {
                let api = serving(conv);
                let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
                s.chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!("Hello")))
                    .expect("first chunk");
                let d = s
                    .delta(&api, &end_event("msg-1"))
                    .await
                    .expect("terminal reconcile");
                let entities = d["updated"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .chain(d["added"].as_array().unwrap());
                let mut count = 0;
                for e in entities {
                    count += 1;
                    assert!(
                        e.get("metadata").is_none(),
                        "absent/null row metadata keeps the lean entity shape: {e}"
                    );
                }
                assert!(count > 0, "the frame carries entities: {d}");
            }
        }

        #[tokio::test]
        async fn the_best_effort_frame_carries_no_metadata() {
            // The degraded frame is built from accumulated live state with no
            // persisted row to read metadata from, so it stays metadata-less.
            let api = FailingConvApi::new();
            let mut s = ChatDeltaState::new(&agent(), DeltaEncoding::Full, None);
            s.chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!("Hello")))
                .expect("first chunk");
            let d = s
                .delta(&api, &end_event("msg-1"))
                .await
                .expect("best-effort terminal frame");
            let updated = d["updated"].as_array().unwrap();
            assert_eq!(updated.len(), 1, "{d}");
            assert!(
                updated[0].get("metadata").is_none(),
                "no persisted row → no metadata on the fallback frame: {d}"
            );
            assert_eq!(updated[0]["streamingComplete"], true);
        }
    }
}

/// Multiplayer w3 delivery-time membership on the channel fast-paths: the
/// per-agent `chat` channel maps chunk/tool deltas straight from the event
/// payload, and the global `workspace` channel emits `workspace:deleted`
/// tombstones without a re-read — both driven through the REAL
/// [`crate::conn::handle_sub_fast_path`] under a non-administrator caller.
mod channel_membership {
    use std::collections::HashSet;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use futures::future::BoxFuture;
    use intent_core::events::{
        AGENT_DELETED, AGENT_TOOL_CALL, CHAT_STREAM_DELTA, NOTE_DELETED, WORKSPACE_DELETED,
        WORKSPACE_UPDATED,
    };
    use intent_core::{
        ActorType, AgentId, Caller, Error, EventActor, PrincipalId, Workspace, WorkspaceApi,
        WorkspaceId,
    };
    use intent_services::EventBus;
    use intent_store::{NewEvent, Store};
    use serde_json::{json, Value};

    use crate::conn::{handle_sub_fast_path, outbound_channel, ConnSubs, OutboundReceiver};
    use crate::subscriptions::classify;

    /// The service layer as a collaborator sees it: `workspace.get` /
    /// `workspace.list` answer only the `members` workspaces, and
    /// `agent.getConversation` is the guarded read — an empty page for a
    /// member's agent, `NotFound` otherwise (agent `agent-N` lives in
    /// `ws-N`) — while the live-turn overlay reads (`agent_live_turn`,
    /// `agent_is_busy`) are NOT gated, exactly as in production.
    struct MembershipApi {
        members: Arc<Mutex<HashSet<String>>>,
    }

    /// Marker entry in `members`: the guarded conversation read fails
    /// transiently (a store error inside `require_agent_member`) instead of
    /// answering, for every caller.
    const STORE_DOWN: &str = "!store-down";

    impl MembershipApi {
        fn allowed(&self, workspace_id: &str) -> bool {
            !crate::context::is_non_administrator_caller()
                || self.members.lock().unwrap().contains(workspace_id)
        }

        fn store_down(&self) -> bool {
            self.members.lock().unwrap().contains(STORE_DOWN)
        }
    }

    fn agent_workspace(agent_id: &str) -> String {
        agent_id.replacen("agent-", "ws-", 1)
    }

    impl WorkspaceApi for MembershipApi {
        fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, intent_core::Result<Workspace>> {
            let allowed = self.allowed(id.as_str());
            Box::pin(async move {
                if allowed {
                    Ok(Workspace {
                        id,
                        ..intent_core::chief_workspace()
                    })
                } else {
                    Err(Error::NotFound(format!("workspace {id}")))
                }
            })
        }

        fn list_workspaces(
            &self,
            _filter: intent_core::WorkspaceListFilter,
        ) -> BoxFuture<'_, intent_core::Result<Vec<Workspace>>> {
            let mut ids: Vec<String> = self.members.lock().unwrap().iter().cloned().collect();
            ids.sort();
            Box::pin(async move {
                Ok(ids
                    .into_iter()
                    .map(|id| Workspace {
                        id: WorkspaceId::from(id),
                        ..intent_core::chief_workspace()
                    })
                    .collect())
            })
        }

        fn agent_get_conversation(
            &self,
            agent_id: AgentId,
            _limit: Option<i64>,
            _workspace_id: Option<WorkspaceId>,
            _page_token: Option<String>,
            _around_message_id: Option<String>,
            _around_index: Option<i64>,
            _projection: Option<intent_core::ConversationProjection>,
            _include_in_progress: bool,
        ) -> BoxFuture<'_, intent_core::Result<Value>> {
            let store_down = self.store_down();
            let allowed = self.allowed(&agent_workspace(agent_id.as_str()));
            Box::pin(async move {
                if store_down {
                    return Err(Error::Internal("membership lookup failed".into()));
                }
                if !allowed {
                    return Err(Error::NotFound(format!("agent {agent_id}")));
                }
                Ok(json!({
                    "agentId": agent_id.as_str(),
                    "messages": [],
                    "truncated": false,
                    "totalMessages": 0,
                    "nextToken": Value::Null,
                }))
            })
        }

        fn agent_is_busy(&self, _agent_id: AgentId) -> bool {
            true
        }

        fn agent_live_turn(&self, _agent_id: AgentId) -> Option<Value> {
            Some(json!({
                "messageId": "msg-live",
                "contentBlocks": [
                    { "id": "msg-live:0", "type": "text", "text": "live secret" }
                ],
            }))
        }

        /// The guarded `agent.get` (`require_agent_member`): the agent's
        /// workspace for a member, `NotFound` otherwise.
        fn agent_get(
            &self,
            agent_id: AgentId,
            _workspace_id: Option<WorkspaceId>,
        ) -> BoxFuture<'_, intent_core::Result<intent_core::AgentLite>> {
            let workspace_id = agent_workspace(agent_id.as_str());
            let allowed = self.allowed(&workspace_id);
            Box::pin(async move {
                if !allowed {
                    return Err(Error::NotFound(format!("agent {agent_id}")));
                }
                let now = intent_core::now_iso();
                Ok(serde_json::from_value(json!({
                    "id": agent_id.as_str(),
                    "workspaceId": workspace_id,
                    "name": agent_id.as_str(),
                    "status": "idle",
                    "createdAt": now,
                    "updatedAt": now,
                    "messageCount": 0,
                    "metadata": { "isBackground": false },
                }))
                .expect("AgentLite from its wire shape"))
            })
        }
    }

    fn event(
        event_type: &str,
        workspace_id: &str,
        session_id: Option<&str>,
        data: Value,
    ) -> NewEvent {
        NewEvent {
            workspace_id: WorkspaceId::from(workspace_id),
            timestamp: intent_core::now_iso(),
            event_type: event_type.to_string(),
            actor: EventActor {
                actor_type: ActorType::System,
                id: Some("system".to_string()),
                ..Default::default()
            },
            session_id: session_id.map(str::to_string),
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data,
        }
    }

    fn chunk(workspace_id: &str, agent_id: &str, text: &str) -> NewEvent {
        event(
            CHAT_STREAM_DELTA,
            workspace_id,
            Some(agent_id),
            json!({
                "agentId": agent_id,
                "content": text,
                "messageId": "m-1",
                "blockIndex": 0,
                "blockId": "m-1:0",
                "blockType": "text",
            }),
        )
    }

    fn tool_call(workspace_id: &str, agent_id: &str) -> NewEvent {
        event(
            AGENT_TOOL_CALL,
            workspace_id,
            Some(agent_id),
            json!({
                "agentId": agent_id,
                "messageId": "m-1",
                "toolCallId": "tc-1",
                "title": "ls",
                "status": "pending",
            }),
        )
    }

    fn unshare(workspace_id: &str, principal_id: &str) -> NewEvent {
        event(
            WORKSPACE_UPDATED,
            workspace_id,
            None,
            json!({ "changes": { "members": true, "removedPrincipalId": principal_id } }),
        )
    }

    /// Every `subscription.push` delta on the bulk lane until it stays quiet.
    async fn deltas(rx: &mut OutboundReceiver) -> Vec<Value> {
        let mut out = Vec::new();
        while let Ok(Some(frame)) = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(300)),
            rx.bulk.recv(),
        )
        .await
        {
            let v: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(v["method"], "subscription.push");
            out.push(v["params"]["delta"].clone());
        }
        out
    }

    struct Harness {
        bus: EventBus,
        rx: OutboundReceiver,
        subs: ConnSubs,
        members: Arc<Mutex<HashSet<String>>>,
        subscription_id: String,
        snapshot: Value,
        _dir: tempfile::TempDir,
    }

    /// Subscribe `raw` through the real fast path under `caller`, returning
    /// the harness after the seq-0 snapshot has been received.
    async fn subscribe(caller: Caller, members: &[&str], raw: Value) -> Harness {
        let dir = tempfile::Builder::new()
            .prefix("intent-transport-channel-membership-")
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
        });
        let (out_tx, mut rx) = outbound_channel();
        let mut subs = ConnSubs::default();
        let sub = classify(&raw).expect("classifies as a fast-path subscribe");
        let (bus_ref, out_ref, subs_ref, api_ref) = (&bus, &out_tx, &mut subs, &api);
        let accepted = crate::context::with_request_context(true, Some(caller), async move {
            handle_sub_fast_path(sub, api_ref, bus_ref, out_ref, subs_ref).await
        })
        .await;
        assert!(accepted);
        let reply: Value = serde_json::from_str(&rx.priority.recv().await.unwrap()).unwrap();
        let subscription_id = reply["result"]["subscriptionId"]
            .as_str()
            .expect("subscription id")
            .to_string();
        let push: Value = serde_json::from_str(&rx.recv().await.unwrap()).unwrap();
        assert_eq!(push["params"]["seq"], 0, "{push}");
        Harness {
            bus,
            rx,
            subs,
            members,
            subscription_id,
            snapshot: push["params"]["snapshot"].clone(),
            _dir: dir,
        }
    }

    fn guest() -> (PrincipalId, Caller) {
        let principal_id = PrincipalId::new();
        let caller = Caller::Wire {
            principal_id: principal_id.clone(),
            host_role: intent_core::HostRole::Guest,
        };
        (principal_id, caller)
    }

    fn chat_subscribe(agent_id: &str) -> Value {
        json!({"jsonrpc":"2.0","id":1,"method":"chat.subscribe","params":{"agentId":agent_id}})
    }

    /// The seq-0 snapshot's live overlay follows the guarded page read: a
    /// member connecting mid-turn gets the in-flight message, a non-member
    /// gets the bare empty page — no live message, no streaming flag —
    /// even though the overlay reads themselves are not gated.
    #[tokio::test]
    async fn chat_seq0_live_overlay_follows_the_guarded_read() {
        let (_, caller) = guest();
        let member = subscribe(caller.clone(), &["ws-1"], chat_subscribe("agent-1")).await;
        assert_eq!(member.snapshot["messages"][0]["id"], "msg-live");
        assert_eq!(
            member.snapshot["messages"][0]["contentBlocks"][0]["text"],
            "live secret"
        );
        drop(member.subs);

        let stranger = subscribe(caller, &["ws-1"], chat_subscribe("agent-2")).await;
        assert_eq!(
            stranger.snapshot["messages"],
            json!([]),
            "{}",
            stranger.snapshot
        );
        assert_eq!(stranger.snapshot["totalMessages"], 0);
        assert!(
            stranger.snapshot.get("isStreaming").is_none(),
            "{}",
            stranger.snapshot
        );
        drop(stranger.subs);
    }

    /// A transient failure of the guarded read has verified nothing: a
    /// collaborator's seq-0 page then carries no live overlay, while the
    /// administrator keeps the degrade-with-overlay contract.
    #[tokio::test]
    async fn chat_seq0_transient_guard_failure_skips_overlay_for_a_collaborator() {
        let (_, caller) = guest();
        let member = subscribe(caller, &["ws-1", STORE_DOWN], chat_subscribe("agent-1")).await;
        assert_eq!(
            member.snapshot["messages"],
            json!([]),
            "{}",
            member.snapshot
        );
        assert!(
            member.snapshot.get("isStreaming").is_none(),
            "{}",
            member.snapshot
        );
        drop(member.subs);

        let owner = Caller::Wire {
            principal_id: PrincipalId::new(),
            host_role: intent_core::HostRole::Owner,
        };
        let admin = subscribe(owner, &[STORE_DOWN], chat_subscribe("agent-1")).await;
        assert_eq!(
            admin.snapshot["messages"][0]["id"], "msg-live",
            "{}",
            admin.snapshot
        );
        drop(admin.subs);
    }

    /// A non-member's `chat.subscribe` to a private workspace's agent gets
    /// the empty guarded snapshot and then NO live chunk or tool deltas.
    #[tokio::test]
    async fn chat_live_deltas_are_refused_to_a_non_member() {
        let (_, caller) = guest();
        let mut h = subscribe(caller, &["ws-1"], chat_subscribe("agent-2")).await;
        assert_eq!(h.snapshot["messages"], json!([]));
        h.bus
            .publish(&chunk("ws-2", "agent-2", "secret"))
            .await
            .unwrap();
        h.bus.publish(&tool_call("ws-2", "agent-2")).await.unwrap();
        assert!(deltas(&mut h.rx).await.is_empty(), "no live delta leaks");
        drop(h.subs);
    }

    /// A member receives the live stream; its own removal from the agent's
    /// workspace ends delivery AND exits the forwarder, while another
    /// member's removal leaves the stream live.
    #[tokio::test]
    async fn chat_member_stream_is_torn_down_on_own_removal() {
        let (principal_id, caller) = guest();
        let mut h = subscribe(caller, &["ws-1"], chat_subscribe("agent-1")).await;
        h.bus
            .publish(&chunk("ws-1", "agent-1", "Hel"))
            .await
            .unwrap();
        let first = deltas(&mut h.rx).await;
        assert_eq!(first.len(), 1, "{first:?}");
        assert_eq!(first[0]["added"][0]["block"]["text"], "Hel", "{first:?}");

        // Someone else's unshare of ws-1: still a member, still live.
        h.bus
            .publish(&unshare("ws-1", "someone-else"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        h.bus
            .publish(&chunk("ws-1", "agent-1", "lo"))
            .await
            .unwrap();
        assert_eq!(deltas(&mut h.rx).await.len(), 1);
        assert_eq!(h.subs.forwarder_finished(&h.subscription_id), Some(false));

        // Own removal: the service layer drops the row and publishes the
        // unshare marker; the forwarder exits and nothing follows.
        h.members.lock().unwrap().remove("ws-1");
        h.bus
            .publish(&unshare("ws-1", principal_id.as_str()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        h.bus.publish(&chunk("ws-1", "agent-1", "!")).await.unwrap();
        h.bus.publish(&tool_call("ws-1", "agent-1")).await.unwrap();
        assert!(
            deltas(&mut h.rx).await.is_empty(),
            "no delivery after removal"
        );
        assert_eq!(h.subs.forwarder_finished(&h.subscription_id), Some(true));
        drop(h.subs);
    }

    /// The agent's workspace is resolved at subscribe time (guarded
    /// `agent.get`), so a member removed BEFORE the agent's first stream
    /// event is still torn down instead of lingering until a chunk names
    /// the workspace.
    #[tokio::test]
    async fn chat_member_removed_before_first_event_is_torn_down() {
        let (principal_id, caller) = guest();
        let mut h = subscribe(caller, &["ws-1"], chat_subscribe("agent-1")).await;
        assert_eq!(h.subs.forwarder_finished(&h.subscription_id), Some(false));

        h.members.lock().unwrap().remove("ws-1");
        h.bus
            .publish(&unshare("ws-1", principal_id.as_str()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(h.subs.forwarder_finished(&h.subscription_id), Some(true));

        h.bus.publish(&chunk("ws-1", "agent-1", "!")).await.unwrap();
        assert!(
            deltas(&mut h.rx).await.is_empty(),
            "no delivery after removal"
        );
        drop(h.subs);
    }

    /// An administrator's chat stream is untouched by membership events.
    #[tokio::test]
    async fn chat_administrator_stream_ignores_membership() {
        let principal_id = PrincipalId::new();
        let owner = Caller::Wire {
            principal_id: principal_id.clone(),
            host_role: intent_core::HostRole::Owner,
        };
        let mut h = subscribe(owner, &[], chat_subscribe("agent-2")).await;
        h.bus
            .publish(&unshare("ws-2", principal_id.as_str()))
            .await
            .unwrap();
        h.bus
            .publish(&chunk("ws-2", "agent-2", "Hi"))
            .await
            .unwrap();
        assert_eq!(deltas(&mut h.rx).await.len(), 1);
        assert_eq!(h.subs.forwarder_finished(&h.subscription_id), Some(false));
        drop(h.subs);
    }

    fn workspace_subscribe() -> Value {
        json!({"jsonrpc":"2.0","id":1,"method":"workspace.subscribe","params":{}})
    }

    #[tokio::test]
    async fn workspace_git_root_events_refresh_only_authorized_rows_without_host_paths() {
        let (_, caller) = guest();
        let mut h = subscribe(caller, &["ws-1"], workspace_subscribe()).await;
        for kind in [
            intent_core::events::GIT_ROOT_REGISTERED,
            intent_core::events::GIT_ROOT_UPDATED,
            intent_core::events::GIT_ROOT_UNREGISTERED,
        ] {
            for ws in ["ws-2", "ws-1"] {
                h.bus
                    .publish(&event(
                        kind,
                        ws,
                        None,
                        json!({
                            "workspaceId": ws,
                            "gitRoot": {"path": "/private/host/repository"}
                        }),
                    ))
                    .await
                    .unwrap();
            }
            let updates = deltas(&mut h.rx).await;
            assert_eq!(updates.len(), 1, "only the authorized workspace updates");
            assert_eq!(updates[0]["updated"][0]["id"], "ws-1");
            assert!(!updates[0].to_string().contains("/private/host/repository"));
            assert!(updates[0]["updated"][0].get("gitRoot").is_none());
        }
        drop(h.subs);
    }

    /// The global `workspace` channel under a guest: a `workspace:deleted`
    /// tombstone is emitted only for a workspace the guest was shown (its
    /// snapshot / an `updated` delta); a private workspace's deletion is
    /// silent, and after the guest's own unshare so is that workspace's.
    #[tokio::test]
    async fn workspace_deleted_tombstones_are_scoped_to_visible_workspaces() {
        let (principal_id, caller) = guest();
        let mut h = subscribe(caller, &["ws-1", "ws-3"], workspace_subscribe()).await;
        let ids: Vec<&str> = h
            .snapshot
            .as_array()
            .unwrap()
            .iter()
            .map(|w| w["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec!["ws-1", "ws-3"]);

        // Private ws-2 deleted: nothing. Member ws-1 deleted: tombstone.
        h.bus
            .publish(&event(
                WORKSPACE_DELETED,
                "ws-2",
                None,
                json!({ "workspaceId": "ws-2" }),
            ))
            .await
            .unwrap();
        h.bus
            .publish(&event(
                WORKSPACE_DELETED,
                "ws-1",
                None,
                json!({ "workspaceId": "ws-1" }),
            ))
            .await
            .unwrap();
        assert_eq!(
            deltas(&mut h.rx).await,
            vec![json!({ "removedIds": ["ws-1"] })]
        );

        // Own unshare of ws-3 is the final `removedIds`; its later deletion
        // is silent.
        h.members.lock().unwrap().remove("ws-3");
        h.bus
            .publish(&unshare("ws-3", principal_id.as_str()))
            .await
            .unwrap();
        h.bus
            .publish(&event(
                WORKSPACE_DELETED,
                "ws-3",
                None,
                json!({ "workspaceId": "ws-3" }),
            ))
            .await
            .unwrap();
        assert_eq!(
            deltas(&mut h.rx).await,
            vec![json!({ "removedIds": ["ws-3"] })]
        );
        drop(h.subs);
    }

    /// A workspace the guest is added to after subscribing becomes visible
    /// through its `updated` delta, so its later deletion IS tombstoned.
    #[tokio::test]
    async fn workspace_added_after_subscribe_is_tombstoned_on_delete() {
        let (_, caller) = guest();
        let mut h = subscribe(caller, &["ws-1"], workspace_subscribe()).await;
        h.members.lock().unwrap().insert("ws-2".to_string());
        h.bus
            .publish(&event(
                WORKSPACE_UPDATED,
                "ws-2",
                None,
                json!({ "workspaceId": "ws-2", "changes": { "members": true } }),
            ))
            .await
            .unwrap();
        let added = deltas(&mut h.rx).await;
        assert_eq!(added.len(), 1, "{added:?}");
        assert_eq!(added[0]["updated"][0]["id"], "ws-2");
        h.bus
            .publish(&event(
                WORKSPACE_DELETED,
                "ws-2",
                None,
                json!({ "workspaceId": "ws-2" }),
            ))
            .await
            .unwrap();
        assert_eq!(
            deltas(&mut h.rx).await,
            vec![json!({ "removedIds": ["ws-2"] })]
        );
        drop(h.subs);
    }

    fn channel_subscribe(method: &str, workspace_id: &str) -> Value {
        json!({"jsonrpc":"2.0","id":1,"method":method,"params":{"workspaceId":workspace_id}})
    }

    fn note_deleted(workspace_id: &str, note_id: &str) -> NewEvent {
        event(
            NOTE_DELETED,
            workspace_id,
            None,
            json!({ "workspaceId": workspace_id, "noteId": note_id }),
        )
    }

    /// The workspace-scoped collection channels map `removedIds` from the
    /// event alone, so a non-member's `note.subscribe` to a private
    /// workspace must not receive its `note:deleted` tombstones.
    #[tokio::test]
    async fn note_deleted_tombstone_is_refused_to_a_non_member() {
        let (_, caller) = guest();
        let mut h = subscribe(
            caller,
            &["ws-1"],
            channel_subscribe("note.subscribe", "ws-2"),
        )
        .await;
        assert_eq!(h.snapshot, json!([]));
        h.bus
            .publish(&note_deleted("ws-2", "n-private"))
            .await
            .unwrap();
        assert!(deltas(&mut h.rx).await.is_empty(), "no tombstone leaks");
        assert_eq!(h.subs.forwarder_finished(&h.subscription_id), Some(false));
        drop(h.subs);
    }

    /// A member's note channel tombstones deletions until its own removal
    /// from the workspace, which ends the forwarder; another member's
    /// removal leaves it live.
    #[tokio::test]
    async fn note_member_channel_ends_on_own_removal() {
        let (principal_id, caller) = guest();
        let mut h = subscribe(
            caller,
            &["ws-1"],
            channel_subscribe("note.subscribe", "ws-1"),
        )
        .await;
        h.bus.publish(&note_deleted("ws-1", "n-1")).await.unwrap();
        assert_eq!(
            deltas(&mut h.rx).await,
            vec![json!({ "removedIds": ["n-1"] })]
        );

        h.bus
            .publish(&unshare("ws-1", "someone-else"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        h.bus.publish(&note_deleted("ws-1", "n-2")).await.unwrap();
        assert_eq!(deltas(&mut h.rx).await.len(), 1);
        assert_eq!(h.subs.forwarder_finished(&h.subscription_id), Some(false));

        h.members.lock().unwrap().remove("ws-1");
        h.bus
            .publish(&unshare("ws-1", principal_id.as_str()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        h.bus.publish(&note_deleted("ws-1", "n-3")).await.unwrap();
        assert!(deltas(&mut h.rx).await.is_empty(), "nothing after removal");
        assert_eq!(h.subs.forwarder_finished(&h.subscription_id), Some(true));
        drop(h.subs);
    }

    /// The generic TB-5 forwarder (`agent` channel here) takes the same
    /// boundary: a private workspace's `agent:deleted` is silent for a
    /// non-member and tombstoned for a member.
    #[tokio::test]
    async fn agent_deleted_tombstone_is_scoped_to_members() {
        let (_, caller) = guest();
        let deleted = |ws: &str, agent: &str| {
            event(
                AGENT_DELETED,
                ws,
                Some(agent),
                json!({ "workspaceId": ws, "agentId": agent }),
            )
        };

        let mut stranger = subscribe(
            caller.clone(),
            &["ws-1"],
            channel_subscribe("agent.subscribe", "ws-2"),
        )
        .await;
        stranger
            .bus
            .publish(&deleted("ws-2", "agent-2"))
            .await
            .unwrap();
        assert!(
            deltas(&mut stranger.rx).await.is_empty(),
            "no tombstone leaks"
        );
        drop(stranger.subs);

        let mut member = subscribe(
            caller,
            &["ws-1"],
            channel_subscribe("agent.subscribe", "ws-1"),
        )
        .await;
        member
            .bus
            .publish(&deleted("ws-1", "agent-1"))
            .await
            .unwrap();
        assert_eq!(
            deltas(&mut member.rx).await,
            vec![json!({ "removedIds": ["agent-1"] })]
        );
        drop(member.subs);
    }

    /// The administrator's global channel still tombstones every deletion.
    #[tokio::test]
    async fn workspace_administrator_receives_every_tombstone() {
        let owner = Caller::Wire {
            principal_id: PrincipalId::new(),
            host_role: intent_core::HostRole::Owner,
        };
        let mut h = subscribe(owner, &["ws-1"], workspace_subscribe()).await;
        h.bus
            .publish(&event(
                WORKSPACE_DELETED,
                "ws-9",
                None,
                json!({ "workspaceId": "ws-9" }),
            ))
            .await
            .unwrap();
        assert_eq!(
            deltas(&mut h.rx).await,
            vec![json!({ "removedIds": ["ws-9"] })]
        );
        drop(h.subs);
    }
}

#[test]
fn resource_context_keeps_unsubscribe_dispatch_and_chat_selectors() {
    use serde_json::json;
    for method in [
        "events.unsubscribe",
        "note.unsubscribe",
        "task.unsubscribe",
        "comment.unsubscribe",
        "chat.unsubscribe",
        "note.presence.unsubscribe",
    ] {
        for workspace in [None, Some("routing-context")] {
            let mut params = json!({"subscriptionId":"owned-subscription"});
            if let Some(ws) = workspace {
                params["workspaceId"] = json!(ws);
            }
            let frame = json!({"jsonrpc":"2.0","id":7,"method":method,"params":params});
            if method == "events.unsubscribe" {
                assert!(matches!(
                    crate::events::classify(&frame),
                    Some(crate::events::FastPath::Unsubscribe { .. })
                ));
            } else {
                assert!(matches!(
                    classify(&frame),
                    Some(SubFastPath::Unsubscribe { .. })
                ));
            }
            assert_eq!(
                crate::events::parse_unsubscribe_id(params.as_object().unwrap()).unwrap(),
                "owned-subscription"
            );
        }
    }
    let legacy = json!({"jsonrpc":"2.0","id":1,"method":"agent.unsubscribe","params":{"subscriptionId":"s","workspaceId":"w"}});
    assert!(classify(&legacy).is_none());
    assert!(crate::events::classify(&legacy).is_none());
    let params = json!({"agentId":"a","sinceMessageId":"cursor","deltaEncoding":"incremental","projection":"slim","replaceGroup":"chat"});
    let plain = parse_chat_subscribe_params(params.as_object().unwrap()).unwrap();
    let mut routed = params;
    routed["workspaceId"] = json!("routing-context");
    let routed = parse_chat_subscribe_params(routed.as_object().unwrap()).unwrap();
    assert_eq!(plain.agent_id, routed.agent_id);
    assert_eq!(plain.since_message_id, routed.since_message_id);
    assert_eq!(plain.delta_encoding, routed.delta_encoding);
    assert_eq!(plain.projection, routed.projection);
    assert_eq!(plain.replace_group, routed.replace_group);
}

mod progressive_history {

    #[tokio::test]
    async fn progressive_history_live_overlay_retains_newest_row_when_count_lags_the_read() {
        struct RacedCount;
        impl WorkspaceApi for RacedCount {
            fn agent_history_batch(
                &self,
                _: AgentId,
                before: Option<i64>,
                limit: usize,
            ) -> intent_core::BoxFuture<'_, intent_core::Result<Value>> {
                Box::pin(async move {
                    let rows:Vec<_>=(0..6).rev().filter(|seq|*seq<before.unwrap_or(6)).take(limit.min(8)).map(|seq|json!({"id":format!("m{seq}"),"seq":seq,"role":"user","contentBlocks":[]})).collect();
                    // Real service counts first, then reads the newest row on a separate connection.
                    Ok(json!({"messages":rows,"totalMessages":if before.is_none(){5}else{6}}))
                })
            }
            fn agent_is_busy(&self, _: AgentId) -> bool {
                true
            }
            fn agent_live_turn(&self, _: AgentId) -> Option<Value> {
                Some(
                    json!({"messageId":"live","contentBlocks":[{"id":"live:0","type":"text","text":"current"}]}),
                )
            }
        }
        let api = RacedCount;
        let agent = AgentId::from("a");
        let (snapshot, mut history) = InitialHistory::start(&api, &agent, 4).await.unwrap();
        assert_eq!(snapshot["messages"][0]["id"], "live");
        let first_older = history.next(&api, &agent).await.unwrap();
        assert_eq!(first_older["message"]["id"],"m5","Newest persisted row was read for seq-0, then dropped because the stale count became the exclusive history boundary");
    }

    use super::*;
    use intent_core::BoxFuture;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn validates_history_delivery_without_changing_legacy_default() {
        for (value, want) in [
            (Value::Null, false),
            (json!("snapshot"), false),
            (json!("progressive"), true),
        ] {
            let p = json!({"agentId":"a","historyDelivery":value});
            assert_eq!(
                parse_chat_subscribe_params(p.as_object().unwrap())
                    .unwrap()
                    .progressive_history,
                want
            );
        }
        for value in [json!("typo"), json!(1), json!(true)] {
            let p = json!({"agentId":"a","historyDelivery":value});
            assert!(parse_chat_subscribe_params(p.as_object().unwrap()).is_err());
        }
    }

    struct HistoryApi {
        total: std::sync::atomic::AtomicI64,
        fail: AtomicBool,
        live: bool,
    }
    impl WorkspaceApi for HistoryApi {
        fn agent_history_batch(
            &self,
            _: AgentId,
            before: Option<i64>,
            limit: usize,
        ) -> BoxFuture<'_, intent_core::Result<Value>> {
            Box::pin(async move {
                if self.fail.load(Ordering::SeqCst) {
                    return Err(Error::Internal("read failed".into()));
                }
                let total = self.total.load(Ordering::SeqCst);
                let rows: Vec<_> = (0..total).rev().filter(|seq| *seq < before.unwrap_or(total)).take(limit.min(2)).map(|seq|json!({"id":format!("m{seq}"),"seq":seq,"role":"user","contentBlocks":[]})).collect();
                Ok(json!({"messages":rows,"totalMessages":total}))
            })
        }
        fn agent_is_busy(&self, _: AgentId) -> bool {
            self.live
        }
        fn agent_live_turn(&self, _: AgentId) -> Option<Value> {
            self.live.then(||json!({"messageId":"live","contentBlocks":[{"type":"text","id":"live:0","text":"prefix"}]}))
        }
    }

    #[tokio::test]
    async fn preserves_boundary_counts_live_once_and_retries_failures() {
        let api = HistoryApi {
            total: std::sync::atomic::AtomicI64::new(5),
            fail: AtomicBool::new(false),
            live: true,
        };
        let agent = AgentId::from("a");
        let (snapshot, mut history) = InitialHistory::start(&api, &agent, 4).await.unwrap();
        assert_eq!(snapshot["messages"][0]["id"], "live");
        assert_eq!(snapshot["initialHistory"]["received"], 1);
        assert!(snapshot["nextToken"].is_null());
        api.fail.store(true, Ordering::SeqCst);
        assert!(history.next(&api, &agent).await.is_err());
        api.fail.store(false, Ordering::SeqCst);
        for (id, received) in [("m4", 2), ("m3", 3), ("m2", 4)] {
            let frame = history.next(&api, &agent).await.unwrap();
            assert_eq!(frame["message"]["id"], id);
            assert_eq!(frame["received"], received);
            assert_eq!(frame["complete"], false);
        }
        let done = history.next(&api, &agent).await.unwrap();
        assert_eq!(done["complete"], true);
        assert_eq!(done["received"], 4);
        assert_eq!(
            done["nextToken"],
            intent_services::pagination::remint_backward_token(2).unwrap()
        );
    }
    #[tokio::test]
    async fn new_messages_do_not_extend_the_captured_history_window() {
        let api = HistoryApi {
            total: std::sync::atomic::AtomicI64::new(5),
            fail: AtomicBool::new(false),
            live: false,
        };
        let agent = AgentId::from("a");
        let (snapshot, mut history) = InitialHistory::start(&api, &agent, 4).await.unwrap();
        assert_eq!(snapshot["messages"][0]["id"], "m4");
        api.total.store(8, Ordering::SeqCst);
        for id in ["m3", "m2", "m1"] {
            assert_eq!(
                history.next(&api, &agent).await.unwrap()["message"]["id"],
                id
            );
        }
        let terminal = history.next(&api, &agent).await.unwrap();
        assert_eq!(terminal["received"], 4);
        assert_eq!(terminal["totalMessages"], 5);
        assert_eq!(
            terminal["nextToken"],
            intent_services::pagination::remint_backward_token(1).unwrap()
        );
    }
}

/// [`visible_workspace_seed`]: the visible-id seed of a non-administrator's
/// paged workspace snapshot.
mod visible_workspace_seed_tests {
    use super::*;
    use intent_core::{chief_workspace, BoxFuture, Result, WorkspaceApi, WorkspaceListFilter};

    /// The caller's whole list is `ws-1`..`ws-3`, or a store error.
    struct SeedApi {
        fail: bool,
    }

    impl WorkspaceApi for SeedApi {
        fn list_workspaces(
            &self,
            _filter: WorkspaceListFilter,
        ) -> BoxFuture<'_, Result<Vec<Workspace>>> {
            let fail = self.fail;
            Box::pin(async move {
                if fail {
                    return Err(intent_core::Error::Internal("store down".into()));
                }
                Ok(["ws-1", "ws-2", "ws-3"]
                    .into_iter()
                    .map(|id| Workspace {
                        id: WorkspaceId::from(id),
                        ..chief_workspace()
                    })
                    .collect())
            })
        }
    }

    fn ids(set: &HashSet<String>) -> Vec<&str> {
        let mut out: Vec<&str> = set.iter().map(String::as_str).collect();
        out.sort_unstable();
        out
    }

    #[tokio::test]
    async fn a_complete_page_seeds_its_own_ids() {
        let page = json!([{ "id": "ws-1" }]);
        let seed = visible_workspace_seed(&SeedApi { fail: false }, &page, None, false).await;
        assert_eq!(ids(&seed), ["ws-1"]);
    }

    #[tokio::test]
    async fn a_partial_page_seeds_the_whole_visible_list() {
        let page = json!([{ "id": "ws-1" }]);
        let seed =
            visible_workspace_seed(&SeedApi { fail: false }, &page, Some("token"), false).await;
        assert_eq!(ids(&seed), ["ws-1", "ws-2", "ws-3"]);
    }

    #[tokio::test]
    async fn a_failed_full_read_falls_back_to_the_page() {
        let page = json!([{ "id": "ws-1" }]);
        let seed =
            visible_workspace_seed(&SeedApi { fail: true }, &page, Some("token"), false).await;
        assert_eq!(ids(&seed), ["ws-1"]);
    }
}

// --- Single-message bound on live chat deltas (§7.1) ----------------------

/// Full mode: once a live text block's accumulated text passes the page
/// budget, every chunk delta carries the snapshot's preview shape instead of
/// the whole text, so each chunk frame stays within the read budget.
#[test]
fn full_mode_text_chunk_past_budget_sends_the_cut_marker() {
    use intent_core::SLIM_PROJECTION_BUDGET_BYTES;
    let mut s = ChatDeltaState::new(
        &agent(),
        DeltaEncoding::Full,
        Some(ConversationProjection::Slim),
    );
    let piece = "t".repeat(64 * 1024);
    let mut total = 0;
    for _ in 0..10 {
        let d = s
            .chunk_delta(&chunk_event("msg-1", "msg-1:0", "text", &json!(piece)))
            .expect("chunk delta");
        total += piece.len();
        let frame = build_delta_push("sub-1", 1, &d);
        assert!(
            frame.len() <= intent_transport_read_budget(),
            "chunk frame {} bytes over budget",
            frame.len()
        );
        let entity = d["added"]
            .as_array()
            .unwrap()
            .iter()
            .chain(d["updated"].as_array().unwrap())
            .next()
            .unwrap();
        let block = &entity["block"];
        if total > SLIM_PAGE_BUDGET_BYTES {
            assert_eq!(block["textTruncated"], true);
            assert_eq!(block["textBytes"], total);
            assert_eq!(
                block["text"].as_str().unwrap().len(),
                SLIM_PROJECTION_BUDGET_BYTES
            );
        } else {
            assert_eq!(block["text"].as_str().unwrap().len(), total);
            assert!(block.get("textTruncated").is_none());
        }
    }
    assert!(total > 600 * 1024);
}

fn intent_transport_read_budget() -> usize {
    crate::catalog::READ_PAYLOAD_BUDGET_BYTES
}

/// A delta that fits is returned unchanged; an oversized one is split into
/// deltas that each fit, keeping entity order and buckets, with `removedIds`
/// on the last one.
#[test]
fn split_chat_delta_bounds_every_part_and_keeps_order() {
    let small = json!({ "added": [{ "block": { "id": "a" } }], "updated": [], "removedIds": [] });
    assert_eq!(split_chat_delta(small.clone(), 480_000), vec![small]);

    let body = "x".repeat(2_000);
    let entity =
        |i: usize| json!({ "messageId": "m", "block": { "id": format!("m:{i}"), "output": body } });
    let added: Vec<Value> = (0..150).map(entity).collect();
    let updated: Vec<Value> = (150..400).map(entity).collect();
    let delta = json!({ "added": added, "updated": updated, "removedIds": ["m:999"] });
    let parts = split_chat_delta(delta, 480_000);
    assert!(parts.len() > 1);
    let mut ids = Vec::new();
    for (i, part) in parts.iter().enumerate() {
        assert!(intent_services::pagination::serialized_size(part) <= 480_000);
        let last = i == parts.len() - 1;
        assert_eq!(
            part["removedIds"],
            if last { json!(["m:999"]) } else { json!([]) }
        );
        for e in part["added"].as_array().unwrap() {
            let id = e["block"]["id"].as_str().unwrap().to_string();
            let n: usize = id[2..].parse().unwrap();
            assert!(n < 150, "added entities stay added");
            ids.push(n);
        }
        for e in part["updated"].as_array().unwrap() {
            let id = e["block"]["id"].as_str().unwrap().to_string();
            let n: usize = id[2..].parse().unwrap();
            assert!(n >= 150, "updated entities stay updated");
            ids.push(n);
        }
    }
    assert_eq!(
        ids,
        (0..400).collect::<Vec<_>>(),
        "every entity once, in order"
    );
}
