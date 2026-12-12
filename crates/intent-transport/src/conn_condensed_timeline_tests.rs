//! Condensed `chat.subscribe { timeline: "condensed" }` unit and forwarder tests (M3).

use super::*;
use intent_core::condensed_timeline::CondensedTimelineRequest;
use intent_core::{ActorType, BoxFuture, EventActor};
use intent_store::{NewEvent, Store};
use serde_json::Map;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use tokio::time::{timeout, Duration};

fn obj(v: Value) -> Map<String, Value> {
    match v {
        Value::Object(map) => map,
        _ => panic!("expected json object"),
    }
}

#[test]
fn parse_chat_subscribe_params_validates_condensed_options() {
    let raw = subscriptions::parse_chat_subscribe_params(&obj(json!({
        "agentId": "a1",
    })))
    .expect("default raw");
    assert_eq!(raw.timeline, subscriptions::ChatTimelineMode::Raw);
    assert_eq!(raw.since_seq, None);

    let explicit_raw = subscriptions::parse_chat_subscribe_params(&obj(json!({
        "agentId": "a1",
        "timeline": "raw",
    })))
    .expect("explicit raw");
    assert_eq!(explicit_raw.timeline, subscriptions::ChatTimelineMode::Raw);

    let condensed = subscriptions::parse_chat_subscribe_params(&obj(json!({
        "agentId": "a1",
        "timeline": "condensed",
        "sinceSeq": 42,
        "limit": 100,
        "deltaEncoding": "incremental",
    })))
    .expect("valid condensed");
    assert_eq!(
        condensed.timeline,
        subscriptions::ChatTimelineMode::Condensed
    );
    assert_eq!(condensed.since_seq, Some(42));
    assert_eq!(condensed.limit, 100);
    assert_eq!(
        condensed.delta_encoding,
        subscriptions::DeltaEncoding::Incremental
    );

    let condensed_zero = subscriptions::parse_chat_subscribe_params(&obj(json!({
        "agentId": "a1",
        "timeline": "condensed",
        "sinceSeq": 0,
    })))
    .expect("sinceSeq 0 allowed");
    assert_eq!(condensed_zero.since_seq, Some(0));
    assert_eq!(condensed_zero.limit, 20);

    // Invalid timeline values.
    assert!(subscriptions::parse_chat_subscribe_params(&obj(json!({
        "agentId": "a1",
        "timeline": "compact",
    })))
    .is_err());
    assert!(subscriptions::parse_chat_subscribe_params(&obj(json!({
        "agentId": "a1",
        "timeline": 123,
    })))
    .is_err());

    // Invalid sinceSeq values or raw + sinceSeq.
    assert!(subscriptions::parse_chat_subscribe_params(&obj(json!({
        "agentId": "a1",
        "timeline": "condensed",
        "sinceSeq": -1,
    })))
    .is_err());
    assert!(subscriptions::parse_chat_subscribe_params(&obj(json!({
        "agentId": "a1",
        "timeline": "condensed",
        "sinceSeq": "5",
    })))
    .is_err());
    assert!(subscriptions::parse_chat_subscribe_params(&obj(json!({
        "agentId": "a1",
        "sinceSeq": 5,
    })))
    .is_err());

    // Mutually exclusive params with timeline: "condensed".
    assert!(subscriptions::parse_chat_subscribe_params(&obj(json!({
        "agentId": "a1",
        "timeline": "condensed",
        "sinceMessageId": "m-1",
    })))
    .is_err());
    assert!(subscriptions::parse_chat_subscribe_params(&obj(json!({
        "agentId": "a1",
        "timeline": "condensed",
        "historyDelivery": "progressive",
    })))
    .is_err());

    // Condensed limit bounds (1..=100).
    assert!(subscriptions::parse_chat_subscribe_params(&obj(json!({
        "agentId": "a1",
        "timeline": "condensed",
        "limit": 101,
    })))
    .is_err());
    assert!(subscriptions::parse_chat_subscribe_params(&obj(json!({
        "agentId": "a1",
        "timeline": "condensed",
        "limit": 0,
    })))
    .is_err());
}

struct MockCondensedApi {
    snapshot_response: Mutex<Value>,
    tail_delta_responses: Mutex<std::collections::VecDeque<Value>>,
    tail_delta_calls: AtomicUsize,
    timeline_calls: AtomicUsize,
}

impl MockCondensedApi {
    fn new(snapshot: Value, tail_deltas: Vec<Value>) -> Self {
        Self {
            snapshot_response: Mutex::new(snapshot),
            tail_delta_responses: Mutex::new(tail_deltas.into()),
            tail_delta_calls: AtomicUsize::new(0),
            timeline_calls: AtomicUsize::new(0),
        }
    }
}

impl WorkspaceApi for MockCondensedApi {
    fn agent_get_condensed_timeline(
        &self,
        _req: CondensedTimelineRequest,
    ) -> BoxFuture<'_, intent_core::Result<Value>> {
        self.timeline_calls.fetch_add(1, Ordering::SeqCst);
        let val = self.snapshot_response.lock().unwrap().clone();
        Box::pin(async move { Ok(val) })
    }

    fn agent_get_condensed_tail_delta(
        &self,
        _agent_id: AgentId,
        _since_seq: Option<i64>,
        _limit: usize,
    ) -> BoxFuture<'_, intent_core::Result<Value>> {
        self.tail_delta_calls.fetch_add(1, Ordering::SeqCst);
        let next = self
            .tail_delta_responses
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| {
                json!({
                    "frameKind": "timeline_delta",
                    "timelineDelta": {
                        "replaceFromSeq": 0,
                        "items": [],
                        "hasOlder": false,
                        "nextToken": Value::Null,
                        "totalMessages": 0,
                        "turnInFlight": false,
                    }
                })
            });
        Box::pin(async move { Ok(next) })
    }

    fn agent_activity_flags(&self, _agent_id: AgentId) -> BoxFuture<'_, Value> {
        Box::pin(async {
            json!({
                "isResponding": false,
                "isWaitingOnTool": false,
                "isWaitingForOtherAgents": false,
                "waitingForAgentIds": [],
            })
        })
    }
}

fn make_event(event_type: &str, data: Value) -> NewEvent {
    NewEvent {
        workspace_id: WorkspaceId::from("w1"),
        timestamp: intent_core::now_iso(),
        event_type: event_type.to_string(),
        actor: EventActor {
            actor_type: ActorType::System,
            ..Default::default()
        },
        session_id: Some("a1".to_string()),
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data,
    }
}

async fn recv_frame(rx: &mut OutboundReceiver) -> Value {
    let raw = timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        rx.recv(),
    )
    .await
    .expect("frame timeout")
    .expect("frame present");
    serde_json::from_str(&raw).expect("valid json frame")
}

#[tokio::test]
async fn condensed_subscribe_streams_text_delta_and_settles_with_timeline_delta() {
    let dir = tempfile::tempdir().unwrap();
    let bus = EventBus::new(Store::open(&dir.path().join("bus.db")).await.unwrap());
    let sub = bus.subscribe(SubscriptionFilter::default());
    let api = Arc::new(MockCondensedApi::new(
        json!({
            "agentId": "a1",
            "classifierVersion": 1,
            "items": [{
                "kind": "request",
                "id": "req-u1",
                "startSeq": 0,
                "endSeq": 0,
                "message": {"id": "u1", "seq": 0, "role": "user", "contentBlocks": []}
            }],
            "totalMessages": 1,
            "hasOlder": false,
            "nextToken": Value::Null,
            "turnInFlight": true,
            "lastStreamActivityAt": "2026-12-12T00:00:00Z",
        }),
        vec![
            // 1. Settlement on agent:stream:end
            json!({
                "frameKind": "timeline_delta",
                "timelineDelta": {
                    "replaceFromSeq": 0,
                    "items": [
                        {"kind": "request", "id": "req-u1", "startSeq": 0, "endSeq": 0},
                        {"kind": "reply", "id": "reply-m1", "startSeq": 1, "endSeq": 1, "isStreaming": false}
                    ],
                    "hasOlder": false,
                    "nextToken": Value::Null,
                    "totalMessages": 2,
                    "turnInFlight": false
                }
            }),
            // 2. Settlement on non-assistant agent:message (wake)
            json!({
                "frameKind": "timeline_delta",
                "timelineDelta": {
                    "replaceFromSeq": 0,
                    "items": [
                        {"kind": "request", "id": "req-u1", "startSeq": 0, "endSeq": 0},
                        {"kind": "reply", "id": "reply-m1", "startSeq": 1, "endSeq": 1, "isStreaming": false},
                        {"kind": "updates", "id": "updates-2-2", "startSeq": 2, "endSeq": 2, "count": 1}
                    ],
                    "hasOlder": false,
                    "nextToken": Value::Null,
                    "totalMessages": 3,
                    "turnInFlight": false
                }
            }),
            // 3. Settlement on promoted agent:updated (pendingQuestionsMessageId)
            json!({
                "frameKind": "timeline_delta",
                "timelineDelta": {
                    "replaceFromSeq": 0,
                    "items": [
                        {"kind": "request", "id": "req-u1", "startSeq": 0, "endSeq": 0},
                        {"kind": "reply", "id": "reply-m1", "startSeq": 1, "endSeq": 1, "isStreaming": false}
                    ],
                    "hasOlder": false,
                    "nextToken": Value::Null,
                    "totalMessages": 3,
                    "turnInFlight": false
                }
            }),
        ],
    ));

    let (tx, mut rx) = outbound_channel();
    let handle = tokio::spawn(chat_subscription_loop_with_timeline(
        api.clone(),
        AgentId::from("a1"),
        None,
        None,
        subscriptions::ChatTimelineMode::Condensed,
        subscriptions::DeltaEncoding::Incremental,
        Some(intent_core::ConversationProjection::Slim),
        sub,
        None,
        "sub-c1".into(),
        tx,
        subscriptions::SnapshotTimer::start(Channel::Chat, "a1"),
        20,
        false,
    ));

    // seq 0: condensed snapshot
    let f0 = recv_frame(&mut rx).await;
    assert_eq!(f0["params"]["seq"], 0);
    assert_eq!(f0["params"]["kind"], "snapshot");
    assert_eq!(f0["params"]["snapshot"]["timeline"], "condensed");
    assert_eq!(f0["params"]["snapshot"]["classifierVersion"], 1);
    assert_eq!(f0["params"]["snapshot"]["deltaEncoding"], "incremental");
    assert_eq!(f0["params"]["snapshot"]["isResponding"], false);
    assert!(f0["params"]["snapshot"].get("resumed").is_none());

    // Live streaming delta: zero DB calls, unchanged incremental kind: "delta"
    let _ = bus.publish_transient(&make_event(
        CHAT_STREAM_DELTA,
        json!({ "messageId": "m1", "blockId": "m1:0", "blockType": "text", "content": "Hello " }),
    ));
    let f1 = recv_frame(&mut rx).await;
    assert_eq!(f1["params"]["seq"], 1);
    assert_eq!(f1["params"]["kind"], "delta");
    assert_eq!(f1["params"]["delta"]["added"][0]["block"]["id"], "m1:0");
    assert_eq!(
        f1["params"]["delta"]["added"][0]["block"]["textDelta"],
        "Hello "
    );
    assert_eq!(api.tail_delta_calls.load(Ordering::SeqCst), 0);

    // Unrelated agent:updated and assistant agent:message must produce no frames.
    let _ = bus.publish_transient(&make_event(AGENT_UPDATED, json!({ "status": "idle" })));
    let _ = bus.publish_transient(&make_event(
        AGENT_MESSAGE,
        json!({ "messageId": "m1", "role": "assistant" }),
    ));

    // Turn completion settles via kind: "timeline_delta"
    let _ = bus.publish_transient(&make_event(AGENT_STREAM_END, json!({ "messageId": "m1" })));
    let f2 = recv_frame(&mut rx).await;
    assert_eq!(f2["params"]["seq"], 2);
    assert_eq!(f2["params"]["kind"], "timeline_delta");
    assert_eq!(f2["params"]["timelineDelta"]["replaceFromSeq"], 0);
    assert_eq!(f2["params"]["timelineDelta"]["totalMessages"], 2);
    assert_eq!(f2["params"]["timelineDelta"]["turnInFlight"], false);

    // Non-assistant agent:message settles via kind: "timeline_delta"
    let _ = bus.publish_transient(&make_event(
        AGENT_MESSAGE,
        json!({ "messageId": "wake-1", "role": "user" }),
    ));
    let f3 = recv_frame(&mut rx).await;
    assert_eq!(f3["params"]["seq"], 3);
    assert_eq!(f3["params"]["kind"], "timeline_delta");
    assert_eq!(f3["params"]["timelineDelta"]["totalMessages"], 3);

    // Promoted agent:updated settles via kind: "timeline_delta"
    let _ = bus.publish_transient(&make_event(
        AGENT_UPDATED,
        json!({ "pendingQuestionsMessageId": "m1" }),
    ));
    let f4 = recv_frame(&mut rx).await;
    assert_eq!(f4["params"]["seq"], 4);
    assert_eq!(f4["params"]["kind"], "timeline_delta");
    assert_eq!(api.tail_delta_calls.load(Ordering::SeqCst), 3);

    drop(bus);
    assert_eq!(handle.await.unwrap(), "bus_closed");
}

#[tokio::test]
async fn condensed_subscribe_since_seq_resume_and_oversized_reset_and_truncation() {
    let dir = tempfile::tempdir().unwrap();
    let bus = EventBus::new(Store::open(&dir.path().join("bus.db")).await.unwrap());
    let sub = bus.subscribe(SubscriptionFilter::default());
    let api = Arc::new(MockCondensedApi::new(
        // Used by recovery snapshot on truncatedCount
        json!({
            "agentId": "a1",
            "classifierVersion": 1,
            "items": [{ "kind": "request", "id": "req-after-trunc", "startSeq": 0, "endSeq": 0 }],
            "totalMessages": 1,
            "hasOlder": false,
            "nextToken": Value::Null,
            "turnInFlight": false,
        }),
        vec![
            // 1. seq-0 sinceSeq resume succeeds (in-scope) with liveSection for seed check
            json!({
                "frameKind": "timeline_delta",
                "timelineDelta": {
                    "replaceFromSeq": 10,
                    "items": [{
                        "kind": "updates",
                        "id": "updates-11-12",
                        "startSeq": 11,
                        "endSeq": 12,
                        "count": 1,
                        "liveSection": {
                            "id": "sec-11",
                            "inputMessageId": "w11",
                            "startSeq": 11,
                            "endSeq": 12,
                            "message": {
                                "id": "live-12",
                                "seq": 12,
                                "role": "assistant",
                                "contentBlocks": [
                                    { "id": "live-12:0", "type": "text", "text": "Part 1 " }
                                ]
                            }
                        }
                    }],
                    "hasOlder": true,
                    "nextToken": "v1:b:10:a1",
                    "totalMessages": 12,
                    "turnInFlight": true,
                },
                "lastStreamActivityAt": "2026-12-12T00:00:01Z",
            }),
            // 2. Oversized settlement returns frameKind: "snapshot" (resumed: false)
            json!({
                "frameKind": "snapshot",
                "snapshot": {
                    "agentId": "a1",
                    "timeline": "condensed",
                    "classifierVersion": 1,
                    "resumed": false,
                    "items": [{ "kind": "reply", "id": "reply-big", "startSeq": 12, "endSeq": 12 }],
                    "totalMessages": 13,
                    "hasOlder": true,
                    "nextToken": "v1:b:12:a1",
                    "turnInFlight": false,
                }
            }),
        ],
    ));

    let (tx, mut rx) = outbound_channel();
    let handle = tokio::spawn(chat_subscription_loop_with_timeline(
        api.clone(),
        AgentId::from("a1"),
        None,
        Some(10),
        subscriptions::ChatTimelineMode::Condensed,
        subscriptions::DeltaEncoding::Incremental,
        Some(intent_core::ConversationProjection::Slim),
        sub,
        None,
        "sub-c2".into(),
        tx,
        subscriptions::SnapshotTimer::start(Channel::Chat, "a1"),
        20,
        false,
    ));

    // seq 0: resumed: true snapshot with replaceFromSeq + cursor reconciliation
    let f0 = recv_frame(&mut rx).await;
    assert_eq!(f0["params"]["seq"], 0);
    assert_eq!(f0["params"]["kind"], "snapshot");
    assert_eq!(f0["params"]["snapshot"]["timeline"], "condensed");
    assert_eq!(f0["params"]["snapshot"]["resumed"], true);
    assert_eq!(f0["params"]["snapshot"]["replaceFromSeq"], 10);
    assert_eq!(f0["params"]["snapshot"]["hasOlder"], true);
    assert_eq!(f0["params"]["snapshot"]["nextToken"], "v1:b:10:a1");
    assert_eq!(f0["params"]["snapshot"]["deltaEncoding"], "incremental");

    // Seed check: next chunk for live-12 continues incrementally with `updated` + `textDelta`.
    let _ = bus.publish_transient(&make_event(
        CHAT_STREAM_DELTA,
        json!({ "messageId": "live-12", "blockId": "live-12:0", "blockType": "text", "content": "Part 2" }),
    ));
    let f1 = recv_frame(&mut rx).await;
    assert_eq!(f1["params"]["seq"], 1);
    assert_eq!(f1["params"]["kind"], "delta");
    assert_eq!(
        f1["params"]["delta"]["updated"][0]["block"]["id"],
        "live-12:0"
    );
    assert_eq!(
        f1["params"]["delta"]["updated"][0]["block"]["textDelta"],
        "Part 2"
    );

    // Oversized settlement emits kind: "snapshot" with resumed: false
    let _ = bus.publish_transient(&make_event(
        AGENT_STREAM_END,
        json!({ "messageId": "live-12" }),
    ));
    let f2 = recv_frame(&mut rx).await;
    assert_eq!(f2["params"]["seq"], 2);
    assert_eq!(f2["params"]["kind"], "snapshot");
    assert_eq!(f2["params"]["snapshot"]["timeline"], "condensed");
    assert_eq!(f2["params"]["snapshot"]["resumed"], false);
    assert_eq!(f2["params"]["snapshot"]["deltaEncoding"], "incremental");
    assert_eq!(f2["params"]["snapshot"]["items"][0]["id"], "reply-big");

    // Transcript truncation triggers condensed recovery snapshot
    let _ = bus.publish_transient(&make_event(AGENT_UPDATED, json!({ "truncatedCount": 12 })));
    let f3 = recv_frame(&mut rx).await;
    assert_eq!(f3["params"]["seq"], 3);
    assert_eq!(f3["params"]["kind"], "snapshot");
    assert_eq!(f3["params"]["snapshot"]["timeline"], "condensed");
    assert_eq!(f3["params"]["snapshot"]["resumed"], false);
    assert_eq!(
        f3["params"]["snapshot"]["items"][0]["id"],
        "req-after-trunc"
    );

    drop(bus);
    assert_eq!(handle.await.unwrap(), "bus_closed");
}

#[tokio::test]
async fn condensed_subscribe_upgrades_to_reset_snapshot_when_tail_advances_past_unsettled_scope() {
    let dir = tempfile::tempdir().unwrap();
    let bus = EventBus::new(Store::open(&dir.path().join("bus.db")).await.unwrap());
    let sub = bus.subscribe(SubscriptionFilter::default());
    let api = Arc::new(MockCondensedApi::new(
        // Initial seq-0 snapshot has Request A (seq 0) with turnInFlight: true;
        // once Request B lands at seq 2 before A settles, the recovery snapshot
        // reconciles Request A (0), Reply A (1), and Request B (2).
        json!({
            "agentId": "a1",
            "classifierVersion": 1,
            "items": [{ "kind": "request", "id": "req-a", "startSeq": 0, "endSeq": 0 }],
            "totalMessages": 1,
            "hasOlder": false,
            "nextToken": Value::Null,
            "turnInFlight": true,
        }),
        vec![
            // Tail delta projects only Request B's scope (replaceFromSeq: 2),
            // which is ahead of subscriber's unsettled Request A scope (seq 0).
            json!({
                "frameKind": "timeline_delta",
                "timelineDelta": {
                    "replaceFromSeq": 2,
                    "items": [{ "kind": "request", "id": "req-b", "startSeq": 2, "endSeq": 2 }],
                    "hasOlder": true,
                    "nextToken": "v1:b:2:a1",
                    "totalMessages": 3,
                    "turnInFlight": false,
                }
            }),
            // Subsequent settlement for Request B is now contiguous with settled seq 2.
            json!({
                "frameKind": "timeline_delta",
                "timelineDelta": {
                    "replaceFromSeq": 2,
                    "items": [
                        { "kind": "request", "id": "req-b", "startSeq": 2, "endSeq": 2 },
                        { "kind": "reply", "id": "reply-b", "startSeq": 3, "endSeq": 3, "isStreaming": false }
                    ],
                    "hasOlder": true,
                    "nextToken": "v1:b:2:a1",
                    "totalMessages": 4,
                    "turnInFlight": false,
                }
            }),
        ],
    ));

    let (tx, mut rx) = outbound_channel();
    let handle = tokio::spawn(chat_subscription_loop_with_timeline(
        api.clone(),
        AgentId::from("a1"),
        None,
        None,
        subscriptions::ChatTimelineMode::Condensed,
        subscriptions::DeltaEncoding::Incremental,
        Some(intent_core::ConversationProjection::Slim),
        sub,
        None,
        "sub-c3".into(),
        tx,
        subscriptions::SnapshotTimer::start(Channel::Chat, "a1"),
        20,
        false,
    ));

    let f0 = recv_frame(&mut rx).await;
    assert_eq!(f0["params"]["seq"], 0);
    assert_eq!(f0["params"]["kind"], "snapshot");

    // Swap snapshot response to the post-A+B recovery view before triggering settlement.
    *api.snapshot_response.lock().unwrap() = json!({
        "agentId": "a1",
        "classifierVersion": 1,
        "items": [
            { "kind": "request", "id": "req-a", "startSeq": 0, "endSeq": 0 },
            { "kind": "reply", "id": "reply-a", "startSeq": 1, "endSeq": 1, "isStreaming": false },
            { "kind": "request", "id": "req-b", "startSeq": 2, "endSeq": 2 }
        ],
        "totalMessages": 3,
        "hasOlder": false,
        "nextToken": Value::Null,
        "turnInFlight": false,
    });

    // A finishes after B was already persisted: forwarder must upgrade the
    // B-only timeline_delta (replaceFromSeq: 2) to a bounded snapshot reset.
    let _ = bus.publish_transient(&make_event(AGENT_STREAM_END, json!({ "messageId": "m-a" })));
    let f1 = recv_frame(&mut rx).await;
    assert_eq!(f1["params"]["seq"], 1);
    assert_eq!(f1["params"]["kind"], "snapshot");
    assert_eq!(f1["params"]["snapshot"]["resumed"], false);
    assert_eq!(
        f1["params"]["snapshot"]["items"].as_array().unwrap().len(),
        3
    );
    assert_eq!(f1["params"]["snapshot"]["items"][1]["id"], "reply-a");

    // Next settlement for B (replaceFromSeq: 2) is now contiguous with settled seq 2,
    // so it emits a lean timeline_delta without another reset.
    let _ = bus.publish_transient(&make_event(AGENT_STREAM_END, json!({ "messageId": "m-b" })));
    let f2 = recv_frame(&mut rx).await;
    assert_eq!(f2["params"]["seq"], 2);
    assert_eq!(f2["params"]["kind"], "timeline_delta");
    assert_eq!(f2["params"]["timelineDelta"]["replaceFromSeq"], 2);

    drop(bus);
    assert_eq!(handle.await.unwrap(), "bus_closed");
}
