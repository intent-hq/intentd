//! Read-only Assistant discovery: real TLS/auth/WSS envelopes and no thread election.
use super::*;
use intent_core::AgentId;
use serde_json::json;

async fn resolve(srv: &Server, id: u64, params: Value) -> Value {
    let reply = wss_call(
        srv.port,
        srv.cfg.clone(),
        &json!({"jsonrpc":"2.0","id":id,"method":"assistant.resolve","params":params}).to_string(),
    )
    .await;
    assert_eq!(reply["jsonrpc"], "2.0");
    assert_eq!(reply["id"], id);
    reply
}

async fn seed(srv: &Server, id: &str, specialist: &str, parent: Option<AgentId>) {
    let mut session =
        intent_services::test_support::fixtures::session(&AgentId::from(id), &WorkspaceId::chief());
    session.specialist = Some(specialist.into());
    session.parent_agent_id = parent;
    srv.store.insert_agent_session(&session).await.unwrap();
}

#[tokio::test]
async fn resolves_only_unique_or_explicit_assistant_without_creating_or_electing() {
    let srv = start(WsOptions::default()).await;
    let caps = wss_call(
        srv.port,
        srv.cfg.clone(),
        &json!({"jsonrpc":"2.0","id":1,"method":"system.capabilities","params":{}}).to_string(),
    )
    .await;
    assert_eq!(caps["result"]["assistantResolver"], 1, "{caps}");
    assert_eq!(
        resolve(&srv, 2, json!({})).await["result"],
        json!({"state":"unconfigured","workspaceId":"__chief__"})
    );
    seed(&srv, "ordinary", "implementor", None).await;
    seed(&srv, "assistant-a", "chief-of-staff", None).await;
    seed(
        &srv,
        "assistant-child",
        "chief-of-staff",
        Some(AgentId::from("assistant-a")),
    )
    .await;
    assert_eq!(
        resolve(&srv, 3, json!({})).await["result"],
        json!({"state":"ready","workspaceId":"__chief__","agentId":"assistant-a"})
    );
    seed(&srv, "assistant-b", "chief-of-staff", None).await;
    let before = srv
        .store
        .list_agent_session_summaries(&WorkspaceId::chief())
        .await
        .unwrap();
    assert_eq!(
        resolve(&srv, 4, json!({})).await["result"],
        json!({"state":"selection-required","workspaceId":"__chief__"})
    );
    assert_eq!(
        resolve(&srv, 5, json!({"agentId":"assistant-b"})).await["result"],
        json!({"state":"ready","workspaceId":"__chief__","agentId":"assistant-b"})
    );
    for (id, agent) in [(6, "ordinary"), (7, "assistant-child"), (8, "unknown")] {
        assert_eq!(
            resolve(&srv, id, json!({"agentId":agent})).await["result"],
            json!({"state":"unavailable","workspaceId":"__chief__"})
        );
    }
    let after = srv
        .store
        .list_agent_session_summaries(&WorkspaceId::chief())
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(before).unwrap(),
        serde_json::to_value(after).unwrap()
    );
}

#[tokio::test]
async fn resolver_rejects_invalid_ids_and_other_people_without_leaking_threads() {
    let srv = start(WsOptions::default()).await;
    seed(&srv, "assistant-owner", "chief-of-staff", None).await;
    for (id, value) in [(1, json!(null)), (2, json!("")), (3, json!(7))] {
        let reply = resolve(&srv, id, json!({"agentId":value})).await;
        assert_eq!(reply["error"]["code"], -32602, "{reply}");
        assert!(reply.get("result").is_none());
    }
    let guest_token = "b2".repeat(32);
    assert_ne!(
        guest_token, TOKEN,
        "guest fixture must not authenticate as administrator"
    );
    let mut guest = Guest::connect(&srv, &guest_token).await;
    let identity = guest.call("principal.me", json!({})).await;
    assert_eq!(identity["result"]["hostRole"], "guest", "{identity}");
    for params in [
        json!({}),
        json!({"agentId":"assistant-owner"}),
        json!({"agentId":"unknown"}),
    ] {
        let reply = guest.call("assistant.resolve", params).await;
        assert_eq!(reply["error"]["code"], -32003, "{reply}");
        assert!(reply.get("result").is_none());
    }
}

#[tokio::test]
async fn resolver_refuses_agent_rpc_surface_and_bound_service_callers() {
    use intent_core::agent_rpc::AgentRpcSurface;

    let srv = start(WsOptions::default()).await;
    seed(&srv, "assistant-owner", "chief-of-staff", None).await;
    let surface = intent_transport::agent_rpc::LoopbackAgentRpc::new(
        &srv.api,
        srv.bus.clone(),
        None,
        None,
        intent_transport::RpcLimiter::unlimited(),
        "test",
    );
    for selected in [None, Some(AgentId::from("assistant-owner"))] {
        let params = selected
            .as_ref()
            .map_or_else(|| json!({}), |id| json!({"agentId":id}));
        let refusal = surface
            .call("assistant.resolve".into(), params)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, -32003);
        assert_eq!(refusal.data.unwrap()["code"], "forbidden-to-agent");
        let bound = intent_core::with_caller(
            intent_core::Caller::Agent {
                agent_id: AgentId::from("assistant-owner"),
            },
            srv.api.assistant_resolve(selected),
        )
        .await;
        assert!(
            matches!(bound, Err(intent_core::Error::Forbidden(_))),
            "{bound:?}"
        );
    }
}

#[tokio::test]
async fn resolver_uses_persisted_identity_and_ignores_unavailable_scopes() {
    let srv = start(WsOptions::default()).await;
    for (id, background, retired, specialist, metadata) in [
        ("background", true, false, Some("chief-of-staff"), json!({})),
        ("retired", false, true, Some("chief-of-staff"), json!({})),
        ("impostor", false, false, Some("implementor"), json!({})),
    ] {
        let mut session = intent_services::test_support::fixtures::session(
            &AgentId::from(id),
            &WorkspaceId::chief(),
        );
        session.name = "Assistant".into();
        session.specialist = specialist.map(str::to_owned);
        session.is_background = background;
        session.retired_at = retired.then(now_iso);
        session.metadata = Some(metadata);
        srv.store.insert_agent_session(&session).await.unwrap();
    }
    assert_eq!(
        resolve(&srv, 1, json!({})).await["result"]["state"],
        "unconfigured"
    );
    let agent = AgentId::from("persisted-assistant");
    let mut session =
        intent_services::test_support::fixtures::session(&agent, &WorkspaceId::chief());
    session.name = "Renamed conversation".into();
    session.metadata = Some(json!({"specialist":"chief-of-staff"}));
    srv.store.insert_agent_session(&session).await.unwrap();
    assert_eq!(
        resolve(&srv, 2, json!({})).await["result"],
        json!({"state":"ready","workspaceId":"__chief__","agentId":agent})
    );
    srv.store
        .delete_agent_session(&WorkspaceId::chief(), &agent)
        .await
        .unwrap();
    assert_eq!(
        resolve(&srv, 3, json!({"agentId":agent})).await["result"]["state"],
        "unavailable"
    );
}
