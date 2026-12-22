use serde_json::json;

use super::*;
use crate::nodes::{NodeArch, NodeOs};
use crate::placement::CapacityRefusal;

fn binding(head: &str, generation: u64) -> LeaseBinding {
    LeaseBinding {
        head_id: head.into(),
        node_id: "node-1".into(),
        lease_id: format!("lease-{generation}"),
        generation: NodeCounter(generation),
    }
}

#[test]
fn the_first_bind_from_any_head_is_accepted() {
    assert_eq!(
        LeaseBinding::decide("node-1", None, &binding("head", 1)),
        BindDecision::Accept
    );
}

#[test]
fn only_a_newer_generation_from_the_owning_head_rebinds() {
    let current = binding("head", 5);
    assert_eq!(
        LeaseBinding::decide("node-1", Some(&current), &binding("head", 6)),
        BindDecision::Accept
    );
    for generation in [1, 4, 5] {
        assert_eq!(
            LeaseBinding::decide("node-1", Some(&current), &binding("head", generation)),
            BindDecision::Stale {
                current: NodeCounter(5)
            },
            "generation {generation}"
        );
    }
    assert_eq!(
        LeaseBinding::decide("node-1", Some(&current), &binding("other-head", 99)),
        BindDecision::OtherHead
    );
}

#[test]
fn a_bind_for_another_node_is_refused() {
    let mut offered = binding("head", 1);
    offered.node_id = "node-2".into();
    assert_eq!(
        LeaseBinding::decide("node-1", None, &offered),
        BindDecision::WrongNode
    );
}

#[test]
fn head_dispatch_rejects_a_replaced_binding() {
    let old = binding("head", 1);
    let current = binding("head", 2);
    current.ensure_current(&current).unwrap();
    assert!(matches!(
        old.ensure_current(&current),
        Err(Error::InvalidParams(m)) if m == "node-link-stale"
    ));
    let mut other_lease = current.clone();
    other_lease.lease_id = "lease-x".into();
    assert!(other_lease.ensure_current(&current).is_err());
}

#[test]
fn the_binding_wire_shape_uses_decimal_string_generations() {
    let value = serde_json::to_value(binding("head", 7)).unwrap();
    assert_eq!(
        value,
        json!({ "headId": "head", "nodeId": "node-1", "leaseId": "lease-7", "generation": "7" })
    );
    assert!(serde_json::from_value::<LeaseBinding>(json!({
        "headId": "head", "nodeId": "node-1", "leaseId": "l", "generation": 7
    }))
    .is_err());
    assert!(serde_json::from_value::<LeaseBinding>(json!({
        "headId": "head", "nodeId": "node-1", "leaseId": "l", "generation": "7", "extra": 1
    }))
    .is_err());
}

#[test]
fn the_daemon_to_daemon_link_speaks_protocols_7_to_16() {
    // 7 adds the correlated stop acknowledgement. A protocol-6 peer cannot
    // send `stopAck`, so it never links: a backend must not take a stop as
    // confirmed by a machine that cannot confirm it. 8 adds the script
    // frames, 9 final stops, 10 the prepared checkout, 11 the user MCP
    // server proxies, 12 the machine's skills, 13 sub-agent checkouts, 14
    // agent secrets on the machine, 15 the backend's forge token, 16 reads
    // of an agent's checkout files, 17 sub-agent fetch through the backend,
    // 18 an orchestrator's quick actions on the machine, 19 workspace
    // homes, 20 run exit reasons, 21 the provider session `_meta`, 22 the
    // setup retry, 23 `forge` in a home, 24 the GitLab token and forge, 25
    // delegated node invites, 26 agent background workers, 27 steering a
    // running turn, 28 resending a steer whose answer was lost; a
    // protocol-7 peer still binds and runs agents.
    assert_eq!(NODE_LINK_PROTOCOLS, ProtocolRange { min: 7, max: 30 });
    assert_eq!(SCRIPT_SECRETS_PROTOCOL, 30);
    assert_eq!(PTY_TARGETS_PROTOCOL, 29);
    assert_eq!(STEERING_PROTOCOL, 27);
    assert_eq!(STEER_RESEND_PROTOCOL, 28);
    assert_eq!(SETUP_RETRY_PROTOCOL, 22);
    assert_eq!(HOME_FORGE_PROTOCOL, 23);
    assert_eq!(GITLAB_FORGE_PROTOCOL, 24);
    assert_eq!(NODE_INVITE_PROTOCOL, 25);
    assert_eq!(AGENT_WORKERS_PROTOCOL, 26);
    assert_eq!(ONE_SHOT_PROTOCOL, 18);
    assert_eq!(SCRIPT_PROTOCOL, 8);
    assert_eq!(FINAL_STOP_PROTOCOL, 9);
    assert_eq!(PREPARED_CHECKOUT_PROTOCOL, 10);
    assert_eq!(MCP_PROXY_PROTOCOL, 11);
    assert_eq!(CHECKOUT_FILES_PROTOCOL, 16);
    assert_eq!(SKILLS_PROTOCOL, 12);
    assert_eq!(SHARED_CHECKOUT_PROTOCOL, 13);
    assert_eq!(SECRETS_PROTOCOL, 14);
    assert_eq!(FORGE_TOKEN_PROTOCOL, 15);
    assert_eq!(CHECKOUT_FILES_PROTOCOL, 16);
    assert_eq!(FORGE_FETCH_PROTOCOL, 17);
    assert_eq!(HOMES_PROTOCOL, 19);
    assert_eq!(EXIT_REASON_PROTOCOL, 20);
    assert_eq!(SESSION_META_PROTOCOL, 21);
    assert!(offers_prepared_checkout());
    for version in 7..=21 {
        ensure_protocol(version).unwrap();
    }
    for peer in [0, 4, 5, 6, NODE_LINK_PROTOCOLS.max + 1] {
        assert!(matches!(
            ensure_protocol(peer),
            Err(Error::InvalidParams(m)) if m.starts_with("node-link-version-mismatch")
        ));
    }
}

#[test]
fn protocol_ranges_negotiate_the_highest_common_version() {
    let range = |min, max| ProtocolRange { min, max };
    assert_eq!(range(6, 8).highest_common(range(7, 9)), Some(8));
    assert_eq!(range(7, 9).highest_common(range(6, 8)), Some(8));
    assert_eq!(range(6, 6).highest_common(range(6, 9)), Some(6));
    assert_eq!(range(6, 7).highest_common(range(8, 9)), None);
    assert_eq!(range(8, 9).highest_common(range(6, 7)), None);
    assert_eq!(range(7, 6).highest_common(range(6, 7)), None, "empty range");
    assert!(range(6, 8).contains(7));
    assert!(!range(6, 8).contains(9));
    assert_eq!(range(6, 6).to_string(), "6");
    assert_eq!(range(6, 8).to_string(), "6-8");
    assert_eq!(
        serde_json::to_value(range(6, 8)).unwrap(),
        json!({ "min": 6, "max": 8 })
    );
    assert!(serde_json::from_value::<ProtocolRange>(json!({ "min": 6 })).is_err());
}

fn capabilities() -> MachineCapabilities {
    MachineCapabilities {
        resources: None,
        platform: AgentPlatform {
            os: NodeOs::Macos,
            arch: NodeArch::Aarch64,
        },
        intentd_version: "0.12.0".into(),
        capacity: MachineCapacity {
            running_agents: 1,
            agent_cap: 4,
            charged_memory_bytes: 1 << 30,
            memory_budget_bytes: Some(8 << 30),
            reclaimable_agents: 0,
            host_memory_short: None,
        },
        providers: vec![
            ProviderCapability::new("claude", ProviderStatus::SignedIn, ["opus", "sonnet"]),
            ProviderCapability::new("codex", ProviderStatus::CliMissing, Vec::<String>::new())
                .with_models_stale(true),
        ],
        disabled_providers: vec![],
        observed_at: "2026-10-30T00:00:00Z".into(),
        homes: None,
    }
}

/// The report as `docs/protocol/node-link.md` "Capabilities report" spells
/// it.
#[test]
fn the_capabilities_report_matches_the_documented_shape() {
    let canonical = json!({
        "platform": { "os": "macos", "arch": "aarch64" },
        "intentdVersion": "0.12.0",
        "capacity": {
            "runningAgents": 1,
            "agentCap": 4,
            "chargedMemoryBytes": 1_073_741_824_u64,
            "memoryBudgetBytes": 8_589_934_592_u64,
        },
        "providers": [
            { "id": "claude", "visible": true, "status": "signed-in",
              "models": ["opus", "sonnet"], "modelsStale": false },
            { "id": "codex", "visible": true, "status": "cli-missing",
              "models": [], "modelsStale": true },
        ],
        "observedAt": "2026-10-30T00:00:00Z",
    });
    assert_eq!(serde_json::to_value(capabilities()).unwrap(), canonical);
    assert_eq!(
        serde_json::from_value::<MachineCapabilities>(canonical).unwrap(),
        capabilities()
    );
    let mut with_efforts = capabilities();
    with_efforts.providers[0].model_effort_levels.insert(
        "opus".into(),
        vec!["low".into(), "medium".into(), "high".into()],
    );
    let serialized = serde_json::to_value(&with_efforts).unwrap();
    assert_eq!(
        serialized["providers"][0]["modelEffortLevels"],
        json!({ "opus": ["low", "medium", "high"] })
    );
    assert!(
        serialized["providers"][1]
            .get("modelEffortLevels")
            .is_none(),
        "empty modelEffortLevels is omitted"
    );
    assert_eq!(
        serde_json::from_value::<MachineCapabilities>(serialized).unwrap(),
        with_efforts
    );
    let mut unlimited = capabilities();
    unlimited.capacity.memory_budget_bytes = None;
    let value = serde_json::to_value(&unlimited).unwrap();
    assert!(
        value["capacity"].get("memoryBudgetBytes").is_none(),
        "absent when unlimited"
    );
    assert_eq!(
        serde_json::from_value::<MachineCapabilities>(value).unwrap(),
        unlimited
    );
}

#[test]
fn provider_capability_constructor_and_helpers_populate_expected_fields() {
    let from_slice: &[&str] = &["opus", "sonnet"];
    let cap = ProviderCapability::new("claude", ProviderStatus::SignedIn, from_slice);
    assert_eq!(cap.id, "claude");
    assert!(cap.visible);
    assert_eq!(cap.status, ProviderStatus::SignedIn);
    assert_eq!(cap.models, vec!["opus".to_owned(), "sonnet".to_owned()]);
    assert!(cap.model_labels.is_empty());
    assert!(cap.model_effort_levels.is_empty());
    assert!(!cap.models_stale);

    let customized =
        ProviderCapability::new("codex", ProviderStatus::CliMissing, Vec::<String>::new())
            .with_visible(false)
            .with_models_stale(true);
    assert_eq!(customized.id, "codex");
    assert!(!customized.visible);
    assert_eq!(customized.status, ProviderStatus::CliMissing);
    assert!(customized.models.is_empty());
    assert!(customized.models_stale);
}

/// `disabledProviders` names the providers switched off in the machine's
/// own settings; it is optional, so a report from an older machine (without
/// it) still decodes, with none disabled, and an empty list is omitted.
#[test]
fn disabled_providers_are_optional_and_omitted_when_empty() {
    let mut value = serde_json::to_value(capabilities()).unwrap();
    assert!(
        value.get("disabledProviders").is_none(),
        "omitted when empty"
    );
    assert_eq!(
        serde_json::from_value::<MachineCapabilities>(value.clone())
            .unwrap()
            .disabled_providers,
        Vec::<String>::new(),
        "an older machine's report"
    );
    value["disabledProviders"] = json!(["droid"]);
    let decoded = serde_json::from_value::<MachineCapabilities>(value.clone()).unwrap();
    assert_eq!(decoded.disabled_providers, ["droid"]);
    assert_eq!(serde_json::to_value(&decoded).unwrap(), value);
}

#[test]
fn every_provider_status_has_its_kebab_case_name() {
    for (status, name) in [
        (ProviderStatus::SignedIn, "signed-in"),
        (ProviderStatus::SignedOut, "signed-out"),
        (ProviderStatus::AuthFailed, "auth-failed"),
        (ProviderStatus::CliMissing, "cli-missing"),
        (ProviderStatus::PrerequisiteMissing, "prerequisite-missing"),
        (ProviderStatus::Unknown, "unknown"),
        (ProviderStatus::Disabled, "disabled"),
    ] {
        assert_eq!(serde_json::to_value(status).unwrap(), json!(name));
        assert_eq!(
            serde_json::from_value::<ProviderStatus>(json!(name)).unwrap(),
            status
        );
    }
}

#[test]
fn later_additions_within_a_version_decode_on_an_older_peer() {
    let status: ProviderStatus = serde_json::from_value(json!("rate-limited")).unwrap();
    assert_eq!(
        status,
        ProviderStatus::Unknown,
        "a newer status reads as unknown"
    );

    let mut hello = serde_json::to_value(LinkFrame::Hello(LinkHello {
        protocol: NODE_LINK_PROTOCOLS,
        intentd_version: "0.12.0".into(),
        binding: binding("head", 1),
        acked_seq: NodeCounter(0),
        lease_agents: Vec::new(),
        head_session: None,
        lease_homes: None,
    }))
    .unwrap();
    assert!(
        hello.get("leaseAgents").is_none(),
        "an empty leaseAgents is left out"
    );
    hello["futureOption"] = json!(true);
    assert!(matches!(
        serde_json::from_value::<LinkFrame>(hello).unwrap(),
        LinkFrame::Hello(_)
    ));

    let mut report = serde_json::to_value(capabilities()).unwrap();
    report["gpu"] = json!("m3");
    report["capacity"]["gpuSlots"] = json!(2);
    report["providers"][0]["quota"] = json!(3);
    assert_eq!(
        serde_json::from_value::<MachineCapabilities>(report.clone()).unwrap(),
        capabilities()
    );
    let reply = json!({ "type": "capabilitiesReply", "capabilities": report, "extra": 1 });
    assert!(matches!(
        LinkFrame::decode(reply.to_string().as_bytes()).unwrap(),
        LinkFrame::CapabilitiesReply { .. }
    ));

    let mut launch = serde_json::to_value(match &every_frame()[4] {
        frame @ LinkFrame::Launch(_) => frame.clone(),
        other => panic!("expected launch, got {other:?}"),
    })
    .unwrap();
    launch["futureOption"] = json!("x");
    assert!(matches!(
        serde_json::from_value::<LinkFrame>(launch).unwrap(),
        LinkFrame::Launch(_)
    ));
}

#[test]
fn protocol_6_launches_require_the_workspace_api_fields() {
    let launch = serde_json::to_value(&every_frame()[4]).unwrap();
    for field in ["agentFeatures", "isSubAgent", "baseCommit", "repoKey"] {
        let mut missing = launch.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(
            serde_json::from_value::<LinkFrame>(missing).is_err(),
            "{field} is required in protocol 6"
        );
    }
}

#[test]
fn the_binding_stays_strict() {
    let mut value = serde_json::to_value(binding("head", 1)).unwrap();
    value["extra"] = json!(1);
    assert!(serde_json::from_value::<LeaseBinding>(value).is_err());
}

fn frame_tag(frame: &LinkFrame) -> String {
    serde_json::to_value(frame).unwrap()["type"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// Golden: changing what an executor credential may send is a deliberate
/// security decision, so the list is spelled out here.
#[test]
fn executor_link_requests_golden() {
    assert_eq!(
        EXECUTOR_LINK_REQUESTS,
        [
            "ack",
            "cancel",
            "capabilities",
            "checkoutRead",
            "forgeToken",
            "heartbeat",
            "heartbeatReply",
            "hello",
            "homeCall",
            "homeCallCancel",
            "homeOpen",
            "homePush",
            "homeStop",
            "launch",
            "nodeInvite",
            "oneShot",
            "oneShotCancel",
            "prompt",
            "ptyAck",
            "ptyInput",
            "ptyKill",
            "ptyOpen",
            "ptyResize",
            "pushWip",
            "response",
            "scriptStart",
            "scriptStop",
            "secretForget",
            "secretList",
            "secretPut",
            "setupRetry",
            "skills",
            "steer",
            "stop",
            "workerStop",
        ]
    );
    let mut sorted = EXECUTOR_LINK_REQUESTS.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted, EXECUTOR_LINK_REQUESTS, "sorted and unique");
}

#[test]
fn every_frame_is_classified_for_executors_consistently_with_the_list() {
    let mut admitted = Vec::new();
    let mut refused = Vec::new();
    for frame in every_frame() {
        let tag = frame_tag(&frame);
        assert_eq!(
            frame.admitted_from_executor(),
            EXECUTOR_LINK_REQUESTS.contains(&tag.as_str()),
            "{tag}"
        );
        if frame.admitted_from_executor() {
            admitted.push(tag);
        } else {
            refused.push(tag);
        }
    }
    admitted.sort_unstable();
    admitted.dedup();
    assert_eq!(
        admitted, EXECUTOR_LINK_REQUESTS,
        "every listed frame exists"
    );
    refused.sort_unstable();
    refused.dedup();
    assert_eq!(
        refused,
        [
            "cancelRequest",
            "capabilitiesReply",
            "checkoutReadReply",
            "forgeTokenReply",
            "homeCallReply",
            "homeEvents",
            "homeOpenReply",
            "homePushReply",
            "homeStopAck",
            "journal",
            "nodeInviteReply",
            "oneShotReply",
            "ptyExited",
            "ptyOutput",
            "pushWipReply",
            "replayComplete",
            "request",
            "scriptExited",
            "scriptOutput",
            "scriptStarted",
            "secretReply",
            "setupOutput",
            "setupRetryReply",
            "skillsReply",
            "steerReply",
            "stopAck",
            "welcome",
            "workerStopReply",
        ]
    );
}

fn record(seq: u64, body: JournalBody) -> JournalRecord {
    JournalRecord {
        seq: NodeCounter(seq),
        owner: AgentId::new().into(),
        workspace_id: WorkspaceId::new(),
        turn_id: Some("turn-1".into()),
        recorded_at: "2026-10-27T00:00:00Z".into(),
        body,
    }
}

/// Every variant of [`LinkFrame`], paired with a compile-time exhaustive match
/// so adding a new variant fails compilation here until it is added to
/// [`sample_frame`] and covered by [`every_frame`].
macro_rules! link_frame_variants {
    ($($variant:ident $(($($tuple:tt)*))? $({$($brace:tt)*})?),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        enum LinkFrameVariant {
            $($variant),+
        }

        impl LinkFrameVariant {
            const ALL: &'static [Self] = &[$(Self::$variant),+];

            fn of(frame: &LinkFrame) -> Self {
                match frame {
                    $(LinkFrame::$variant $(($($tuple)*))? $({$($brace)*})? => Self::$variant),+
                }
            }
        }
    };
}

link_frame_variants! {
    Hello(_),
    Welcome(_),
    Heartbeat { .. },
    HeartbeatReply { .. },
    Launch(_),
    Prompt { .. },
    Cancel { .. },
    Stop { .. },
    StopAck { .. },
    Journal(_),
    Ack { .. },
    ReplayComplete { .. },
    Request(_),
    Response { .. },
    CancelRequest { .. },
    Capabilities,
    CapabilitiesReply { .. },
    ScriptStart(_),
    ScriptStop(_),
    ScriptStarted(_),
    ScriptOutput(_),
    ScriptExited(_),
    SetupOutput(_),
    Skills(_),
    SkillsReply(_),
    PushWip(_),
    PushWipReply(_),
    SecretPut(_),
    SecretForget(_),
    SecretList(_),
    SecretReply(_),
    ForgeToken(_),
    ForgeTokenReply(_),
    CheckoutRead(_),
    CheckoutReadReply(_),
    OneShot(_),
    OneShotCancel(_),
    OneShotReply(_),
    HomeOpen(_),
    HomeOpenReply(_),
    HomePush(_),
    HomePushReply(_),
    HomeStop(_),
    HomeStopAck(_),
    PtyOpen(_),
    PtyInput(_),
    PtyResize(_),
    PtyKill(_),
    PtyAck(_),
    PtyOutput(_),
    PtyExited(_),
    HomeCall(_),
    HomeCallCancel(_),
    HomeCallReply(_),
    HomeEvents(_),
    SetupRetry(_),
    SetupRetryReply(_),
    NodeInvite(_),
    NodeInviteReply(_),
    WorkerStop(_),
    WorkerStopReply(_),
    Steer(_),
    SteerReply(_),
}

fn sample_frame(variant: LinkFrameVariant, agent_id: &AgentId, request_id: LinkId) -> LinkFrame {
    match variant {
        LinkFrameVariant::Hello => LinkFrame::Hello(LinkHello {
            protocol: NODE_LINK_PROTOCOLS,
            intentd_version: "0.12.0".into(),
            binding: binding("head", 3),
            acked_seq: NodeCounter(10),
            lease_agents: Vec::new(),
            head_session: None,
            lease_homes: None,
        }),
        LinkFrameVariant::Welcome => LinkFrame::Welcome(LinkWelcome {
            protocol: 7,
            node_id: "node-1".into(),
            running_agents: vec![agent_id.clone()],
            capabilities: capabilities(),
            hosts: vec!["192.168.1.20".into()],
            tc_address: Some("mac-mini.tc".into()),
        }),
        LinkFrameVariant::Heartbeat => LinkFrame::Heartbeat { nonce: 1 },
        LinkFrameVariant::HeartbeatReply => LinkFrame::HeartbeatReply { nonce: 1 },
        LinkFrameVariant::Launch => LinkFrame::Launch(Box::new(LaunchCommand {
            agent_id: agent_id.clone(),
            workspace_id: WorkspaceId::new(),
            provider: "claude".into(),
            model: Some("opus".into()),
            reasoning_effort: None,
            base_commit: "base".into(),
            repo_key: "repo".into(),
            profile_env: Some(LaunchProfileEnv(json!({
                "providerRef": "claude-code@work",
                "fingerprint": "f1",
                "env": [{ "key": "CLAUDE_CONFIG_DIR", "value": "~/.claude-work" }],
            }))),
            agent_features: serde_json::json!({}),
            is_sub_agent: false,
            checkout: None,
            mcp_proxies: Vec::new(),
            compact_tool_descriptions: false,
            checkout_of: None,
            forge: None,
            forge_fetch: None,
            forge_fetch_modules: Vec::new(),
            forge_modules: Vec::new(),
            git_identity: None,
            new_machine: None,
            resumed_from_disk: false,
            load_recorded_session: None,
            harness_version: None,
            session_meta: None,
            warm: None,
            labels: LaunchLabels::default(),
        })),
        LinkFrameVariant::Prompt => LinkFrame::Prompt {
            agent_id: agent_id.clone(),
            turn_id: "turn-1".into(),
            prompt: vec![json!({ "type": "text", "text": "hi" })],
        },
        LinkFrameVariant::Cancel => LinkFrame::Cancel {
            agent_id: agent_id.clone(),
        },
        LinkFrameVariant::Stop => LinkFrame::Stop {
            agent_id: agent_id.clone(),
            stop_id: request_id,
            final_stop: false,
        },
        LinkFrameVariant::StopAck => LinkFrame::StopAck {
            stop_id: request_id,
            agent_id: agent_id.clone(),
            outcome: StopOutcome::Stopped,
            final_push: None,
        },
        LinkFrameVariant::Journal => LinkFrame::Journal(record(
            11,
            JournalBody::Notification {
                notification: json!({ "sessionId": "s", "update": {} }),
            },
        )),
        LinkFrameVariant::Ack => LinkFrame::Ack {
            seq: NodeCounter(13),
        },
        LinkFrameVariant::ReplayComplete => LinkFrame::ReplayComplete {
            through_seq: NodeCounter(13),
        },
        LinkFrameVariant::Request => LinkFrame::Request(LinkRequest {
            request_id,
            agent_id: agent_id.clone(),
            method: "note.list".into(),
            params: json!({}),
            timeout_ms: 30_000,
        }),
        LinkFrameVariant::Response => LinkFrame::Response {
            request_id,
            outcome: LinkOutcome::Ok(json!([])),
        },
        LinkFrameVariant::CancelRequest => LinkFrame::CancelRequest { request_id },
        LinkFrameVariant::Capabilities => LinkFrame::Capabilities,
        LinkFrameVariant::CapabilitiesReply => LinkFrame::CapabilitiesReply {
            capabilities: capabilities(),
        },
        LinkFrameVariant::ScriptStart => LinkFrame::ScriptStart(script_start()),
        LinkFrameVariant::ScriptStop => LinkFrame::ScriptStop(ScriptProcessRef {
            owner: AgentId::from("a1").into(),
            script_id: "s1".into(),
            spawn_id: "r1".into(),
        }),
        LinkFrameVariant::ScriptStarted => LinkFrame::ScriptStarted(ScriptStarted {
            owner: AgentId::from("a1").into(),
            script_id: "s1".into(),
            spawn_id: "r1".into(),
            pid: 4242,
        }),
        LinkFrameVariant::ScriptOutput => LinkFrame::ScriptOutput(ScriptOutput {
            owner: AgentId::from("a1").into(),
            script_id: "s1".into(),
            spawn_id: "r1".into(),
            seq: 0,
            data: "hello\n".into(),
        }),
        LinkFrameVariant::ScriptExited => LinkFrame::ScriptExited(ScriptExited {
            owner: AgentId::from("a1").into(),
            script_id: "s1".into(),
            spawn_id: "r1".into(),
            exit_code: Some(0),
            error: None,
            exit_reason: None,
        }),
        LinkFrameVariant::SetupOutput => LinkFrame::SetupOutput(SetupOutput {
            owner: AgentId::from("a1").into(),
            seq: 0,
            data: "installing deps\n".into(),
        }),
        LinkFrameVariant::Skills => LinkFrame::Skills(SkillsQuery {
            query_id: request_id,
        }),
        LinkFrameVariant::SkillsReply => LinkFrame::SkillsReply(SkillsReply {
            query_id: request_id,
            skills: vec![machine_skill("review", "user")],
        }),
        LinkFrameVariant::PushWip => LinkFrame::PushWip(PushWipRequest {
            request_id,
            agent_id: AgentId::from("a1"),
        }),
        LinkFrameVariant::PushWipReply => LinkFrame::PushWipReply(PushWipResult {
            request_id,
            agent_id: AgentId::from("a1"),
            outcome: FinalPush::Failed,
            error: Some("head refused the push".into()),
        }),
        LinkFrameVariant::SecretPut => LinkFrame::SecretPut(SecretPut {
            request_id,
            agent_id: AgentId::from("a1"),
            name: "API_KEY".into(),
            value: SecretValue::from("canary-agent-secret"),
        }),
        LinkFrameVariant::SecretForget => LinkFrame::SecretForget(SecretForget {
            request_id,
            agent_id: AgentId::from("a1"),
            name: Some("API_KEY".into()),
        }),
        LinkFrameVariant::SecretList => LinkFrame::SecretList(SecretList {
            request_id,
            agent_id: AgentId::from("a1"),
        }),
        LinkFrameVariant::SecretReply => LinkFrame::SecretReply(SecretReply {
            request_id,
            agent_id: AgentId::from("a1"),
            outcome: SecretOutcome::Ok,
            names: Some(vec!["API_KEY".into()]),
            forgotten: None,
            error: None,
        }),
        LinkFrameVariant::ForgeToken => LinkFrame::ForgeToken(ForgeToken {
            request_id,
            host: FORGE_HOST_GITHUB.into(),
            token: Some(SecretValue::from("canary-forge-token")),
        }),
        LinkFrameVariant::ForgeTokenReply => LinkFrame::ForgeTokenReply(ForgeTokenReply {
            request_id,
            outcome: SecretOutcome::Failed,
            error: Some(FORGE_TOKEN_INVALID.into()),
        }),
        LinkFrameVariant::CheckoutRead => LinkFrame::CheckoutRead(CheckoutRead {
            request_id,
            agent_id: AgentId::from("a1"),
            path: "out/report.txt".into(),
            offset: 0,
            length: 4 * 1024 * 1024,
            transfer_id: None,
        }),
        LinkFrameVariant::CheckoutReadReply => LinkFrame::CheckoutReadReply(CheckoutReadReply {
            request_id,
            agent_id: AgentId::from("a1"),
            outcome: CheckoutReadOutcome::Ok,
            piece: Some(CheckoutPiece {
                kind: CheckoutEntryKind::Directory,
                size: 3,
                offset: 0,
                data: "YWJj".into(),
                sha256: Some("ba7816bf".into()),
                transfer_id: "t1".into(),
                skipped: Some(2),
            }),
            error: None,
        }),
        LinkFrameVariant::OneShot => LinkFrame::OneShot(OneShot {
            request_id,
            operation: OneShotOperation::Complete,
            input: OneShotInput::Complete(OneShotCompleteInput {
                provider_id: "codex".into(),
                prompt: "canary-one-shot-prompt".into(),
                system_prompt: None,
                model: Some("gpt-5".into()),
                effort: Some(EffortCandidates {
                    requested: None,
                    saved: vec!["high".into()],
                }),
            }),
            profile_env: None,
            timeout_ms: 30_000,
        }),
        LinkFrameVariant::OneShotCancel => LinkFrame::OneShotCancel(OneShotCancel { request_id }),
        LinkFrameVariant::OneShotReply => LinkFrame::OneShotReply(OneShotReply::refused(
            request_id,
            OneShotOutcome::Unavailable,
            "no-capacity",
            "every adapter slot is busy",
        )),
        LinkFrameVariant::HomeOpen => LinkFrame::HomeOpen(home_open()),
        LinkFrameVariant::HomeOpenReply => LinkFrame::HomeOpenReply(HomeOpenReply {
            request_id,
            workspace_id: WorkspaceId::from("ws-1"),
            home_id: HomeId::from("home-1"),
            outcome: HomeOpenOutcome::Ready,
            error: None,
        }),
        LinkFrameVariant::HomePush => LinkFrame::HomePush(HomePush {
            request_id,
            workspace_id: WorkspaceId::from("ws-1"),
            home_id: HomeId::from("home-1"),
        }),
        LinkFrameVariant::HomePushReply => LinkFrame::HomePushReply(HomePushReply {
            request_id,
            workspace_id: WorkspaceId::from("ws-1"),
            home_id: HomeId::from("home-1"),
            outcome: HomePushOutcome::Pushed,
            head: Some("a".repeat(40)),
            wip: Some("b".repeat(40)),
            error: None,
        }),
        LinkFrameVariant::HomeStop => LinkFrame::HomeStop(HomeStop {
            stop_id: "stop-1".into(),
            workspace_id: WorkspaceId::from("ws-1"),
            home_id: HomeId::from("home-1"),
            reason: HomeStopReason::Moved,
            orphaned_at: Some("20261114T140107Z".into()),
        }),
        LinkFrameVariant::HomeStopAck => LinkFrame::HomeStopAck(HomeStopAck {
            stop_id: "stop-1".into(),
            workspace_id: WorkspaceId::from("ws-1"),
            home_id: HomeId::from("home-1"),
            outcome: HomeStopOutcome::Removed,
            orphaned: Some(HomeOrphaned {
                head: "a".repeat(40),
                wip: None,
            }),
        }),
        LinkFrameVariant::PtyOpen => LinkFrame::PtyOpen(PtyOpen {
            terminal_id: "t1".into(),
            workspace_id: WorkspaceId::from("ws-1"),
            home_id: Some(HomeId::from("home-1")),
            agent_id: None,
            machine: false,
            mode: PtyMode::Terminal,
            cwd: Some("src".into()),
            command: None,
            env: vec![PtyEnvVar {
                key: "TERM".into(),
                value: "xterm-256color".into(),
            }],
            cols: Some(80),
            rows: Some(24),
        }),
        LinkFrameVariant::PtyInput => LinkFrame::PtyInput(PtyInput {
            terminal_id: "t1".into(),
            data: "bHMK".into(),
        }),
        LinkFrameVariant::PtyResize => LinkFrame::PtyResize(PtyResize {
            terminal_id: "t1".into(),
            cols: 120,
            rows: 40,
        }),
        LinkFrameVariant::PtyKill => LinkFrame::PtyKill(PtyKill {
            terminal_id: "t1".into(),
        }),
        LinkFrameVariant::PtyAck => LinkFrame::PtyAck(PtyAck {
            terminal_id: "t1".into(),
            seq: 3,
        }),
        LinkFrameVariant::PtyOutput => LinkFrame::PtyOutput(PtyOutput {
            terminal_id: "t1".into(),
            seq: 3,
            data: "b2sK".into(),
            stream: Some(PtyStream::Stderr),
        }),
        LinkFrameVariant::PtyExited => LinkFrame::PtyExited(PtyExited {
            terminal_id: "t1".into(),
            exit_code: Some(0),
            error: None,
            exit_reason: None,
        }),
        LinkFrameVariant::HomeCall => LinkFrame::HomeCall(home_call()),
        LinkFrameVariant::HomeCallCancel => LinkFrame::HomeCallCancel(HomeCallCancel {
            request_id: LinkId::nil(),
        }),
        LinkFrameVariant::HomeCallReply => {
            LinkFrame::HomeCallReply(HomeCallReply::ok(LinkId::nil(), json!({ "content": "hi" })))
        }
        LinkFrameVariant::HomeEvents => LinkFrame::HomeEvents(home_events()),
        LinkFrameVariant::SetupRetry => LinkFrame::SetupRetry(SetupRetry {
            request_id,
            agent_id: AgentId::from("a1"),
            setup: SetupCommand {
                script: "pnpm install".into(),
                branch_name: "feat/x".into(),
                source_branch: "main".into(),
                timeout_secs: None,
            },
        }),
        LinkFrameVariant::SetupRetryReply => LinkFrame::SetupRetryReply(SetupRetryReply {
            request_id,
            agent_id: AgentId::from("a1"),
            outcome: SetupRetryOutcome::Refused,
            started_at: None,
            error: Some(format!("{}: not running", setup_retry_codes::NOT_RUNNING)),
        }),
        LinkFrameVariant::NodeInvite => LinkFrame::NodeInvite(NodeInviteRequest {
            request_id,
            label: Some("Transferred from desktop".into()),
        }),
        LinkFrameVariant::NodeInviteReply => LinkFrame::NodeInviteReply(NodeInviteReply {
            request_id,
            outcome: NodeInviteOutcome::Created,
            uri: Some(SecretValue::from("intent://node?canary-invite-secret")),
            error: None,
        }),
        LinkFrameVariant::WorkerStop => LinkFrame::WorkerStop(WorkerStop {
            request_id,
            agent_id: AgentId::from("a1"),
            connection_generation: "gen-1".into(),
            session_id: "sess-1".into(),
            async_task_id: "task-1".into(),
        }),
        LinkFrameVariant::WorkerStopReply => LinkFrame::WorkerStopReply(WorkerStopReply {
            request_id,
            stopped: true,
            error: None,
        }),
        LinkFrameVariant::Steer => LinkFrame::Steer(SteerRequest {
            request_id,
            agent_id: AgentId::from("a1"),
            prompt: vec![serde_json::json!({ "type": "text", "text": "also check the tests" })],
        }),
        LinkFrameVariant::SteerReply => LinkFrame::SteerReply(SteerReply {
            request_id,
            injected: false,
            error: Some("no running turn".into()),
        }),
    }
}

fn extra_frame_shapes(agent_id: &AgentId, request_id: LinkId) -> Vec<LinkFrame> {
    vec![
        LinkFrame::StopAck {
            stop_id: request_id,
            agent_id: agent_id.clone(),
            outcome: StopOutcome::NotRunning,
            final_push: None,
        },
        LinkFrame::Journal(record(
            12,
            JournalBody::TurnEnded {
                stop_reason: "end_turn".into(),
                error: None,
                usage: None,
                meta: None,
            },
        )),
        LinkFrame::Journal(record(
            13,
            JournalBody::Exited {
                exit_code: Some(1),
                error: Some("crashed".into()),
                failure: None,
            },
        )),
        LinkFrame::Response {
            request_id,
            outcome: LinkOutcome::Err(LinkRpcError {
                code: -32602,
                message: "invalid params: x".into(),
                data: Some(json!({ "code": "x" })),
            }),
        },
        LinkFrame::Journal(record(
            14,
            JournalBody::Skills {
                skills: vec![machine_skill("deploy", "project")],
            },
        )),
        LinkFrame::Journal(record(
            15,
            JournalBody::WorkerSession {
                connection_generation: "gen-1".into(),
                acp_session_id: "sess-1".into(),
                adapter_name: Some("@agentclientprotocol/claude-agent-acp".into()),
                adapter_version: Some("0.95.0".into()),
                negotiated: true,
            },
        )),
        LinkFrame::Journal(record(
            16,
            JournalBody::WorkerEvent {
                connection_generation: "gen-1".into(),
                session_id: Some("sess-1".into()),
                update: serde_json::json!({
                    "sessionUpdate": "async_task_spawned",
                    "asyncTaskId": "task-1",
                    "taskType": "shell",
                }),
                received_at_ms: 1000,
            },
        )),
        LinkFrame::Journal(record(17, JournalBody::Steering { supported: true })),
        LinkFrame::ForgeToken(ForgeToken {
            request_id,
            host: FORGE_HOST_GITHUB.into(),
            token: None,
        }),
        LinkFrame::CheckoutReadReply(CheckoutReadReply {
            request_id,
            agent_id: AgentId::from("a1"),
            outcome: CheckoutReadOutcome::Failed,
            piece: None,
            error: Some("file-pull-not-found: out/missing".into()),
        }),
        LinkFrame::NodeInviteReply(NodeInviteReply {
            request_id,
            outcome: NodeInviteOutcome::Refused,
            uri: None,
            error: Some(format!(
                "{}: runner is an orchestrator",
                node_invite_link_codes::ORCHESTRATOR_MODE
            )),
        }),
    ]
}

fn every_frame() -> Vec<LinkFrame> {
    let agent_id = AgentId::new();
    let request_id = LinkId::new_v4();
    let mut frames: Vec<LinkFrame> = LinkFrameVariant::ALL
        .iter()
        .map(|&variant| sample_frame(variant, &agent_id, request_id))
        .collect();
    frames.extend(extra_frame_shapes(&agent_id, request_id));
    frames
}

#[test]
fn every_frame_covers_every_link_frame_variant() {
    let agent_id = AgentId::new();
    let request_id = LinkId::new_v4();
    for &variant in LinkFrameVariant::ALL {
        let sample = sample_frame(variant, &agent_id, request_id);
        assert_eq!(
            LinkFrameVariant::of(&sample),
            variant,
            "sample_frame({variant:?}) returned the wrong LinkFrame variant"
        );
    }
    let covered: std::collections::HashSet<_> =
        every_frame().iter().map(LinkFrameVariant::of).collect();
    let missing: Vec<_> = LinkFrameVariant::ALL
        .iter()
        .copied()
        .filter(|variant| !covered.contains(variant))
        .collect();
    assert!(
        missing.is_empty(),
        "every_frame() is missing LinkFrame variants: {missing:?}"
    );
}

fn home_events() -> HomeEvents {
    HomeEvents {
        workspace_id: WorkspaceId::from("ws-1"),
        home_id: HomeId::from("home-1"),
        events: vec![HomeEvent {
            event_type: "file:changed".into(),
            data: json!({ "path": "src/main.rs", "relativePath": "src/main.rs", "action": "modify" }),
        }],
    }
}

/// `homeEvents` (nodeProtocol 19): a closed body on the script lane, from
/// the machine only, with no event data in `Debug`; an unknown event type
/// still decodes, so the backend drops that event and not the frame.
#[test]
fn home_events_wire_shape() {
    let frame = LinkFrame::HomeEvents(home_events());
    let value = serde_json::to_value(&frame).unwrap();
    assert_eq!(
        value,
        json!({
            "type": "homeEvents",
            "workspaceId": "ws-1",
            "homeId": "home-1",
            "events": [{
                "type": "file:changed",
                "data": { "path": "src/main.rs", "relativePath": "src/main.rs", "action": "modify" },
            }],
        })
    );
    assert_eq!(frame.channel(), LinkChannel::Script);
    assert_eq!(frame.min_protocol(), HOMES_PROTOCOL);
    assert!(!frame.admitted_from_executor());
    let mut extra = value.clone();
    extra["agentId"] = json!("a1");
    assert!(serde_json::from_value::<LinkFrame>(extra).is_err());
    let mut extra_event = value.clone();
    extra_event["events"][0]["seq"] = json!(1);
    assert!(serde_json::from_value::<LinkFrame>(extra_event).is_err());
    let mut unknown = value;
    unknown["events"][0]["type"] = json!("agent:stream:delta");
    assert!(serde_json::from_value::<LinkFrame>(unknown).is_ok());
    let mut secret = home_events();
    secret.events[0].data = json!({ "path": "canary-path" });
    assert!(!format!("{secret:?}").contains("canary"));
    let mut sorted = HOME_EVENT_TYPES.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), HOME_EVENT_TYPES.len(), "unique");
}

fn home_call() -> HomeCall {
    HomeCall {
        request_id: LinkId::nil(),
        workspace_id: WorkspaceId::from("ws-1"),
        home_id: HomeId::from("home-1"),
        method: "file.read".into(),
        params: json!({ "path": "src/main.rs" })
            .as_object()
            .cloned()
            .unwrap(),
        timeout_ms: 30_000,
    }
}

/// The home call frames (nodeProtocol 19): closed bodies on the rpc lane,
/// the call and its cancel from the backend only, and no params or result
/// in `Debug`.
#[test]
fn home_call_wire_shapes() {
    let call = serde_json::to_value(LinkFrame::HomeCall(home_call())).unwrap();
    assert_eq!(
        call,
        json!({
            "type": "homeCall",
            "requestId": LinkId::nil(),
            "workspaceId": "ws-1",
            "homeId": "home-1",
            "method": "file.read",
            "params": { "path": "src/main.rs" },
            "timeoutMs": 30000,
        })
    );
    let mut extra = call;
    extra["agentId"] = json!("a1");
    assert!(serde_json::from_value::<LinkFrame>(extra).is_err());
    let reply = serde_json::to_value(LinkFrame::HomeCallReply(HomeCallReply::err(
        LinkId::nil(),
        -32603,
        "home-reply-too-large: 9 MB".into(),
        Some(json!({ "code": HOME_REPLY_TOO_LARGE })),
    )))
    .unwrap();
    assert_eq!(
        reply,
        json!({
            "type": "homeCallReply",
            "requestId": LinkId::nil(),
            "outcome": "err",
            "error": {
                "code": -32603,
                "message": "home-reply-too-large: 9 MB",
                "data": { "code": "home-reply-too-large" },
            },
        })
    );
    let cancel = serde_json::to_value(LinkFrame::HomeCallCancel(HomeCallCancel {
        request_id: LinkId::nil(),
    }))
    .unwrap();
    assert_eq!(
        cancel,
        json!({ "type": "homeCallCancel", "requestId": LinkId::nil() })
    );
    let mut secret = home_call();
    secret
        .params
        .insert("content".into(), json!("canary-file-body"));
    assert!(!format!("{secret:?}").contains("canary"));
    let answered = HomeCallReply::ok(LinkId::nil(), json!({ "content": "canary-result" }));
    assert!(!format!("{answered:?}").contains("canary"));
    let mut sorted = HOME_METHODS.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted, HOME_METHODS, "sorted and unique");
    assert_eq!(HOME_METHODS.len(), 51);
}

fn home_open() -> HomeOpen {
    HomeOpen {
        request_id: LinkId::new_v4(),
        workspace_id: WorkspaceId::from("ws-1"),
        home_id: HomeId::from("home-1"),
        base_commit: "a".repeat(40),
        repo_key: "repo".into(),
        checkout: PreparedCheckout::default(),
        restore: Some(HomeRestore {
            head: "a".repeat(40),
            wip: None,
        }),
    }
}

/// nodeProtocol 19 on the wire: a journal record and a setup output name
/// exactly one owner, `checkoutOf` is a string for an agent and an object
/// for a home, and every home addition needs protocol 19.
#[test]
fn home_owners_round_trip_and_need_protocol_19() {
    let home = HomeRef {
        workspace_id: WorkspaceId::from("ws-1"),
        home_id: HomeId::from("home-1"),
    };
    let record = JournalRecord {
        seq: NodeCounter(3),
        owner: RecordOwner::Home(home.home_id.clone()),
        workspace_id: home.workspace_id.clone(),
        turn_id: None,
        recorded_at: "2026-11-12T00:00:00Z".into(),
        body: JournalBody::HomePushed {
            head: Some("a".repeat(40)),
            wip: None,
            rewritten: Some("c".repeat(40)),
        },
    };
    let wire = serde_json::to_value(&record).unwrap();
    assert_eq!(wire["homeId"], "home-1");
    assert!(wire.get("agentId").is_none(), "{wire}");
    assert_eq!(wire["body"]["kind"], "homePushed");
    assert_eq!(
        serde_json::from_value::<JournalRecord>(wire.clone()).unwrap(),
        record
    );
    let mut both = wire.clone();
    both["agentId"] = json!("agent-1");
    assert!(serde_json::from_value::<JournalRecord>(both).is_err());
    let mut neither = wire;
    neither.as_object_mut().unwrap().remove("homeId");
    assert!(serde_json::from_value::<JournalRecord>(neither).is_err());
    assert_eq!(LinkFrame::Journal(record).min_protocol(), HOMES_PROTOCOL);

    let output = SetupOutput {
        owner: CheckoutOwner::Home(home.clone()),
        seq: 0,
        data: "x".into(),
    };
    let wire = serde_json::to_value(&output).unwrap();
    assert_eq!(
        wire,
        json!({ "workspaceId": "ws-1", "homeId": "home-1", "seq": 0, "data": "x" })
    );
    assert_eq!(serde_json::from_value::<SetupOutput>(wire).unwrap(), output);
    assert!(serde_json::from_value::<SetupOutput>(
        json!({ "agentId": "a", "homeId": "home-1", "seq": 0, "data": "x" })
    )
    .is_err());
    assert!(serde_json::from_value::<SetupOutput>(
        json!({ "homeId": "home-1", "seq": 0, "data": "x" })
    )
    .is_err());
    assert_eq!(
        LinkFrame::SetupOutput(output).min_protocol(),
        HOMES_PROTOCOL
    );

    assert_eq!(
        serde_json::to_value(CheckoutOf::Agent(AgentId::from("owner"))).unwrap(),
        json!("owner")
    );
    assert_eq!(
        serde_json::from_value::<CheckoutOf>(json!({ "workspaceId": "ws-1", "homeId": "home-1" }))
            .unwrap(),
        CheckoutOf::Home(home.clone())
    );
    assert!(serde_json::from_value::<CheckoutOf>(
        json!({ "workspaceId": "ws-1", "homeId": "home-1", "extra": true })
    )
    .is_err());

    let mut hello = serde_json::to_value(LinkFrame::Hello(LinkHello {
        protocol: NODE_LINK_PROTOCOLS,
        intentd_version: "test".into(),
        binding: binding("head", 1),
        acked_seq: NodeCounter(0),
        lease_agents: Vec::new(),
        head_session: None,
        lease_homes: None,
    }))
    .unwrap();
    assert!(hello.get("leaseHomes").is_none(), "{hello}");
    hello["leaseHomes"] = json!([{ "workspaceId": "ws-1", "homeId": "home-1" }]);
    let LinkFrame::Hello(decoded) = serde_json::from_value(hello).unwrap() else {
        panic!("not a hello");
    };
    assert_eq!(decoded.lease_homes, Some(vec![home]));
}

/// The terminal frames (nodeProtocol 19): closed bodies, base64 data,
/// and an optional exec stream.
#[test]
fn pty_frame_wire_shapes() {
    let open = serde_json::to_value(LinkFrame::PtyOpen(PtyOpen {
        terminal_id: "t1".into(),
        workspace_id: WorkspaceId::from("ws-1"),
        home_id: Some(HomeId::from("home-1")),
        agent_id: None,
        machine: false,
        mode: PtyMode::Exec,
        cwd: None,
        command: Some("ls".into()),
        env: Vec::new(),
        cols: None,
        rows: None,
    }))
    .unwrap();
    assert_eq!(
        open,
        json!({ "type": "ptyOpen", "terminalId": "t1", "workspaceId": "ws-1", "homeId": "home-1", "mode": "exec", "command": "ls" })
    );
    let mut extra = open;
    extra["shell"] = json!("zsh");
    assert!(serde_json::from_value::<LinkFrame>(extra).is_err());
    let output = serde_json::to_value(LinkFrame::PtyOutput(PtyOutput {
        terminal_id: "t1".into(),
        seq: 0,
        data: "aGk=".into(),
        stream: None,
    }))
    .unwrap();
    assert_eq!(
        output,
        json!({ "type": "ptyOutput", "terminalId": "t1", "seq": 0, "data": "aGk=" })
    );
    let input = LinkFrame::PtyInput(PtyInput {
        terminal_id: "t1".into(),
        data: "c2VjcmV0".into(),
    });
    assert!(!format!("{input:?}").contains("c2VjcmV0"));
}

fn script_start() -> ScriptStartCommand {
    ScriptStartCommand {
        owner: AgentId::from("a1").into(),
        script_id: "s1".into(),
        spawn_id: "r1".into(),
        command: "npm test".into(),
        mode: crate::ScriptMode::Command,
        cwd: Some("web".into()),
        env: vec![ScriptEnvVar {
            key: "API_TOKEN".into(),
            value: "canary-script-secret".into(),
        }],
        secret_env: Vec::new(),
    }
}

#[test]
fn every_frame_round_trips_through_the_codec() {
    for frame in every_frame() {
        let bytes = frame.encode().unwrap();
        assert_eq!(LinkFrame::decode(&bytes).unwrap(), frame);
    }
}

#[test]
fn frames_are_routed_to_their_lane() {
    use LinkChannel::{Control, Journal, Rpc, Script};
    let mut by_tag = std::collections::BTreeMap::new();
    for frame in every_frame() {
        let tag = frame_tag(&frame);
        let channel = frame.channel();
        if let Some(prev) = by_tag.insert(tag.clone(), channel) {
            assert_eq!(prev, channel, "conflicting lanes for {tag}");
        }
    }
    let actual: Vec<(&str, LinkChannel)> = by_tag
        .iter()
        .map(|(tag, channel)| (tag.as_str(), *channel))
        .collect();
    assert_eq!(
        actual,
        [
            ("ack", Journal),
            ("cancel", Control),
            ("cancelRequest", Rpc),
            ("capabilities", Control),
            ("capabilitiesReply", Control),
            ("checkoutRead", Script),
            ("checkoutReadReply", Script),
            ("forgeToken", Control),
            ("forgeTokenReply", Control),
            ("heartbeat", Control),
            ("heartbeatReply", Control),
            ("hello", Control),
            ("homeCall", Rpc),
            ("homeCallCancel", Rpc),
            ("homeCallReply", Rpc),
            ("homeEvents", Script),
            ("homeOpen", Control),
            ("homeOpenReply", Control),
            ("homePush", Control),
            ("homePushReply", Control),
            ("homeStop", Control),
            ("homeStopAck", Control),
            ("journal", Journal),
            ("launch", Control),
            ("nodeInvite", Control),
            ("nodeInviteReply", Control),
            ("oneShot", Rpc),
            ("oneShotCancel", Rpc),
            ("oneShotReply", Rpc),
            ("prompt", Control),
            ("ptyAck", Control),
            ("ptyExited", Script),
            ("ptyInput", Control),
            ("ptyKill", Control),
            ("ptyOpen", Control),
            ("ptyOutput", Script),
            ("ptyResize", Control),
            ("pushWip", Control),
            ("pushWipReply", Control),
            ("replayComplete", Journal),
            ("request", Rpc),
            ("response", Rpc),
            ("scriptExited", Script),
            ("scriptOutput", Script),
            ("scriptStart", Script),
            ("scriptStarted", Script),
            ("scriptStop", Script),
            ("secretForget", Control),
            ("secretList", Control),
            ("secretPut", Control),
            ("secretReply", Control),
            ("setupOutput", Script),
            ("setupRetry", Control),
            ("setupRetryReply", Control),
            ("skills", Control),
            ("skillsReply", Control),
            ("steer", Control),
            ("steerReply", Control),
            ("stop", Control),
            ("stopAck", Control),
            ("welcome", Control),
            ("workerStop", Control),
            ("workerStopReply", Control),
        ]
    );
}

#[test]
fn frame_wire_shapes_are_tagged_camel_case() {
    let ack = serde_json::to_value(LinkFrame::Ack {
        seq: NodeCounter(3),
    })
    .unwrap();
    assert_eq!(ack, json!({ "type": "ack", "seq": "3" }));
    let replay = serde_json::to_value(LinkFrame::ReplayComplete {
        through_seq: NodeCounter(3),
    })
    .unwrap();
    assert_eq!(
        replay,
        json!({ "type": "replayComplete", "throughSeq": "3" })
    );
    let journal = serde_json::to_value(LinkFrame::Journal(record(
        1,
        JournalBody::TurnEnded {
            stop_reason: "cancelled".into(),
            error: None,
            usage: None,
            meta: None,
        },
    )))
    .unwrap();
    assert_eq!(journal["type"], "journal");
    assert_eq!(journal["seq"], "1");
    assert_eq!(
        journal["body"],
        json!({ "kind": "turnEnded", "stopReason": "cancelled" })
    );
    let with_usage = json!({
        "kind": "turnEnded",
        "stopReason": "end_turn",
        "usage": { "totalTokens": 3, "inputTokens": 2, "outputTokens": 1 },
        "meta": { "usage": { "inputTokens": 2 } }
    });
    let body: JournalBody = serde_json::from_value(with_usage.clone()).unwrap();
    assert_eq!(
        body,
        JournalBody::TurnEnded {
            stop_reason: "end_turn".into(),
            error: None,
            usage: Some(json!({ "totalTokens": 3, "inputTokens": 2, "outputTokens": 1 })),
            meta: Some(json!({ "usage": { "inputTokens": 2 } })),
        }
    );
    assert_eq!(serde_json::to_value(&body).unwrap(), with_usage);
}

#[test]
fn stop_and_stop_ack_wire_shapes() {
    let agent_id = AgentId::new();
    let stop_id = StopId::new_v4();
    assert_eq!(
        serde_json::to_value(LinkFrame::Stop {
            agent_id: agent_id.clone(),
            stop_id,
            final_stop: false,
        })
        .unwrap(),
        json!({ "type": "stop", "agentId": agent_id.0, "stopId": stop_id.to_string() })
    );
    for (outcome, wire) in [
        (StopOutcome::Stopped, "stopped"),
        (StopOutcome::NotRunning, "not-running"),
    ] {
        assert_eq!(
            serde_json::to_value(LinkFrame::StopAck {
                stop_id,
                agent_id: agent_id.clone(),
                outcome,
                final_push: None,
            })
            .unwrap(),
            json!({
                "type": "stopAck",
                "stopId": stop_id.to_string(),
                "agentId": agent_id.0,
                "outcome": wire,
            })
        );
    }
    // nodeProtocol 9: a final stop and its acknowledgement's push report.
    let final_stop = serde_json::to_value(LinkFrame::Stop {
        agent_id: agent_id.clone(),
        stop_id,
        final_stop: true,
    })
    .unwrap();
    assert_eq!(
        final_stop,
        json!({ "type": "stop", "agentId": agent_id.0, "stopId": stop_id.to_string(), "final": true })
    );
    assert!(matches!(
        LinkFrame::decode(final_stop.to_string().as_bytes()).unwrap(),
        LinkFrame::Stop {
            final_stop: true,
            ..
        }
    ));
    for (push, wire) in [
        (FinalPush::Pushed, "pushed"),
        (FinalPush::Failed, "failed"),
        (FinalPush::Skipped, "skipped"),
    ] {
        let ack = LinkFrame::StopAck {
            stop_id,
            agent_id: agent_id.clone(),
            outcome: StopOutcome::Stopped,
            final_push: Some(push),
        };
        let value = serde_json::to_value(&ack).unwrap();
        assert_eq!(value["finalPush"], wire);
        assert_eq!(
            LinkFrame::decode(value.to_string().as_bytes()).unwrap(),
            ack
        );
    }
    let hello = LinkHello {
        protocol: NODE_LINK_PROTOCOLS,
        intentd_version: "0.12.0".into(),
        binding: binding("head", 1),
        acked_seq: NodeCounter(0),
        lease_agents: vec![agent_id.clone()],
        head_session: None,
        lease_homes: None,
    };
    let value = serde_json::to_value(LinkFrame::Hello(hello.clone())).unwrap();
    assert_eq!(value["leaseAgents"], json!([agent_id.0]));
    assert_eq!(
        LinkFrame::decode(value.to_string().as_bytes()).unwrap(),
        LinkFrame::Hello(hello)
    );
    // Protocol 7 requires the stop id: a stop without one is malformed.
    assert!(LinkFrame::decode(
        json!({ "type": "stop", "agentId": agent_id.0 })
            .to_string()
            .as_bytes()
    )
    .is_err());
    assert!(LinkFrame::decode(
        json!({ "type": "stop", "agentId": agent_id.0, "stopId": "not-a-uuid" })
            .to_string()
            .as_bytes()
    )
    .is_err());
    assert!(LinkFrame::decode(
        json!({ "type": "stopAck", "stopId": stop_id.to_string(), "agentId": agent_id.0, "outcome": "notRunning" })
            .to_string()
            .as_bytes()
    )
    .is_err());
}

#[test]
fn malformed_and_unknown_frames_reject() {
    for raw in [
        r#"{"type":"teleport"}"#,
        r#"{"seq":"1"}"#,
        r#"{"type":"ack","seq":1}"#,
        r#"{"type":"ack","seq":"01"}"#,
        "not json",
    ] {
        assert!(
            matches!(
                LinkFrame::decode(raw.as_bytes()),
                Err(Error::InvalidParams(m)) if m.starts_with("node-link-frame-invalid")
            ),
            "{raw}"
        );
    }
}

#[test]
fn oversized_frames_reject_both_ways() {
    let big = vec![b' '; MAX_FRAME_BYTES + 1];
    assert!(matches!(
        LinkFrame::decode(&big),
        Err(Error::InvalidParams(m)) if m.starts_with("node-link-frame-too-large")
    ));
    let frame = LinkFrame::Prompt {
        agent_id: AgentId::new(),
        turn_id: "t".into(),
        prompt: vec![json!("x".repeat(MAX_FRAME_BYTES))],
    };
    assert!(matches!(
        frame.encode(),
        Err(Error::InvalidParams(m)) if m.starts_with("node-link-frame-too-large")
    ));
}

#[test]
fn journal_ingest_order_is_contiguous_and_dedupes_replays() {
    let classify = |acked, seq| JournalOrder::classify(NodeCounter(acked), NodeCounter(seq));
    assert_eq!(classify(0, 1), JournalOrder::Next);
    assert_eq!(classify(41, 42), JournalOrder::Next);
    assert_eq!(classify(42, 42), JournalOrder::Duplicate);
    assert_eq!(classify(42, 7), JournalOrder::Duplicate);
    assert_eq!(classify(42, 44), JournalOrder::Gap);
    assert_eq!(classify(u64::MAX, u64::MAX), JournalOrder::Duplicate);
}

#[test]
fn launch_profile_env_never_debug_renders_its_values() {
    let command = LaunchCommand {
        agent_id: AgentId::from("a1"),
        workspace_id: WorkspaceId::from("ws-1"),
        provider: "codex".into(),
        model: None,
        reasoning_effort: None,
        base_commit: "base".into(),
        repo_key: "repo".into(),
        agent_features: json!({}),
        is_sub_agent: false,
        profile_env: Some(LaunchProfileEnv(json!({
            "providerRef": "codex@work",
            "fingerprint": "f1",
            "env": [{ "key": "CODEX_ACCESS_TOKEN", "value": "canary-secret-7f3a" }],
        }))),
        checkout: None,
        mcp_proxies: Vec::new(),
        compact_tool_descriptions: false,
        checkout_of: None,
        forge: None,
        forge_fetch: None,
        forge_fetch_modules: Vec::new(),
        forge_modules: Vec::new(),
        git_identity: None,
        new_machine: None,
        resumed_from_disk: false,
        load_recorded_session: None,
        harness_version: None,
        session_meta: None,
        warm: None,
        labels: LaunchLabels::default(),
    };
    let rendered = format!(
        "{command:?} {:?}",
        LinkFrame::Launch(Box::new(command.clone()))
    );
    assert!(!rendered.contains("canary-secret-7f3a"), "{rendered}");
    assert!(rendered.contains("<redacted>"), "{rendered}");
    let wire = serde_json::to_value(LinkFrame::Launch(Box::new(command))).unwrap();
    assert_eq!(
        wire["profileEnv"]["env"][0]["value"], "canary-secret-7f3a",
        "the overlay itself crosses the authenticated link"
    );
}

#[test]
fn launch_without_a_profile_omits_profile_env() {
    let command = LaunchCommand {
        agent_id: AgentId::from("a1"),
        workspace_id: WorkspaceId::from("ws-1"),
        provider: "codex".into(),
        model: None,
        reasoning_effort: None,
        base_commit: "base".into(),
        repo_key: "repo".into(),
        agent_features: json!({}),
        is_sub_agent: false,
        profile_env: None,
        checkout: None,
        mcp_proxies: Vec::new(),
        compact_tool_descriptions: false,
        checkout_of: None,
        forge: None,
        forge_fetch: None,
        forge_fetch_modules: Vec::new(),
        forge_modules: Vec::new(),
        git_identity: None,
        new_machine: None,
        resumed_from_disk: false,
        load_recorded_session: None,
        harness_version: None,
        session_meta: None,
        warm: None,
        labels: LaunchLabels::default(),
    };
    let wire = serde_json::to_value(&command).unwrap();
    assert!(wire.get("profileEnv").is_none(), "{wire}");
    assert!(wire.get("checkout").is_none(), "{wire}");
}

/// nodeProtocol 10's `checkout` member: closed objects, the pins in
/// order, `setup` absent when there is no script; a launch without it
/// (protocol 7 to 9) still decodes.
#[test]
fn a_prepared_checkout_matches_the_documented_wire_shape() {
    let wire = json!({
        "submodules": [
            { "path": "a", "name": "a", "commit": "c1", "moduleKey": "repo-1" },
            { "path": "a/b", "name": "b", "commit": "c2", "moduleKey": "repo-2" },
        ],
    });
    let checkout: PreparedCheckout = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(checkout.submodules[1].path, "a/b");
    assert_eq!(checkout.submodules[1].module_key, "repo-2");
    assert_eq!(checkout.setup, None);
    assert_eq!(serde_json::to_value(&checkout).unwrap(), wire);
    let setup = json!({
        "submodules": [],
        "setup": { "script": "make", "branchName": "feat/x", "sourceBranch": "main", "timeoutSecs": 60 },
    });
    let checkout: PreparedCheckout = serde_json::from_value(setup.clone()).unwrap();
    assert_eq!(checkout.setup.as_ref().unwrap().timeout_secs, Some(60));
    assert_eq!(serde_json::to_value(&checkout).unwrap(), setup);
    for open in [
        json!({ "submodules": [], "extra": 1 }),
        json!({ "submodules": [{ "path": "a", "name": "a", "commit": "c", "moduleKey": "k", "url": "x" }] }),
        json!({ "submodules": [], "setup": { "script": "s", "branchName": "b", "sourceBranch": "m", "env": {} } }),
    ] {
        assert!(
            serde_json::from_value::<PreparedCheckout>(open.clone()).is_err(),
            "{open}"
        );
    }
    let old = json!({
        "agentId": "a1", "workspaceId": "ws-1", "provider": "codex", "baseCommit": "base",
        "repoKey": "repo", "agentFeatures": {}, "isSubAgent": false,
    });
    assert_eq!(
        serde_json::from_value::<LaunchCommand>(old)
            .unwrap()
            .checkout,
        None
    );
}

/// The executor frames of `docs/protocol/node-link.md`: an empty
/// `capabilities` request, a `capabilitiesReply`, and the welcome's routes.
#[test]
fn executor_frames_match_the_documented_wire_shapes() {
    let request = json!({ "type": "capabilities" });
    assert_eq!(
        serde_json::to_value(LinkFrame::Capabilities).unwrap(),
        request
    );
    assert_eq!(
        LinkFrame::decode(request.to_string().as_bytes()).unwrap(),
        LinkFrame::Capabilities
    );
    let reply = serde_json::to_value(LinkFrame::CapabilitiesReply {
        capabilities: capabilities(),
    })
    .unwrap();
    assert_eq!(reply["type"], "capabilitiesReply");
    assert_eq!(reply["capabilities"]["capacity"]["agentCap"], 4);

    let welcome = serde_json::to_value(&every_frame()[1]).unwrap();
    assert_eq!(welcome["type"], "welcome");
    assert_eq!(welcome["protocol"], 7);
    assert_eq!(welcome["hosts"], json!(["192.168.1.20"]));
    assert_eq!(welcome["tcAddress"], "mac-mini.tc");
    let mut no_tailcat = welcome.clone();
    no_tailcat.as_object_mut().unwrap().remove("tcAddress");
    match serde_json::from_value::<LinkFrame>(no_tailcat).unwrap() {
        LinkFrame::Welcome(welcome) => assert_eq!(welcome.tc_address, None),
        other => panic!("expected welcome, got {other:?}"),
    }
}

/// `exited.failure` as `docs/protocol/node-link.md` "Capacity refusal on
/// the wire" spells it: an optional structured failure whose `data` is the
/// closed capacity refusal.
#[test]
fn exited_carries_the_documented_capacity_failure() {
    let canonical = json!({
        "kind": "exited",
        "error": "node-capacity: this machine is running 4 of 4 agents",
        "failure": {
            "code": "node-capacity",
            "data": { "limit": "count", "runningAgents": 4, "agentCap": 4 },
        },
    });
    let body: JournalBody = serde_json::from_value(canonical.clone()).unwrap();
    assert_eq!(
        body,
        JournalBody::Exited {
            exit_code: None,
            error: Some("node-capacity: this machine is running 4 of 4 agents".into()),
            failure: Some(ExitFailure {
                code: "node-capacity".into(),
                data: Some(CapacityRefusal::Count {
                    running_agents: 4,
                    agent_cap: 4,
                }),
            }),
        }
    );
    assert_eq!(serde_json::to_value(&body).unwrap(), canonical);

    let mut open_data = canonical.clone();
    open_data["failure"]["data"]["note"] = json!("x");
    assert!(
        serde_json::from_value::<JournalBody>(open_data).is_err(),
        "the capacity refusal is closed"
    );

    let plain = json!({ "kind": "exited", "exitCode": 1 });
    assert!(matches!(
        serde_json::from_value::<JournalBody>(plain).unwrap(),
        JournalBody::Exited { failure: None, .. }
    ));
}

/// The script frames of `docs/protocol/node-link.md` "Saved scripts
/// (nodeProtocol 8)": camelCase members, closed bodies.
#[test]
fn script_frames_match_the_documented_wire_shapes() {
    assert_eq!(
        serde_json::to_value(LinkFrame::ScriptStart(script_start())).unwrap(),
        json!({
            "type": "scriptStart",
            "agentId": "a1",
            "scriptId": "s1",
            "spawnId": "r1",
            "command": "npm test",
            "mode": "command",
            "cwd": "web",
            "env": [{ "key": "API_TOKEN", "value": "canary-script-secret" }],
        })
    );
    let bare = ScriptStartCommand {
        cwd: None,
        env: Vec::new(),
        mode: crate::ScriptMode::Service,
        ..script_start()
    };
    let wire = serde_json::to_value(LinkFrame::ScriptStart(bare)).unwrap();
    assert!(
        wire.get("cwd").is_none() && wire.get("env").is_none(),
        "{wire}"
    );
    assert_eq!(wire["mode"], "service");
    assert_eq!(
        serde_json::to_value(LinkFrame::ScriptStop(ScriptProcessRef {
            owner: AgentId::from("a1").into(),
            script_id: "s1".into(),
            spawn_id: "r1".into(),
        }))
        .unwrap(),
        json!({ "type": "scriptStop", "agentId": "a1", "scriptId": "s1", "spawnId": "r1" })
    );
    assert_eq!(
        serde_json::to_value(sample_frame(
            LinkFrameVariant::ScriptStarted,
            &AgentId::new(),
            LinkId::new_v4(),
        ))
        .unwrap(),
        json!({ "type": "scriptStarted", "agentId": "a1", "scriptId": "s1", "spawnId": "r1", "pid": 4242 })
    );
    assert_eq!(
        serde_json::to_value(sample_frame(
            LinkFrameVariant::ScriptOutput,
            &AgentId::new(),
            LinkId::new_v4(),
        ))
        .unwrap(),
        json!({ "type": "scriptOutput", "agentId": "a1", "scriptId": "s1", "spawnId": "r1", "seq": 0, "data": "hello\n" })
    );
    assert_eq!(
        serde_json::to_value(sample_frame(
            LinkFrameVariant::ScriptExited,
            &AgentId::new(),
            LinkId::new_v4(),
        ))
        .unwrap(),
        json!({ "type": "scriptExited", "agentId": "a1", "scriptId": "s1", "spawnId": "r1", "exitCode": 0 })
    );
    let refused = LinkFrame::ScriptExited(ScriptExited {
        owner: AgentId::from("a1").into(),
        script_id: "s1".into(),
        spawn_id: "r1".into(),
        exit_code: None,
        error: Some("node-script-invalid-cwd: /etc".into()),
        exit_reason: None,
    });
    assert_eq!(
        serde_json::to_value(refused).unwrap(),
        json!({ "type": "scriptExited", "agentId": "a1", "scriptId": "s1", "spawnId": "r1", "error": "node-script-invalid-cwd: /etc" })
    );
}

#[test]
fn script_frame_bodies_are_closed() {
    for raw in [
        json!({ "type": "scriptStop", "agentId": "a1", "scriptId": "s1", "spawnId": "r1", "extra": 1 }),
        json!({ "type": "scriptStop", "agentId": "a1", "scriptId": "s1" }),
        json!({ "type": "scriptStop", "scriptId": "s1", "spawnId": "r1" }),
        json!({ "type": "scriptExited", "scriptId": "s1", "spawnId": "r1", "exitCode": 0 }),
        json!({ "type": "scriptStarted", "agentId": "a1", "scriptId": "s1", "spawnId": "r1", "pid": "1" }),
        json!({ "type": "scriptOutput", "agentId": "a1", "scriptId": "s1", "spawnId": "r1", "seq": 0, "data": "x", "more": true }),
        json!({ "type": "scriptExited", "agentId": "a1", "scriptId": "s1", "spawnId": "r1", "exitCode": "0" }),
        json!({ "type": "scriptStart", "agentId": "a1", "scriptId": "s1", "spawnId": "r1", "command": "x", "mode": "daemon" }),
        json!({ "type": "scriptStart", "agentId": "a1", "scriptId": "s1", "spawnId": "r1", "command": "x", "mode": "command", "autoStart": true }),
        json!({ "type": "scriptStart", "agentId": "a1", "scriptId": "s1", "spawnId": "r1", "command": "x", "mode": "command", "env": [{ "key": "A", "value": "b", "secret": true }] }),
    ] {
        assert!(
            LinkFrame::decode(raw.to_string().as_bytes()).is_err(),
            "{raw}"
        );
    }
}

#[test]
fn script_env_never_debug_renders_its_values() {
    let frame = LinkFrame::ScriptStart(script_start());
    let rendered = format!("{frame:?}");
    assert!(!rendered.contains("canary-script-secret"), "{rendered}");
    assert!(rendered.contains("API_TOKEN"), "{rendered}");
}

#[test]
fn script_frames_need_protocol_8_skills_frames_12_and_push_frames_13() {
    for frame in every_frame() {
        let script = matches!(frame.channel(), LinkChannel::Script);
        let skills = matches!(
            &frame,
            LinkFrame::Skills(_)
                | LinkFrame::SkillsReply(_)
                | LinkFrame::Journal(JournalRecord {
                    body: JournalBody::Skills { .. },
                    ..
                })
        );
        let push = matches!(frame, LinkFrame::PushWip(_) | LinkFrame::PushWipReply(_));
        let secret = matches!(
            frame,
            LinkFrame::SecretPut(_)
                | LinkFrame::SecretForget(_)
                | LinkFrame::SecretList(_)
                | LinkFrame::SecretReply(_)
        );
        let forge = matches!(
            frame,
            LinkFrame::ForgeToken(_) | LinkFrame::ForgeTokenReply(_)
        );
        let checkout = matches!(
            frame,
            LinkFrame::CheckoutRead(_) | LinkFrame::CheckoutReadReply(_)
        );
        let one_shot = matches!(
            frame,
            LinkFrame::OneShot(_) | LinkFrame::OneShotCancel(_) | LinkFrame::OneShotReply(_)
        );
        let home = matches!(
            frame,
            LinkFrame::HomeOpen(_)
                | LinkFrame::HomeOpenReply(_)
                | LinkFrame::HomePush(_)
                | LinkFrame::HomePushReply(_)
                | LinkFrame::HomeStop(_)
                | LinkFrame::HomeStopAck(_)
                | LinkFrame::PtyOpen(_)
                | LinkFrame::PtyInput(_)
                | LinkFrame::PtyResize(_)
                | LinkFrame::PtyKill(_)
                | LinkFrame::PtyAck(_)
                | LinkFrame::PtyOutput(_)
                | LinkFrame::PtyExited(_)
                | LinkFrame::HomeCall(_)
                | LinkFrame::HomeCallCancel(_)
                | LinkFrame::HomeCallReply(_)
                | LinkFrame::HomeEvents(_)
        );
        let setup_output = matches!(frame, LinkFrame::SetupOutput(_));
        let retry = matches!(
            frame,
            LinkFrame::SetupRetry(_) | LinkFrame::SetupRetryReply(_)
        );
        let node_invite = matches!(
            frame,
            LinkFrame::NodeInvite(_) | LinkFrame::NodeInviteReply(_)
        );
        let worker = matches!(
            frame,
            LinkFrame::WorkerStop(_) | LinkFrame::WorkerStopReply(_)
        ) || matches!(
            frame,
            LinkFrame::Journal(ref record)
                if matches!(
                    record.body,
                    JournalBody::WorkerSession { .. } | JournalBody::WorkerEvent { .. }
                )
        );
        let steer = matches!(frame, LinkFrame::Steer(_) | LinkFrame::SteerReply(_))
            || matches!(
                frame,
                LinkFrame::Journal(ref record) if matches!(record.body, JournalBody::Steering { .. })
            );
        let expected = if steer {
            STEERING_PROTOCOL
        } else if worker {
            AGENT_WORKERS_PROTOCOL
        } else if node_invite {
            NODE_INVITE_PROTOCOL
        } else if retry {
            SETUP_RETRY_PROTOCOL
        } else if home {
            HOMES_PROTOCOL
        } else if one_shot {
            ONE_SHOT_PROTOCOL
        } else if checkout {
            CHECKOUT_FILES_PROTOCOL
        } else if forge {
            FORGE_TOKEN_PROTOCOL
        } else if secret {
            SECRETS_PROTOCOL
        } else if push {
            SHARED_CHECKOUT_PROTOCOL
        } else if skills {
            12
        } else if setup_output {
            PREPARED_CHECKOUT_PROTOCOL
        } else if script {
            8
        } else {
            7
        };
        assert_eq!(frame.min_protocol(), expected, "{}", frame_tag(&frame));
    }
}

/// The wire shapes of the setup retry frames (`node-link.md` § Setup
/// retry): closed bodies, `outcome` in camelCase, optional members omitted.
#[test]
fn setup_retry_frames_have_the_documented_shape() {
    let id = LinkId::new_v4();
    let retry = LinkFrame::SetupRetry(SetupRetry {
        request_id: id,
        agent_id: AgentId::from("a1"),
        setup: SetupCommand {
            script: "make".into(),
            branch_name: "b".into(),
            source_branch: "main".into(),
            timeout_secs: Some(60),
        },
    });
    assert_eq!(
        serde_json::to_value(&retry).unwrap(),
        json!({
            "type": "setupRetry",
            "requestId": id,
            "agentId": "a1",
            "setup": { "script": "make", "branchName": "b", "sourceBranch": "main", "timeoutSecs": 60 },
        })
    );
    let started = LinkFrame::SetupRetryReply(SetupRetryReply {
        request_id: id,
        agent_id: AgentId::from("a1"),
        outcome: SetupRetryOutcome::Started,
        started_at: Some("2026-01-01T00:00:00Z".into()),
        error: None,
    });
    assert_eq!(
        serde_json::to_value(&started).unwrap(),
        json!({
            "type": "setupRetryReply",
            "requestId": id,
            "agentId": "a1",
            "outcome": "started",
            "startedAt": "2026-01-01T00:00:00Z",
        })
    );
    let unknown = json!({
        "type": "setupRetry",
        "requestId": id,
        "agentId": "a1",
        "setup": { "script": "make", "branchName": "b", "sourceBranch": "main" },
        "extra": true,
    });
    assert!(serde_json::from_value::<LinkFrame>(unknown).is_err());
    assert!(retry.admitted_from_executor());
    assert!(!started.admitted_from_executor());
}

fn machine_skill(name: &str, scope: &str) -> MachineSkill {
    MachineSkill {
        name: name.into(),
        description: format!("{name} things"),
        location: format!("/Users/me/.claude/skills/{name}/SKILL.md"),
        resource_directory: None,
        scope: scope.into(),
        allowed_tools: None,
        compatibility: None,
    }
}

/// The wire shapes of the skills frames and journal body (`node-link.md`
/// § Skills on the machine).
#[test]
fn skills_frames_and_journal_body_have_the_documented_shape() {
    let id = LinkId::new_v4();
    let query = LinkFrame::Skills(SkillsQuery { query_id: id });
    assert_eq!(
        serde_json::to_value(&query).unwrap(),
        json!({ "type": "skills", "queryId": id })
    );
    let reply = LinkFrame::SkillsReply(SkillsReply {
        query_id: id,
        skills: vec![machine_skill("review", "user")],
    });
    assert_eq!(
        serde_json::to_value(&reply).unwrap(),
        json!({
            "type": "skillsReply",
            "queryId": id,
            "skills": [{
                "name": "review",
                "description": "review things",
                "location": "/Users/me/.claude/skills/review/SKILL.md",
                "scope": "user",
            }],
        })
    );
    let body = JournalBody::Skills {
        skills: vec![machine_skill("deploy", "project")],
    };
    let wire = serde_json::to_value(&body).unwrap();
    assert_eq!(wire["kind"], "skills");
    assert_eq!(wire["skills"][0]["scope"], "project");
    for frame in [query, reply] {
        let bytes = frame.encode().unwrap();
        assert_eq!(LinkFrame::decode(&bytes).unwrap(), frame);
    }
    assert_eq!(serde_json::from_value::<JournalBody>(wire).unwrap(), body);
}

/// A machine below nodeProtocol 10 rejects a launch that carries `checkout`
/// (`node-link-protocol`): `LaunchCommand` takes unknown members, so the
/// gate is explicit. Without `checkout` a launch travels on any link.
#[test]
fn a_launch_with_a_checkout_needs_protocol_10() {
    let launch = |checkout: Option<PreparedCheckout>| {
        LinkFrame::Launch(Box::new(LaunchCommand {
            agent_id: AgentId::from("a1"),
            workspace_id: WorkspaceId::from("ws-1"),
            provider: "codex".into(),
            model: None,
            reasoning_effort: None,
            base_commit: "base".into(),
            repo_key: "repo".into(),
            agent_features: json!({}),
            is_sub_agent: false,
            profile_env: None,
            checkout,
            mcp_proxies: Vec::new(),
            compact_tool_descriptions: false,
            checkout_of: None,
            forge: None,
            forge_fetch: None,
            forge_fetch_modules: Vec::new(),
            forge_modules: Vec::new(),
            git_identity: None,
            new_machine: None,
            resumed_from_disk: false,
            load_recorded_session: None,
            harness_version: None,
            session_meta: None,
            warm: None,
            labels: LaunchLabels::default(),
        }))
    };
    assert_eq!(launch(None).min_protocol(), NODE_LINK_PROTOCOLS.min);
    assert_eq!(
        launch(Some(PreparedCheckout::default())).min_protocol(),
        PREPARED_CHECKOUT_PROTOCOL
    );
}

/// nodeProtocol 11's `mcpProxies`: names and ids only, closed entries; a
/// launch that carries any needs protocol 11 (an older machine would start
/// the agent without them), and one without them travels as before.
#[test]
fn a_launch_with_mcp_proxies_needs_protocol_11_and_carries_names_only() {
    let launch = |mcp_proxies: Vec<McpProxy>, checkout: Option<PreparedCheckout>| LaunchCommand {
        agent_id: AgentId::from("a1"),
        workspace_id: WorkspaceId::from("ws-1"),
        provider: "codex".into(),
        model: None,
        reasoning_effort: None,
        base_commit: "base".into(),
        repo_key: "repo".into(),
        agent_features: json!({}),
        is_sub_agent: false,
        profile_env: None,
        checkout,
        mcp_proxies,
        compact_tool_descriptions: false,
        checkout_of: None,
        forge: None,
        forge_fetch: None,
        forge_fetch_modules: Vec::new(),
        forge_modules: Vec::new(),
        git_identity: None,
        new_machine: None,
        resumed_from_disk: false,
        load_recorded_session: None,
        harness_version: None,
        session_meta: None,
        warm: None,
        labels: LaunchLabels::default(),
    };
    let proxy = McpProxy {
        name: "Linear".into(),
        server_id: "srv-1".into(),
    };
    let with = launch(vec![proxy.clone()], Some(PreparedCheckout::default()));
    assert_eq!(
        LinkFrame::Launch(Box::new(with.clone())).min_protocol(),
        MCP_PROXY_PROTOCOL
    );
    assert_eq!(
        LinkFrame::Launch(Box::new(launch(Vec::new(), None))).min_protocol(),
        NODE_LINK_PROTOCOLS.min
    );
    let wire = serde_json::to_value(&with).unwrap();
    assert_eq!(
        wire["mcpProxies"],
        json!([{ "name": "Linear", "serverId": "srv-1" }])
    );
    let bare = serde_json::to_value(launch(Vec::new(), None)).unwrap();
    assert!(bare.get("mcpProxies").is_none(), "{bare}");
    assert!(bare.get("compactToolDescriptions").is_none(), "{bare}");
    assert!(serde_json::from_value::<McpProxy>(
        json!({ "name": "x", "serverId": "y", "command": "leak" })
    )
    .is_err());
    let decoded: LaunchCommand = serde_json::from_value(bare).unwrap();
    assert!(decoded.mcp_proxies.is_empty());
    assert!(!decoded.compact_tool_descriptions);
}

/// `harnessVersion` rides every launch on any protocol: present as the
/// session's stamp, absent from an older backend's launch (which decodes
/// to none), and no protocol gate.
#[test]
fn a_launch_carries_the_harness_version_on_any_protocol() {
    let launch = |harness_version: Option<String>| LaunchCommand {
        agent_id: AgentId::from("a1"),
        workspace_id: WorkspaceId::from("ws-1"),
        provider: "codex".into(),
        model: None,
        reasoning_effort: None,
        base_commit: "base".into(),
        repo_key: "repo".into(),
        agent_features: json!({}),
        is_sub_agent: false,
        profile_env: None,
        checkout: None,
        mcp_proxies: Vec::new(),
        compact_tool_descriptions: false,
        checkout_of: None,
        forge: None,
        forge_fetch: None,
        forge_fetch_modules: Vec::new(),
        forge_modules: Vec::new(),
        git_identity: None,
        new_machine: None,
        resumed_from_disk: false,
        load_recorded_session: None,
        harness_version,
        session_meta: None,
        warm: None,
        labels: LaunchLabels::default(),
    };
    let with = launch(Some("7.42".into()));
    assert_eq!(
        LinkFrame::Launch(Box::new(with.clone())).min_protocol(),
        NODE_LINK_PROTOCOLS.min
    );
    let wire = serde_json::to_value(&with).unwrap();
    assert_eq!(wire["harnessVersion"], json!("7.42"));
    let decoded: LaunchCommand = serde_json::from_value(wire).unwrap();
    assert_eq!(decoded.harness_version.as_deref(), Some("7.42"));
    let bare = serde_json::to_value(launch(None)).unwrap();
    assert!(bare.get("harnessVersion").is_none(), "{bare}");
    let decoded: LaunchCommand = serde_json::from_value(bare).unwrap();
    assert!(decoded.harness_version.is_none());
}

/// A machine below nodeProtocol 13 rejects a launch into another agent's
/// checkout: it would ignore `checkoutOf` and make a checkout of its own.
#[test]
fn a_launch_into_another_agents_checkout_needs_protocol_13() {
    let mut command = LaunchCommand {
        agent_id: AgentId::from("child"),
        workspace_id: WorkspaceId::from("ws-1"),
        provider: "codex".into(),
        model: None,
        reasoning_effort: None,
        base_commit: "base".into(),
        repo_key: "repo".into(),
        agent_features: json!({}),
        is_sub_agent: true,
        profile_env: None,
        checkout: None,
        checkout_of: Some(AgentId::from("parent").into()),
        forge: None,
        forge_fetch: None,
        forge_fetch_modules: Vec::new(),
        forge_modules: Vec::new(),
        git_identity: None,
        new_machine: None,
        resumed_from_disk: false,
        load_recorded_session: None,
        harness_version: None,
        session_meta: None,
        warm: None,
        labels: LaunchLabels::default(),
        mcp_proxies: Vec::new(),
        compact_tool_descriptions: false,
    };
    let wire = serde_json::to_value(LinkFrame::Launch(Box::new(command.clone()))).unwrap();
    assert_eq!(wire["checkoutOf"], "parent", "{wire}");
    assert_eq!(
        LinkFrame::Launch(Box::new(command.clone())).min_protocol(),
        SHARED_CHECKOUT_PROTOCOL
    );
    command.checkout_of = None;
    let wire = serde_json::to_value(LinkFrame::Launch(Box::new(command))).unwrap();
    assert!(wire.get("checkoutOf").is_none(), "{wire}");
    assert!(NODE_LINK_PROTOCOLS.contains(SHARED_CHECKOUT_PROTOCOL));
}

/// `pushWip` and its reply are closed bodies with the documented wire names.
#[test]
fn push_wip_frames_have_closed_bodies() {
    let reply = LinkFrame::decode(
        json!({ "type": "pushWipReply", "requestId": "6f9619ff-8b86-d011-b42d-00c04fc964ff", "agentId": "a1", "outcome": "pushed" })
            .to_string()
            .as_bytes(),
    )
    .unwrap();
    assert!(
        matches!(
            &reply,
            LinkFrame::PushWipReply(PushWipResult {
                outcome: FinalPush::Pushed,
                error: None,
                ..
            })
        ),
        "{reply:?}"
    );
    for raw in [
        json!({ "type": "pushWip", "requestId": "6f9619ff-8b86-d011-b42d-00c04fc964ff", "agentId": "a1", "extra": 1 }),
        json!({ "type": "pushWip", "agentId": "a1" }),
        json!({ "type": "pushWipReply", "requestId": "6f9619ff-8b86-d011-b42d-00c04fc964ff", "agentId": "a1", "outcome": "maybe" }),
    ] {
        assert!(
            LinkFrame::decode(raw.to_string().as_bytes()).is_err(),
            "{raw}"
        );
    }
}

/// The secret frames (`node-link.md` § Secrets on the machine) have the
/// documented wire names and closed bodies.
#[test]
fn secret_frames_have_the_documented_shape_and_closed_bodies() {
    let id = LinkId::new_v4();
    let put = LinkFrame::SecretPut(SecretPut {
        request_id: id,
        agent_id: AgentId::from("a1"),
        name: "API_KEY".into(),
        value: SecretValue::from("v-1"),
    });
    assert_eq!(
        serde_json::to_value(&put).unwrap(),
        json!({ "type": "secretPut", "requestId": id, "agentId": "a1", "name": "API_KEY", "value": "v-1" })
    );
    let forget_all = LinkFrame::SecretForget(SecretForget {
        request_id: id,
        agent_id: AgentId::from("a1"),
        name: None,
    });
    assert_eq!(
        serde_json::to_value(&forget_all).unwrap(),
        json!({ "type": "secretForget", "requestId": id, "agentId": "a1" })
    );
    let reply = LinkFrame::decode(
        json!({ "type": "secretReply", "requestId": id, "agentId": "a1", "outcome": "failed", "error": "agent-not-on-lease" })
            .to_string()
            .as_bytes(),
    )
    .unwrap();
    assert!(
        matches!(
            &reply,
            LinkFrame::SecretReply(SecretReply {
                outcome: SecretOutcome::Failed,
                error: Some(error),
                names: None,
                ..
            }) if error == "agent-not-on-lease"
        ),
        "{reply:?}"
    );
    for raw in [
        json!({ "type": "secretPut", "requestId": id, "agentId": "a1", "name": "K", "value": "v", "extra": 1 }),
        json!({ "type": "secretPut", "requestId": id, "agentId": "a1", "name": "K" }),
        json!({ "type": "secretList", "requestId": id, "agentId": "a1", "name": "K" }),
        json!({ "type": "secretForget", "agentId": "a1" }),
        json!({ "type": "secretReply", "requestId": id, "agentId": "a1", "outcome": "maybe" }),
    ] {
        assert!(
            LinkFrame::decode(raw.to_string().as_bytes()).is_err(),
            "{raw}"
        );
    }
}

/// A secret value never shows in `Debug` output, nor in the error for a
/// malformed secret frame.
#[test]
fn secret_values_never_render_in_debug_or_decode_errors() {
    let frame = LinkFrame::SecretPut(SecretPut {
        request_id: LinkId::new_v4(),
        agent_id: AgentId::from("a1"),
        name: "API_KEY".into(),
        value: SecretValue::from("canary-agent-secret"),
    });
    let rendered = format!("{frame:?}");
    assert!(!rendered.contains("canary-agent-secret"), "{rendered}");
    assert!(rendered.contains("API_KEY"), "{rendered}");
    for raw in [
        json!({ "type": "secretPut", "requestId": "canary-agent-secret", "agentId": "a1", "name": "K", "value": "canary-agent-secret" }),
        json!({ "type": "secretPut", "requestId": LinkId::new_v4(), "agentId": "a1", "name": "K", "value": "v", "canary-agent-secret": 1 }),
        json!({ "type": "secretPut", "requestId": LinkId::new_v4(), "agentId": "a1", "name": 1, "value": ["canary-agent-secret"] }),
        json!({ "type": "secretPut", "requestId": LinkId::new_v4(), "agentId": "a1", "name": "canary-agent-secret" }),
    ] {
        let Err(error) = LinkFrame::decode(raw.to_string().as_bytes()) else {
            panic!("decoded {raw}");
        };
        let message = error.to_string();
        assert!(!message.contains("canary-agent-secret"), "{message}");
        assert!(message.contains("node-link-frame-invalid"), "{message}");
    }
}

/// `hello.headSession` (protocol 14) is optional on the wire: an older
/// backend's hello still decodes, without one.
#[test]
fn hello_head_session_is_optional() {
    let mut hello = LinkHello {
        protocol: NODE_LINK_PROTOCOLS,
        intentd_version: "0.12.0".into(),
        binding: binding("head", 3),
        acked_seq: NodeCounter(0),
        lease_agents: Vec::new(),
        head_session: None,
        lease_homes: None,
    };
    let value = serde_json::to_value(LinkFrame::Hello(hello.clone())).unwrap();
    assert!(value.get("headSession").is_none(), "{value}");
    hello.head_session = Some("hs-1".into());
    let value = serde_json::to_value(LinkFrame::Hello(hello.clone())).unwrap();
    assert_eq!(value["headSession"], "hs-1");
    assert_eq!(
        LinkFrame::decode(value.to_string().as_bytes()).unwrap(),
        LinkFrame::Hello(hello)
    );
}

/// The forge token frames (`node-link.md` § Forge token on the machine)
/// have the documented wire names and closed bodies; `token: null` drops
/// the held value.
#[test]
fn forge_token_frames_have_the_documented_shape_and_closed_bodies() {
    let id = LinkId::new_v4();
    let put = LinkFrame::ForgeToken(ForgeToken {
        request_id: id,
        host: "github.com".into(),
        token: Some(SecretValue::from("t-1")),
    });
    assert_eq!(
        serde_json::to_value(&put).unwrap(),
        json!({ "type": "forgeToken", "requestId": id, "host": "github.com", "token": "t-1" })
    );
    let drop = LinkFrame::decode(
        json!({ "type": "forgeToken", "requestId": id, "host": "github.com", "token": null })
            .to_string()
            .as_bytes(),
    )
    .unwrap();
    assert!(
        matches!(&drop, LinkFrame::ForgeToken(ForgeToken { token: None, .. })),
        "{drop:?}"
    );
    let reply = LinkFrame::ForgeTokenReply(ForgeTokenReply {
        request_id: id,
        outcome: SecretOutcome::Ok,
        error: None,
    });
    assert_eq!(
        serde_json::to_value(&reply).unwrap(),
        json!({ "type": "forgeTokenReply", "requestId": id, "outcome": "ok" })
    );
    for raw in [
        json!({ "type": "forgeToken", "requestId": id, "host": "github.com", "token": "t", "extra": 1 }),
        json!({ "type": "forgeToken", "requestId": id, "token": "t" }),
        json!({ "type": "forgeTokenReply", "requestId": id, "outcome": "ok", "token": "t" }),
        json!({ "type": "forgeTokenReply", "requestId": id, "outcome": "maybe" }),
    ] {
        assert!(
            LinkFrame::decode(raw.to_string().as_bytes()).is_err(),
            "{raw}"
        );
    }
}

/// The forge token never shows in `Debug` output, nor in the error for a
/// malformed frame.
#[test]
fn forge_tokens_never_render_in_debug_or_decode_errors() {
    let frame = LinkFrame::ForgeToken(ForgeToken {
        request_id: LinkId::new_v4(),
        host: "github.com".into(),
        token: Some(SecretValue::from("canary-forge-token")),
    });
    let rendered = format!("{frame:?}");
    assert!(!rendered.contains("canary-forge-token"), "{rendered}");
    for raw in [
        json!({ "type": "forgeToken", "requestId": "canary-forge-token", "host": "github.com", "token": "canary-forge-token" }),
        json!({ "type": "forgeToken", "requestId": LinkId::new_v4(), "host": "github.com", "token": ["canary-forge-token"] }),
        json!({ "type": "forgeToken", "requestId": LinkId::new_v4(), "host": "github.com", "token": "canary-forge-token", "canary-forge-token": 1 }),
        json!({ "type": "nope", "value": "canary-forge-token" }),
    ] {
        let Err(error) = LinkFrame::decode(raw.to_string().as_bytes()) else {
            panic!("decoded {raw}");
        };
        let message = error.to_string();
        assert!(!message.contains("canary-forge-token"), "{message}");
        assert!(message.contains("node-link-frame-invalid"), "{message}");
    }
}

/// A launch's `forge` member (protocol 15) is optional and closed, and
/// raises the launch's protocol only when present.
/// `forgeFetchModules` rides with `forgeFetch` without raising the launch's
/// protocol: a machine from before ignores it, as it ignores any launch
/// member it does not know. Each entry is closed and checked.
#[test]
fn launch_forge_fetch_modules_are_optional_closed_and_ignorable() {
    let LinkFrame::Launch(mut command) = every_frame()
        .into_iter()
        .find(|frame| matches!(frame, LinkFrame::Launch(c) if c.checkout.is_none() && c.mcp_proxies.is_empty() && c.checkout_of.is_none()))
        .unwrap()
    else {
        unreachable!()
    };
    command.is_sub_agent = true;
    command.forge_fetch =
        Some(ForgeFetchLaunch::for_github("https://github.com/o/root.git").unwrap());
    let module =
        ForgeFetchModule::for_github("packages/ios", "k1", "git@github.com:o/ios.git").unwrap();
    assert_eq!(module.remote_url, "https://github.com/o/ios.git");
    command.forge_fetch_modules = vec![module];
    assert!(command.forge_fetch_modules_valid());
    let frame = LinkFrame::Launch(command.clone());
    let mut value = serde_json::to_value(&frame).unwrap();
    assert_eq!(
        value["forgeFetchModules"],
        json!([{ "path": "packages/ios", "moduleKey": "k1", "remoteUrl": "https://github.com/o/ios.git" }])
    );
    assert_eq!(frame.min_protocol(), FORGE_FETCH_PROTOCOL);
    assert_eq!(
        LinkFrame::decode(value.to_string().as_bytes()).unwrap(),
        frame
    );
    // Without entries the member is absent.
    let mut bare = command.clone();
    bare.forge_fetch_modules.clear();
    assert!(serde_json::to_value(LinkFrame::Launch(bare))
        .unwrap()
        .get("forgeFetchModules")
        .is_none());
    // An older decoder: a launch member it does not know is ignored.
    let mut later = value.clone();
    later["someLaterMember"] = json!({ "x": 1 });
    assert_eq!(
        LinkFrame::decode(later.to_string().as_bytes()).unwrap(),
        frame
    );
    // Entries are closed.
    value["forgeFetchModules"][0]["extra"] = json!(1);
    assert!(LinkFrame::decode(value.to_string().as_bytes()).is_err());
    assert!(ForgeFetchModule::for_github("a", "k", "https://gitlab.com/o/r.git").is_none());

    let invalid = |edit: &dyn Fn(&mut LaunchCommand)| {
        let mut bad = command.clone();
        edit(&mut bad);
        !bad.forge_fetch_modules_valid()
    };
    let entry = |path: &str, key: &str, url: &str| ForgeFetchModule {
        path: path.into(),
        module_key: key.into(),
        remote_url: url.into(),
    };
    // Without `forgeFetch`.
    assert!(invalid(&|c| c.forge_fetch = None));
    // An unsafe path, a repeated path, an unsafe key, a bad URL.
    for bad in [
        entry("../x", "k2", "https://github.com/o/x.git"),
        entry("/x", "k2", "https://github.com/o/x.git"),
        entry("packages/ios", "k2", "https://github.com/o/x.git"),
        entry("x", "a/b", "https://github.com/o/x.git"),
        entry("x", "k1", "https://github.com/o/x.git"),
        entry("x", "k2", "https://github.com/o/x"),
        // The root's URL, or another entry's.
        entry("x", "k2", "https://github.com/o/root.git"),
        entry("x", "k2", "https://github.com/o/ios.git"),
    ] {
        assert!(
            invalid(&|c| c.forge_fetch_modules.push(bad.clone())),
            "{bad:?}"
        );
    }
    assert!(!invalid(&|c| c.forge_fetch_modules.push(entry(
        "a/b",
        "k2",
        "https://github.com/o/b.git"
    ))));
}

/// `forge` into a home checkout (nodeProtocol 23) raises the launch to
/// that protocol; `forgeModules` rides with `forge` without raising it, is
/// absent when empty, and is checked as `forgeFetchModules` is, against
/// `forge`'s URL.
#[test]
fn launch_forge_in_a_home_needs_protocol_23_and_forge_modules_ride_with_forge() {
    let LinkFrame::Launch(mut command) = every_frame()
        .into_iter()
        .find(|frame| matches!(frame, LinkFrame::Launch(c) if c.checkout.is_none() && c.mcp_proxies.is_empty() && c.checkout_of.is_none()))
        .unwrap()
    else {
        unreachable!()
    };
    command.is_sub_agent = false;
    command.forge = Some(ForgeLaunch {
        remote_url: "https://github.com/o/root.git".into(),
        branch: "main".into(),
        gitlab: None,
    });
    assert_eq!(
        LinkFrame::Launch(command.clone()).min_protocol(),
        FORGE_TOKEN_PROTOCOL
    );
    let home = HomeRef {
        workspace_id: command.workspace_id.clone(),
        home_id: HomeId::new(),
    };
    let mut in_home = command.clone();
    in_home.checkout_of = Some(CheckoutOf::Home(home.clone()));
    assert_eq!(
        LinkFrame::Launch(in_home.clone()).min_protocol(),
        HOME_FORGE_PROTOCOL
    );
    in_home.forge = None;
    assert_eq!(LinkFrame::Launch(in_home).min_protocol(), HOMES_PROTOCOL);
    assert_eq!(
        forge_home_branch(&home.home_id),
        format!("intent/home/{}", home.home_id.0)
    );

    let module =
        ForgeFetchModule::for_github("packages/ios", "k1", "git@github.com:o/ios.git").unwrap();
    command.forge_modules = vec![module];
    assert!(command.forge_modules_valid());
    let frame = LinkFrame::Launch(command.clone());
    let value = serde_json::to_value(&frame).unwrap();
    assert_eq!(
        value["forgeModules"],
        json!([{ "path": "packages/ios", "moduleKey": "k1", "remoteUrl": "https://github.com/o/ios.git" }])
    );
    assert_eq!(frame.min_protocol(), FORGE_TOKEN_PROTOCOL);
    assert_eq!(
        LinkFrame::decode(value.to_string().as_bytes()).unwrap(),
        frame
    );
    let mut bare = command.clone();
    bare.forge_modules.clear();
    assert!(serde_json::to_value(LinkFrame::Launch(bare))
        .unwrap()
        .get("forgeModules")
        .is_none());
    // Without `forge`, with the root's URL, or with a repeated path.
    let invalid = |edit: &dyn Fn(&mut LaunchCommand)| {
        let mut bad = command.clone();
        edit(&mut bad);
        !bad.forge_modules_valid()
    };
    assert!(invalid(&|c| c.forge = None));
    for (path, key, url) in [
        ("x", "k2", "https://github.com/o/root.git"),
        ("packages/ios", "k2", "https://github.com/o/x.git"),
        ("../x", "k2", "https://github.com/o/x.git"),
    ] {
        assert!(invalid(&|c| c.forge_modules.push(ForgeFetchModule {
            path: path.into(),
            module_key: key.into(),
            remote_url: url.into(),
        })));
    }
}

#[test]
fn launch_forge_fetch_needs_protocol_17_and_is_closed() {
    let LinkFrame::Launch(mut command) = every_frame()
        .into_iter()
        .find(|frame| matches!(frame, LinkFrame::Launch(c) if c.checkout.is_none() && c.mcp_proxies.is_empty() && c.checkout_of.is_none()))
        .unwrap()
    else {
        unreachable!()
    };
    command.is_sub_agent = true;
    command.forge_fetch = Some(ForgeFetchLaunch::for_github("git@github.com:o/r.git").unwrap());
    let frame = LinkFrame::Launch(command);
    let mut value = serde_json::to_value(&frame).unwrap();
    assert_eq!(
        value["forgeFetch"],
        json!({ "remoteUrl": "https://github.com/o/r.git" })
    );
    assert_eq!(frame.min_protocol(), FORGE_FETCH_PROTOCOL);
    // A sharing sub-agent's launch needs 17 too, not just the 13 of
    // `checkoutOf`.
    let LinkFrame::Launch(mut sharing) = frame.clone() else {
        unreachable!()
    };
    sharing.checkout_of = Some(AgentId::from("agent-owner").into());
    assert_eq!(
        LinkFrame::Launch(sharing).min_protocol(),
        FORGE_FETCH_PROTOCOL
    );
    assert_eq!(
        LinkFrame::decode(value.to_string().as_bytes()).unwrap(),
        frame
    );
    value["forgeFetch"]["extra"] = json!(1);
    assert!(LinkFrame::decode(value.to_string().as_bytes()).is_err());
    assert!(ForgeFetchLaunch::for_github("https://gitlab.com/o/r.git").is_none());
    let bad = ForgeFetchLaunch {
        remote_url: "https://github.com/o/r".into(),
    };
    assert!(bad.owner_repo().is_none());
}

#[test]
fn launch_forge_is_optional_and_needs_protocol_15() {
    let LinkFrame::Launch(mut command) = every_frame()
        .into_iter()
        .find(|frame| matches!(frame, LinkFrame::Launch(c) if c.checkout.is_none() && c.mcp_proxies.is_empty() && c.checkout_of.is_none()))
        .unwrap()
    else {
        unreachable!()
    };
    let plain = LinkFrame::Launch(command.clone());
    assert!(serde_json::to_value(&plain).unwrap().get("forge").is_none());
    assert!(plain.min_protocol() < FORGE_TOKEN_PROTOCOL);
    command.forge = Some(ForgeLaunch {
        remote_url: "https://github.com/o/r.git".into(),
        branch: "feat/x".into(),
        gitlab: None,
    });
    let forged = LinkFrame::Launch(command);
    let value = serde_json::to_value(&forged).unwrap();
    assert_eq!(
        value["forge"],
        json!({ "remoteUrl": "https://github.com/o/r.git", "branch": "feat/x" })
    );
    assert_eq!(forged.min_protocol(), FORGE_TOKEN_PROTOCOL);
    assert_eq!(
        LinkFrame::decode(value.to_string().as_bytes()).unwrap(),
        forged
    );
    let mut open = value;
    open["forge"]["extra"] = json!(1);
    assert!(LinkFrame::decode(open.to_string().as_bytes()).is_err());
}

#[test]
fn forge_launch_normalizes_github_origins_and_refuses_the_rest() {
    for origin in [
        "git@github.com:acme/widget.git",
        "https://x-access-token@github.com/acme/widget",
        "ssh://git@github.com/acme/widget.git",
    ] {
        assert_eq!(
            ForgeLaunch::for_github(origin, "feat/x"),
            Some(ForgeLaunch {
                remote_url: "https://github.com/acme/widget.git".into(),
                branch: "feat/x".into(),
                gitlab: None,
            }),
            "{origin}"
        );
    }
    for origin in [
        "https://gitlab.com/acme/widget.git",
        "/srv/widget.git",
        "https://example.invalid/a@github.com/acme/widget.git",
    ] {
        assert_eq!(ForgeLaunch::for_github(origin, "main"), None, "{origin}");
    }
    for branch in [
        "", "@", "-x", "a..b", "a b", "a:b", "x.lock", "a/.b", "a//b", "a/", "a@{1}", "a\u{7f}",
    ] {
        assert_eq!(
            ForgeLaunch::for_github("git@github.com:acme/widget.git", branch),
            None,
            "{branch:?}"
        );
    }
    let bad_url = ForgeLaunch {
        remote_url: "https://github.com/acme/widget.git/../x.git".into(),
        branch: "main".into(),
        gitlab: None,
    };
    assert!(!bad_url.is_valid());
}

#[test]
fn gitlab_roots_are_bare_lowercase_hosts_with_an_optional_port_and_path() {
    for root in [
        "gitlab.com",
        "gitlab.acme.test:8443",
        "gitlab.acme.test:8443/gitlab",
        "10.0.0.5/a/b",
    ] {
        assert!(gitlab_root_valid(root), "{root}");
    }
    for root in [
        "",
        "github.com",
        "GitLab.com",
        "https://gitlab.com",
        "user@gitlab.com",
        "gitlab.com/",
        "gitlab.com//x",
        "gitlab.com/../x",
        "gitlab.com/./x",
        "gitlab.com:",
        "gitlab.com:abc",
        "gitlab.com:0",
        "gitlab.com:65536",
        "github.com:443",
        "gitlab.com?x",
        "gitlab.com#x",
        "gitlab.com/%2e",
        "gitlab.com/a\\b",
        "gitlab .com",
        "-gitlab.com",
    ] {
        assert!(!gitlab_root_valid(root), "{root:?}");
    }
    assert!(!gitlab_root_valid(&"a".repeat(2049)));
    assert_eq!(
        gitlab_root_authority("gitlab.acme.test:8443/gitlab"),
        "gitlab.acme.test:8443"
    );
}

#[test]
fn gitlab_origins_normalize_under_their_root_and_the_rest_are_refused() {
    let root = "gitlab.com";
    for origin in [
        "https://gitlab.com/acme/tools/widget.git",
        "https://gitlab.com/acme/tools/widget",
        "git@gitlab.com:acme/tools/widget.git",
        "ssh://git@gitlab.com/acme/tools/widget.git",
    ] {
        assert_eq!(
            ForgeLaunch::for_gitlab(origin, root, "main"),
            Some(ForgeLaunch {
                remote_url: "https://gitlab.com/acme/tools/widget.git".into(),
                branch: "main".into(),
                gitlab: Some(root.into()),
            }),
            "{origin}"
        );
    }
    for origin in [
        "https://github.com/acme/widget.git",
        "https://gitlab.example.invalid/acme/widget.git",
        "https://gitlab.com/widget.git",
        "https://gitlab.com/acme/../widget.git",
        "https://gitlab.com/acme/.hidden.git",
        "git@gitlab.example.invalid:acme/widget.git",
        "/srv/acme/widget.git",
    ] {
        assert_eq!(
            ForgeLaunch::for_gitlab(origin, root, "main"),
            None,
            "{origin}"
        );
    }
    // A self-managed root with a port and an installation path.
    let root = "gitlab.acme.test:8443/gitlab";
    assert_eq!(
        ForgeLaunch::for_gitlab(
            "https://gitlab.acme.test:8443/gitlab/team/app.git",
            root,
            "main"
        )
        .map(|forge| forge.remote_url),
        Some("https://gitlab.acme.test:8443/gitlab/team/app.git".into())
    );
    assert_eq!(
        ForgeLaunch::for_gitlab("https://gitlab.acme.test:8443/team/app.git", root, "main"),
        None
    );
    assert_eq!(
        ForgeLaunch::for_gitlab("git@gitlab.acme.test:team/app.git", root, "main")
            .map(|forge| forge.remote_url),
        Some("https://gitlab.acme.test:8443/gitlab/team/app.git".into())
    );
    // SSH paths never hold the installation path: a group named like it
    // keeps its segment, and a lookalike prefix is not stripped.
    for (origin, url) in [
        (
            "ssh://git@gitlab.acme.test/gitlab/app.git",
            "https://gitlab.acme.test:8443/gitlab/gitlab/app.git",
        ),
        (
            "ssh://git@gitlab.acme.test:2222/gitlabx/team/app.git",
            "https://gitlab.acme.test:8443/gitlab/gitlabx/team/app.git",
        ),
    ] {
        assert_eq!(
            ForgeLaunch::for_gitlab(origin, root, "main").map(|forge| forge.remote_url),
            Some(url.into()),
            "{origin}"
        );
    }
    // HTTPS: userinfo dropped and the host compared case-insensitively;
    // a lookalike installation prefix is refused.
    assert_eq!(
        ForgeLaunch::for_gitlab(
            "https://ci:tok@GitLab.Acme.Test:8443/gitlab/team/app",
            root,
            "main"
        )
        .map(|forge| forge.remote_url),
        Some("https://gitlab.acme.test:8443/gitlab/team/app.git".into())
    );
    assert_eq!(
        ForgeLaunch::for_gitlab(
            "https://gitlab.acme.test:8443/gitlabx/team/app.git",
            root,
            "main"
        ),
        None
    );
    let forge = ForgeLaunch::for_gitlab("git@gitlab.acme.test:team/app.git", root, "main").unwrap();
    assert_eq!(
        forge.credential_root(),
        "https://gitlab.acme.test:8443/gitlab"
    );
    assert_eq!(forge.forge_name(), "GitLab");
    // A GitLab URL without its root, or a root that does not match, is invalid.
    let mismatched = ForgeLaunch {
        gitlab: Some("gitlab.example.invalid".into()),
        ..forge
    };
    assert!(!mismatched.is_valid());
}

#[test]
fn a_gitlab_forge_and_a_gitlab_token_need_protocol_24() {
    let LinkFrame::Launch(mut command) = every_frame()
        .into_iter()
        .find(|frame| matches!(frame, LinkFrame::Launch(c) if c.checkout.is_none() && c.mcp_proxies.is_empty() && c.checkout_of.is_none()))
        .unwrap()
    else {
        unreachable!()
    };
    command.forge = Some(
        ForgeLaunch::for_gitlab("https://gitlab.com/acme/widget.git", "gitlab.com", "main")
            .unwrap(),
    );
    command.forge_modules = vec![ForgeFetchModule {
        path: "lib".into(),
        module_key: "lib".into(),
        remote_url: "https://gitlab.com/acme/lib.git".into(),
    }];
    assert!(command.forge_modules_valid());
    let mut github_module = command.clone();
    github_module.forge_modules[0].remote_url = "https://github.com/acme/lib.git".into();
    assert!(!github_module.forge_modules_valid());
    let forged = LinkFrame::Launch(command);
    assert_eq!(forged.min_protocol(), GITLAB_FORGE_PROTOCOL);
    let value = serde_json::to_value(&forged).unwrap();
    assert_eq!(value["forge"]["gitlab"], "gitlab.com");
    assert_eq!(
        LinkFrame::decode(value.to_string().as_bytes()).unwrap(),
        forged
    );
    let token = |host: &str| {
        LinkFrame::ForgeToken(ForgeToken {
            request_id: LinkId::new_v4(),
            host: host.into(),
            token: None,
        })
        .min_protocol()
    };
    assert_eq!(token(FORGE_HOST_GITHUB), FORGE_TOKEN_PROTOCOL);
    assert_eq!(token("gitlab.com"), GITLAB_FORGE_PROTOCOL);
    const { assert!(NODE_LINK_PROTOCOLS.max >= GITLAB_FORGE_PROTOCOL) };
}

/// `launch.gitIdentity` is optional on the open launch body: absent from the
/// wire when no identity resolved, a closed `{ name, email }` when sent, and
/// ignored by a machine that does not know it (as an unknown member is).
#[test]
fn a_launchs_git_identity_is_optional_and_closed() {
    let mut command = LaunchCommand {
        agent_id: AgentId::from("a1"),
        workspace_id: WorkspaceId::from("ws-1"),
        provider: "codex".into(),
        model: None,
        reasoning_effort: None,
        base_commit: "base".into(),
        repo_key: "repo".into(),
        agent_features: json!({}),
        is_sub_agent: false,
        profile_env: None,
        checkout: None,
        checkout_of: None,
        forge: None,
        forge_fetch: None,
        forge_fetch_modules: Vec::new(),
        forge_modules: Vec::new(),
        git_identity: None,
        new_machine: None,
        resumed_from_disk: false,
        load_recorded_session: None,
        harness_version: None,
        session_meta: None,
        warm: None,
        labels: LaunchLabels::default(),
        mcp_proxies: Vec::new(),
        compact_tool_descriptions: false,
    };
    let bare = serde_json::to_value(&command).unwrap();
    assert!(bare.get("gitIdentity").is_none(), "{bare}");

    command.git_identity = Some(GitIdentity {
        name: "Ada".into(),
        email: "ada@example.invalid".into(),
    });
    let wire = serde_json::to_value(&command).unwrap();
    assert_eq!(
        wire["gitIdentity"],
        json!({ "name": "Ada", "email": "ada@example.invalid" })
    );
    assert_eq!(
        LinkFrame::Launch(Box::new(command.clone())).min_protocol(),
        LinkFrame::Launch(Box::new(LaunchCommand {
            git_identity: None,
            new_machine: None,
            resumed_from_disk: false,
            load_recorded_session: None,
            harness_version: None,
            session_meta: None,
            warm: None,
            labels: LaunchLabels::default(),
            ..command.clone()
        }))
        .min_protocol()
    );
    let decoded: LaunchCommand = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(decoded, command);

    let mut extra = wire.clone();
    extra["gitIdentity"]["signingKey"] = json!("k");
    assert!(serde_json::from_value::<LaunchCommand>(extra).is_err());

    // An older machine meets the member as an unknown one and starts as
    // before.
    let mut older = bare;
    older["laterMember"] = wire["gitIdentity"].clone();
    let decoded: LaunchCommand = serde_json::from_value(older).unwrap();
    assert_eq!(decoded.git_identity, None);

    let empty = GitIdentity {
        name: String::new(),
        email: "ada@example.invalid".into(),
    };
    assert_eq!(empty.usable(), None);
    assert_eq!(
        command.git_identity.as_ref().unwrap().usable(),
        Some(("Ada", "ada@example.invalid"))
    );
}

fn labelled_launch(labels: LaunchLabels) -> LaunchCommand {
    LaunchCommand {
        agent_id: AgentId::from("a1"),
        workspace_id: WorkspaceId::from("ws-1"),
        provider: "codex".into(),
        model: None,
        reasoning_effort: None,
        base_commit: "base".into(),
        repo_key: "repo".into(),
        agent_features: json!({}),
        is_sub_agent: false,
        profile_env: None,
        checkout: None,
        mcp_proxies: Vec::new(),
        compact_tool_descriptions: false,
        checkout_of: None,
        forge: None,
        forge_fetch: None,
        forge_fetch_modules: Vec::new(),
        forge_modules: Vec::new(),
        git_identity: None,
        new_machine: None,
        resumed_from_disk: false,
        load_recorded_session: None,
        harness_version: None,
        session_meta: None,
        warm: None,
        labels,
    }
}

/// The display labels ride every launch at the top level of the body as
/// `agentName` / `workspaceTitle`, need no protocol, and an older
/// backend's launch (no labels) decodes to none and sends no keys.
#[test]
fn a_launch_carries_display_labels_on_any_protocol() {
    let with = labelled_launch(LaunchLabels::new(Some("Fix login"), Some("Auth work")));
    assert_eq!(
        LinkFrame::Launch(Box::new(with.clone())).min_protocol(),
        NODE_LINK_PROTOCOLS.min
    );
    let wire = serde_json::to_value(LinkFrame::Launch(Box::new(with))).unwrap();
    assert_eq!(wire["agentName"], json!("Fix login"), "{wire}");
    assert_eq!(wire["workspaceTitle"], json!("Auth work"), "{wire}");
    let LinkFrame::Launch(decoded) = serde_json::from_value(wire).unwrap() else {
        panic!("not a launch");
    };
    assert_eq!(decoded.labels.agent_name.as_deref(), Some("Fix login"));
    assert_eq!(decoded.labels.workspace_title.as_deref(), Some("Auth work"));

    let bare = serde_json::to_value(labelled_launch(LaunchLabels::default())).unwrap();
    assert!(bare.get("agentName").is_none(), "{bare}");
    assert!(bare.get("workspaceTitle").is_none(), "{bare}");
    let decoded: LaunchCommand = serde_json::from_value(bare).unwrap();
    assert_eq!(decoded.labels, LaunchLabels::default());
}

/// The machine treats a label that is not a string, is blank or is over
/// the byte cap as absent, and still accepts the launch.
#[test]
fn a_bad_display_label_counts_as_absent_and_keeps_the_launch() {
    let mut wire = serde_json::to_value(labelled_launch(LaunchLabels::default())).unwrap();
    for bad in [
        json!(42),
        json!(null),
        json!({ "name": "x" }),
        json!("   "),
        json!("x".repeat(LaunchLabels::MAX_BYTES + 1)),
    ] {
        wire["agentName"] = bad.clone();
        wire["workspaceTitle"] = bad.clone();
        let decoded: LaunchCommand = serde_json::from_value(wire.clone())
            .unwrap_or_else(|error| panic!("{bad} refused the launch: {error}"));
        assert_eq!(decoded.labels, LaunchLabels::default(), "{bad}");
    }
    wire["agentName"] = json!("x".repeat(LaunchLabels::MAX_BYTES));
    let decoded: LaunchCommand = serde_json::from_value(wire).unwrap();
    assert_eq!(
        decoded.labels.agent_name.as_deref().map(str::len),
        Some(LaunchLabels::MAX_BYTES)
    );
}

/// The backend trims each label, drops a blank one and cuts a long one at
/// a character boundary at or below the cap, so the machine never drops a
/// label the backend meant to send.
#[test]
fn the_backend_trims_and_cuts_display_labels() {
    let labels = LaunchLabels::new(Some("  Fix login \n"), Some("   "));
    assert_eq!(labels.agent_name.as_deref(), Some("Fix login"));
    assert_eq!(labels.workspace_title, None);

    let long = format!("{}é", "a".repeat(LaunchLabels::MAX_BYTES - 1));
    let labels = LaunchLabels::new(None, Some(&long));
    assert_eq!(labels.agent_name, None);
    let title = labels.workspace_title.clone().unwrap();
    assert_eq!(&*title, "a".repeat(LaunchLabels::MAX_BYTES - 1));
    let wire = serde_json::to_value(labelled_launch(labels)).unwrap();
    let decoded: LaunchCommand = serde_json::from_value(wire).unwrap();
    assert_eq!(
        decoded.labels.workspace_title,
        Some(title),
        "a cut label survives the machine's check"
    );
}

/// A `oneShot` whose input does not match its operation, or with a mistyped
/// mode, does not decode; the timeout is clamped by the machine, not here.
#[test]
fn one_shot_input_must_match_its_operation() {
    let frame = |operation: &str, input: Value| {
        json!({
            "type": "oneShot",
            "requestId": "00000000-0000-0000-0000-000000000001",
            "operation": operation,
            "input": input,
            "timeoutMs": 999_999_999u64,
        })
    };
    let enhance = json!({ "prompt": "p", "mode": "layout" });
    let complete = json!({ "providerId": "codex", "prompt": "p" });
    let decode = |value: Value| LinkFrame::decode(&serde_json::to_vec(&value).unwrap());
    assert!(decode(frame("enhance", enhance.clone())).is_ok());
    assert!(decode(frame("complete", complete.clone())).is_ok());
    assert!(decode(frame("complete", enhance)).is_err());
    assert!(decode(frame("enhance", complete)).is_err());
    assert!(decode(frame("enhance", json!({ "prompt": "p", "mode": "loud" }))).is_err());
    assert!(decode(frame(
        "complete",
        json!({ "providerId": "codex", "prompt": "p", "extra": 1 })
    ))
    .is_err());
}

#[test]
fn script_frames_name_an_agent_or_a_home_and_a_home_needs_protocol_19() {
    let home = HomeRef {
        workspace_id: WorkspaceId::from("ws-1"),
        home_id: HomeId::from("home-1"),
    };
    let start = ScriptStartCommand {
        owner: CheckoutOwner::Home(home.clone()),
        script_id: "s1".into(),
        spawn_id: "p1".into(),
        command: "echo hi".into(),
        mode: crate::ScriptMode::Command,
        cwd: Some("web".into()),
        env: Vec::new(),
        secret_env: Vec::new(),
    };
    let wire = serde_json::to_value(LinkFrame::ScriptStart(start.clone())).unwrap();
    assert_eq!(wire["workspaceId"], "ws-1");
    assert_eq!(wire["homeId"], "home-1");
    assert!(wire.get("agentId").is_none());
    assert_eq!(
        serde_json::from_value::<LinkFrame>(wire.clone()).unwrap(),
        LinkFrame::ScriptStart(start.clone())
    );
    assert_eq!(
        LinkFrame::ScriptStart(start.clone()).min_protocol(),
        HOMES_PROTOCOL
    );

    // Exactly one owner: both, neither, or half a home are refused.
    let mut both = wire.clone();
    both["agentId"] = json!("a1");
    assert!(serde_json::from_value::<LinkFrame>(both).is_err());
    let mut neither = wire.clone();
    let body = neither.as_object_mut().unwrap();
    body.remove("workspaceId");
    body.remove("homeId");
    assert!(serde_json::from_value::<LinkFrame>(neither).is_err());
    let mut half = wire.clone();
    half.as_object_mut().unwrap().remove("homeId");
    assert!(serde_json::from_value::<LinkFrame>(half).is_err());
    // The body stays closed.
    let mut extra = wire;
    extra["extra"] = json!(1);
    assert!(serde_json::from_value::<LinkFrame>(extra).is_err());

    let owner = CheckoutOwner::Home(home);
    let frames = [
        LinkFrame::ScriptStop(ScriptProcessRef {
            owner: owner.clone(),
            script_id: "s1".into(),
            spawn_id: "p1".into(),
        }),
        LinkFrame::ScriptStarted(ScriptStarted {
            owner: owner.clone(),
            script_id: "s1".into(),
            spawn_id: "p1".into(),
            pid: 7,
        }),
        LinkFrame::ScriptOutput(ScriptOutput {
            owner: owner.clone(),
            script_id: "s1".into(),
            spawn_id: "p1".into(),
            seq: 0,
            data: "hi\n".into(),
        }),
        LinkFrame::ScriptExited(ScriptExited {
            owner: owner.clone(),
            script_id: "s1".into(),
            spawn_id: "p1".into(),
            exit_code: Some(0),
            error: None,
            exit_reason: None,
        }),
    ];
    for frame in frames {
        assert_eq!(frame.script_owner(), Some(&owner));
        assert_eq!(frame.min_protocol(), HOMES_PROTOCOL);
        let wire = serde_json::to_value(&frame).unwrap();
        assert_eq!(serde_json::from_value::<LinkFrame>(wire).unwrap(), frame);
    }

    // An agent's run keeps its wire shape and protocol.
    let agent_start = ScriptStartCommand {
        owner: AgentId::from("a1").into(),
        ..start
    };
    let wire = serde_json::to_value(LinkFrame::ScriptStart(agent_start.clone())).unwrap();
    assert_eq!(wire["agentId"], "a1");
    assert!(wire.get("homeId").is_none());
    assert!(wire.get("secretEnv").is_none());
    assert_eq!(
        LinkFrame::ScriptStart(agent_start.clone()).min_protocol(),
        SCRIPT_PROTOCOL
    );

    // nodeProtocol 30: per-run secretEnv names travel on scriptStart and bump min_protocol.
    let secret_start = ScriptStartCommand {
        secret_env: vec![ScriptSecretEnvVar {
            variable: "OPENAI_API_KEY".into(),
            secret_name: "MY_KEY".into(),
        }],
        ..agent_start
    };
    let secret_frame = LinkFrame::ScriptStart(secret_start.clone());
    assert_eq!(secret_frame.min_protocol(), SCRIPT_SECRETS_PROTOCOL);
    let wire = serde_json::to_value(&secret_frame).unwrap();
    assert_eq!(
        wire["secretEnv"],
        json!([{ "variable": "OPENAI_API_KEY", "secretName": "MY_KEY" }])
    );
    assert_eq!(
        serde_json::from_value::<LinkFrame>(wire).unwrap(),
        secret_frame
    );
}

#[test]
fn a_home_stop_round_trips_and_its_body_is_closed() {
    let stop = json!({
        "type": "homeStop",
        "stopId": "s1",
        "workspaceId": "ws-1",
        "homeId": "home-1",
        "reason": "retired",
    });
    let frame: LinkFrame = serde_json::from_value(stop.clone()).unwrap();
    let LinkFrame::HomeStop(decoded) = &frame else {
        panic!("not a homeStop: {frame:?}");
    };
    assert_eq!(decoded.reason, HomeStopReason::Retired);
    assert_eq!(decoded.orphaned(), None);
    assert_eq!(serde_json::to_value(&frame).unwrap(), stop);
    let mut extra = stop;
    extra["force"] = json!(true);
    assert!(serde_json::from_value::<LinkFrame>(extra).is_err());
    let ack = json!({
        "type": "homeStopAck",
        "stopId": "s1",
        "workspaceId": "ws-1",
        "homeId": "home-1",
        "outcome": "removed",
        "orphaned": { "head": "a", "wip": "b" },
    });
    let frame: LinkFrame = serde_json::from_value(ack.clone()).unwrap();
    assert_eq!(serde_json::to_value(&frame).unwrap(), ack);
    assert!(!frame.admitted_from_executor());
    assert_eq!(frame.channel(), LinkChannel::Control);
}

#[test]
fn a_moved_home_stop_needs_a_safe_orphaned_at() {
    let stop = |orphaned_at: Option<&str>| HomeStop {
        stop_id: "s1".into(),
        workspace_id: WorkspaceId::from("ws-1"),
        home_id: HomeId::from("home-1"),
        reason: HomeStopReason::Moved,
        orphaned_at: orphaned_at.map(str::to_owned),
    };
    assert_eq!(
        stop(Some("20261114T140107Z")).orphaned(),
        Some("20261114T140107Z")
    );
    for bad in [
        None,
        Some(""),
        Some("2026-11-14T14:01:07Z"),
        Some("../head"),
        Some("a/b"),
        Some(".hidden"),
        Some("x.lock"),
    ] {
        assert_eq!(stop(bad).orphaned(), None, "{bad:?}");
    }
}

#[test]
fn a_moved_record_names_its_orphaned_refs_by_its_time() {
    let record = HomeStopRecord::new(
        WorkspaceId::from("ws-1"),
        HomeId::from("home-1"),
        "node-1".into(),
        HomeStopReason::Moved,
        "2026-11-14T14:01:07.123+01:00",
    );
    assert_eq!(record.orphaned_at.as_deref(), Some("20261114T130107Z"));
    assert_eq!(record.frame().orphaned(), Some("20261114T130107Z"));
    let retired = HomeStopRecord::new(
        WorkspaceId::from("ws-1"),
        HomeId::from("home-1"),
        "node-1".into(),
        HomeStopReason::Retired,
        "2026-11-14T14:01:07Z",
    );
    assert_eq!(retired.orphaned_at, None);
    assert_ne!(retired.stop_id, record.stop_id);
}

/// Protocol 20 (intent-hq/intent#9809): a run's exit reason rides the exit
/// frames; a link that negotiated less never sees the field.
#[test]
fn exit_reasons_need_protocol_20_and_are_stripped_for_older_links() {
    let script = LinkFrame::ScriptExited(ScriptExited {
        owner: AgentId::from("a1").into(),
        script_id: "s1".into(),
        spawn_id: "r1".into(),
        exit_code: Some(137),
        error: None,
        exit_reason: Some(crate::ExitReason::MemoryLimit),
    });
    let pty = LinkFrame::PtyExited(PtyExited {
        terminal_id: "t1".into(),
        exit_code: Some(137),
        error: None,
        exit_reason: Some(crate::ExitReason::MemoryLimit),
    });
    assert_eq!(EXIT_REASON_PROTOCOL, 20);
    for frame in [&script, &pty] {
        assert_eq!(frame.min_protocol(), EXIT_REASON_PROTOCOL);
        let encoded = String::from_utf8(frame.encode().unwrap()).unwrap();
        assert!(
            encoded.contains("\"exitReason\":\"memoryLimit\""),
            "{encoded}"
        );
        assert_eq!(LinkFrame::decode(encoded.as_bytes()).unwrap(), *frame);
        assert!(frame.for_protocol(EXIT_REASON_PROTOCOL).is_none());
        let older = frame.for_protocol(HOMES_PROTOCOL).expect("stripped copy");
        assert!(older.min_protocol() <= HOMES_PROTOCOL);
        let encoded = String::from_utf8(older.encode().unwrap()).unwrap();
        assert!(!encoded.contains("exitReason"), "{encoded}");
    }
    // A frame without a reason is unchanged at every protocol.
    let plain = LinkFrame::PtyExited(PtyExited {
        terminal_id: "t1".into(),
        exit_code: Some(0),
        error: None,
        exit_reason: None,
    });
    assert!(plain.for_protocol(HOMES_PROTOCOL).is_none());
    assert_eq!(plain.min_protocol(), HOMES_PROTOCOL);
}

/// A launch keeps its provider session `_meta` only on a link of
/// [`SESSION_META_PROTOCOL`] or later, and the session holds the
/// instructions only when `new` carries `systemPrompt`.
#[test]
fn a_launch_fits_its_session_meta_to_the_link() {
    let object = |value: Value| match value {
        Value::Object(map) => map,
        _ => unreachable!(),
    };
    let with = |new: Option<Value>| {
        let mut command = labelled_launch(LaunchLabels::default());
        command.session_meta = Some(LaunchSessionMeta {
            new: new.map(object),
            load: None,
        });
        command
    };
    let prompt = || Some(serde_json::json!({ "systemPrompt": "INSTRUCTIONS" }));

    let mut current = with(prompt());
    assert!(current.fit_session_meta(SESSION_META_PROTOCOL));
    assert!(current.session_meta.is_some());

    let mut older = with(prompt());
    assert!(!older.fit_session_meta(SESSION_META_PROTOCOL - 1));
    assert_eq!(older.session_meta, None);
    let encoded = String::from_utf8(LinkFrame::Launch(Box::new(older)).encode().unwrap()).unwrap();
    assert!(!encoded.contains("sessionMeta"), "{encoded}");

    let mut titled = with(Some(serde_json::json!({ "sessionTitle": "Named" })));
    assert!(!titled.fit_session_meta(SESSION_META_PROTOCOL));
    assert!(titled.session_meta.is_some());

    let mut none = labelled_launch(LaunchLabels::default());
    assert!(!none.fit_session_meta(SESSION_META_PROTOCOL));
}

/// The backend reads a report the way the machine admits: no refusal while
/// idle local agents can be taken back, the memory budget only while the
/// host is short and something is running, and an older report (no new
/// fields) as before.
#[test]
fn a_capacity_report_refuses_only_when_the_machine_would() {
    let base = MachineCapacity {
        running_agents: 2,
        agent_cap: 4,
        charged_memory_bytes: 9,
        memory_budget_bytes: Some(8),
        reclaimable_agents: 0,
        host_memory_short: None,
    };
    let memory = Some(CapacityRefusal::Memory {
        charged_memory_bytes: 9,
        memory_budget_bytes: 8,
    });
    assert_eq!(base.refusal(), memory, "an older report");
    let short = MachineCapacity {
        host_memory_short: Some(true),
        ..base
    };
    assert_eq!(short.refusal(), memory);
    let headroom = MachineCapacity {
        host_memory_short: Some(false),
        ..base
    };
    assert_eq!(headroom.refusal(), None);
    let idle = MachineCapacity {
        reclaimable_agents: 1,
        ..short
    };
    assert_eq!(idle.refusal(), None);
    let empty = MachineCapacity {
        running_agents: 0,
        ..short
    };
    assert_eq!(
        empty.refusal(),
        None,
        "the budget admits with nothing running"
    );
    let full = MachineCapacity {
        running_agents: 4,
        memory_budget_bytes: None,
        ..base
    };
    assert_eq!(
        full.refusal(),
        Some(CapacityRefusal::Count {
            running_agents: 4,
            agent_cap: 4
        })
    );
}

/// `reasoningEffort` rides the launch in camelCase, is omitted when unset,
/// and a launch from a backend that never sends it still decodes.
#[test]
fn launch_reasoning_effort_is_optional_on_the_wire() {
    let mut command = labelled_launch(LaunchLabels::default());
    let plain = serde_json::to_value(&command).unwrap();
    assert!(plain.get("reasoningEffort").is_none(), "{plain}");
    assert_eq!(
        serde_json::from_value::<LaunchCommand>(plain)
            .unwrap()
            .reasoning_effort,
        None
    );
    command.reasoning_effort = Some("high".into());
    let sent = serde_json::to_value(&command).unwrap();
    assert_eq!(sent["reasoningEffort"], "high");
    assert_eq!(
        serde_json::from_value::<LaunchCommand>(sent).unwrap(),
        command
    );
}

/// Every `LaunchCommand` member set: the frame's JSON is fixed, so moving a
/// member in or out of a `Box` can never change the wire.
#[test]
fn a_full_launch_frame_keeps_its_wire_shape() {
    let command = LaunchCommand {
        agent_id: AgentId::from("a1"),
        workspace_id: WorkspaceId::from("ws-1"),
        provider: "codex".into(),
        model: Some("gpt-5".into()),
        reasoning_effort: Some("high".into()),
        base_commit: "base".into(),
        repo_key: "repo".into(),
        agent_features: json!({ "notes": true }),
        is_sub_agent: true,
        profile_env: Some(LaunchProfileEnv(json!({ "providerRef": "codex@work" }))),
        checkout: Some(PreparedCheckout::default()),
        mcp_proxies: vec![McpProxy {
            name: "Linear".into(),
            server_id: "srv-1".into(),
        }],
        compact_tool_descriptions: true,
        checkout_of: Some(AgentId::from("owner").into()),
        forge: Some(ForgeLaunch {
            remote_url: "https://github.com/o/r.git".into(),
            branch: "feat/x".into(),
            gitlab: None,
        }),
        forge_modules: vec![ForgeFetchModule {
            path: "lib".into(),
            module_key: "lib".into(),
            remote_url: "https://github.com/o/lib.git".into(),
        }],
        forge_fetch: ForgeFetchLaunch::for_github("https://github.com/o/r.git"),
        forge_fetch_modules: vec![ForgeFetchModule {
            path: "sub".into(),
            module_key: "sub".into(),
            remote_url: "https://github.com/o/sub.git".into(),
        }],
        git_identity: Some(GitIdentity {
            name: "Ada".into(),
            email: "ada@example.com".into(),
        }),
        new_machine: Some(MachineName("box-2".into())),
        resumed_from_disk: true,
        load_recorded_session: Some(true),
        harness_version: Some("3.2".into()),
        session_meta: Some(LaunchSessionMeta {
            new: Some(serde_json::Map::from_iter([("n".to_owned(), json!(1))])),
            load: Some(serde_json::Map::from_iter([("l".to_owned(), json!(2))])),
        }),
        warm: Some(WarmCommand {
            script: "make warm".into(),
            refresh_hours: 24,
        }),
        labels: LaunchLabels::new(Some("Fixer"), Some("Login bug")),
    };
    let frame = LinkFrame::Launch(Box::new(command));
    let wire = json!({
        "type": "launch",
        "agentId": "a1",
        "workspaceId": "ws-1",
        "provider": "codex",
        "model": "gpt-5",
        "reasoningEffort": "high",
        "baseCommit": "base",
        "repoKey": "repo",
        "agentFeatures": { "notes": true },
        "isSubAgent": true,
        "profileEnv": { "providerRef": "codex@work" },
        "checkout": { "submodules": [] },
        "mcpProxies": [{ "name": "Linear", "serverId": "srv-1" }],
        "compactToolDescriptions": true,
        "checkoutOf": "owner",
        "forge": { "remoteUrl": "https://github.com/o/r.git", "branch": "feat/x" },
        "forgeModules": [
            { "path": "lib", "moduleKey": "lib", "remoteUrl": "https://github.com/o/lib.git" }
        ],
        "forgeFetch": { "remoteUrl": "https://github.com/o/r.git" },
        "forgeFetchModules": [
            { "path": "sub", "moduleKey": "sub", "remoteUrl": "https://github.com/o/sub.git" }
        ],
        "gitIdentity": { "name": "Ada", "email": "ada@example.com" },
        "newMachine": "box-2",
        "resumedFromDisk": true,
        "loadRecordedSession": true,
        "harnessVersion": "3.2",
        "sessionMeta": { "new": { "n": 1 }, "load": { "l": 2 } },
        "warm": { "script": "make warm", "refreshHours": 24 },
        "agentName": "Fixer",
        "workspaceTitle": "Login bug",
    });
    assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    assert_eq!(serde_json::from_value::<LinkFrame>(wire).unwrap(), frame);
    assert_eq!(LinkFrame::decode(&frame.encode().unwrap()).unwrap(), frame);
}

/// `loadRecordedSession` rides on any protocol without bumping `nodeProtocol`:
/// `None` is omitted on the wire (older backends), while `Some(true)` and
/// `Some(false)` serialize explicitly so the machine can distinguish an
/// explicit fresh start from an older backend. When present it is
/// authoritative regardless of `sessionMeta`; when absent the fallback covers
/// disk resumes, new-machine launches, and older protocol peers without
/// inspecting provider-specific metadata keys.
#[test]
fn launch_load_recorded_session_wire_and_decision_contract() {
    let obj = |v: Value| match v {
        Value::Object(map) => map,
        _ => unreachable!(),
    };
    let claude_full = LaunchSessionMeta {
        new: Some(obj(json!({
            "systemPrompt": "INSTRUCTIONS",
            "claudeCode": { "options": { "disallowedTools": ["Task"] } },
        }))),
        load: Some(obj(json!({
            "systemPrompt": "INSTRUCTIONS",
            "claudeCode": { "options": { "disallowedTools": ["Task"] } },
        }))),
    };
    let claude_new_only = LaunchSessionMeta {
        new: claude_full.new.clone(),
        load: None,
    };
    let codex_meta = LaunchSessionMeta {
        new: Some(obj(json!({ "sessionTitle": "Named agent" }))),
        load: None,
    };
    let future_provider_meta = LaunchSessionMeta {
        new: Some(obj(json!({
            "systemPrompt": "INSTRUCTIONS",
            "customProvider": { "mode": "strict" },
        }))),
        load: None,
    };

    // Wire serialization: None omitted, Some(false) and Some(true) explicit,
    // no protocol bump.
    let mut command = labelled_launch(LaunchLabels::default());
    assert_eq!(command.load_recorded_session, None);
    let legacy_wire = serde_json::to_value(&command).unwrap();
    assert!(
        legacy_wire.get("loadRecordedSession").is_none(),
        "{legacy_wire}"
    );
    assert_eq!(
        serde_json::from_value::<LaunchCommand>(legacy_wire)
            .unwrap()
            .load_recorded_session,
        None
    );

    for explicit in [false, true] {
        command.load_recorded_session = Some(explicit);
        assert_eq!(
            LinkFrame::Launch(Box::new(command.clone())).min_protocol(),
            NODE_LINK_PROTOCOLS.min
        );
        let wire = serde_json::to_value(&command).unwrap();
        assert_eq!(wire["loadRecordedSession"], json!(explicit), "{wire}");
        assert_eq!(
            serde_json::from_value::<LaunchCommand>(wire).unwrap(),
            command
        );
    }

    // Explicit flag is authoritative across every provider and metadata shape.
    for meta in [
        None,
        Some(claude_full.clone()),
        Some(claude_new_only.clone()),
        Some(codex_meta.clone()),
        Some(future_provider_meta.clone()),
    ] {
        let mut reload = labelled_launch(LaunchLabels::default());
        reload.load_recorded_session = Some(true);
        reload.session_meta = meta.clone();
        assert!(
            reload.should_load_recorded_session(),
            "Some(true) must load for meta={meta:?}"
        );

        let mut fresh = labelled_launch(LaunchLabels::default());
        fresh.load_recorded_session = Some(false);
        fresh.resumed_from_disk = true;
        fresh.session_meta = meta.clone();
        assert!(
            !fresh.should_load_recorded_session(),
            "Some(false) must start fresh for meta={meta:?}"
        );
    }

    // Legacy fallback (`load_recorded_session: None` from an older head):
    // 1. Disk resume always reloads, regardless of provider metadata.
    for meta in [
        None,
        Some(claude_full.clone()),
        Some(claude_new_only.clone()),
        Some(codex_meta.clone()),
        Some(future_provider_meta.clone()),
    ] {
        let mut resumed = labelled_launch(LaunchLabels::default());
        resumed.resumed_from_disk = true;
        resumed.session_meta = meta.clone();
        assert!(
            resumed.should_load_recorded_session(),
            "legacy disk resume must load for meta={meta:?}"
        );
    }

    // 2. Move to a new machine never reloads.
    let mut moved = labelled_launch(LaunchLabels::default());
    moved.new_machine = Some(MachineName("box-2".into()));
    moved.session_meta = Some(claude_full.clone());
    assert!(!moved.should_load_recorded_session());

    // 3. Same-machine launch from an older head reloads when `load` is present
    // or `new` does not inject `systemPrompt`, and skips when `new` injects
    // `systemPrompt` without `load` (pre-restart-recovery Claude head).
    let mut legacy_none = labelled_launch(LaunchLabels::default());
    assert!(legacy_none.should_load_recorded_session());

    legacy_none.session_meta = Some(claude_full);
    assert!(legacy_none.should_load_recorded_session());

    legacy_none.session_meta = Some(codex_meta);
    assert!(legacy_none.should_load_recorded_session());

    legacy_none.session_meta = Some(claude_new_only);
    assert!(!legacy_none.should_load_recorded_session());

    legacy_none.session_meta = Some(future_provider_meta);
    assert!(!legacy_none.should_load_recorded_session());
}
