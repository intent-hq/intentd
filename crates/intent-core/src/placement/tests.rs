use serde::Deserialize;
use serde_json::json;

use super::*;

/// The `placementCases` of monorepo
/// `docs/protocol/fixtures/nodes/platform-routing.json`, copied verbatim
/// (`invalid-json` is not a placement case: it fails as JSON).
const FIXTURE_CASES: &[(&str, &str, bool)] = &[
    ("arch-only", r#"{"arch":"x86_64"}"#, true),
    ("os-only", r#"{"os":"linux"}"#, true),
    ("both", r#"{"os":"macos","arch":"aarch64"}"#, true),
    ("empty", "{}", true),
    (
        "old-complete",
        r#"{"target":"remote","checkout":"isolated","os":"linux","nodeId":"node-1","exclusive":true}"#,
        true,
    ),
    (
        "local-shared",
        r#"{"target":"local","checkout":"shared"}"#,
        true,
    ),
    ("null", "null", false),
    ("array", "[]", false),
    ("unknown", r#"{"platform":"linux"}"#, false),
    ("bad-arch", r#"{"arch":"amd64"}"#, false),
    ("unimplemented-os", r#"{"os":"windows"}"#, false),
    ("null-arch", r#"{"arch":null}"#, false),
    (
        "remote-shared",
        r#"{"target":"remote","checkout":"shared"}"#,
        false,
    ),
    (
        "exclusive-local",
        r#"{"target":"local","exclusive":true}"#,
        false,
    ),
    ("pool-as-location", r#"{"target":"static-builders"}"#, false),
    ("empty-node", r#"{"nodeId":""}"#, false),
    ("duplicate", r#"{"arch":"x86_64","arch":"aarch64"}"#, false),
    (
        "escaped-duplicate",
        r#"{"arch":"x86_64","arch":"aarch64"}"#,
        false,
    ),
    ("invalid-json", r#"{"arch":"x86_64",}"#, false),
];

#[test]
fn placement_parsing_matches_the_protocol_fixture() {
    for (id, raw, valid) in FIXTURE_CASES {
        let parsed = serde_json::from_str::<AgentPlacement>(raw);
        assert_eq!(parsed.is_ok(), *valid, "{id}: {raw} -> {parsed:?}");
    }
}

#[test]
fn more_invalid_placements_reject() {
    for raw in [
        r#"{"exclusive":null}"#,
        r#"{"arch":1}"#,
        r#"{"exclusive":true,"checkout":"worktree"}"#,
        r#"{"target":"remote","checkout":"worktree"}"#,
        r#"{"os":"linux","os":"macos"}"#,
    ] {
        assert!(
            serde_json::from_str::<AgentPlacement>(raw).is_err(),
            "{raw}"
        );
    }
    let longest = json!({ "nodeId": "é".repeat(64) });
    assert!(serde_json::from_value::<AgentPlacement>(longest).is_ok());
    let oversized = json!({ "nodeId": "é".repeat(65) });
    assert!(serde_json::from_value::<AgentPlacement>(oversized).is_err());
}

#[test]
fn valid_placements_round_trip_unchanged() {
    for (id, raw, valid) in FIXTURE_CASES {
        if !valid {
            continue;
        }
        let parsed: AgentPlacement = serde_json::from_str(raw).unwrap();
        let reparsed: AgentPlacement =
            serde_json::from_str(&serde_json::to_string(&parsed).unwrap()).unwrap();
        assert_eq!(parsed, reparsed, "{id}");
        assert_eq!(
            serde_json::to_value(&parsed).unwrap(),
            serde_json::from_str::<serde_json::Value>(raw).unwrap(),
            "{id}"
        );
    }
}

#[test]
fn absent_checkout_means_isolated() {
    let placement: AgentPlacement = serde_json::from_str(r#"{"target":"remote"}"#).unwrap();
    assert_eq!(placement.effective_checkout(), PlacementCheckout::Isolated);
    assert_eq!(placement.checkout, None, "the request is kept as sent");
}

#[test]
fn an_omitted_placement_differs_from_an_empty_one_and_null_rejects() {
    #[derive(Deserialize)]
    struct Input {
        #[serde(default, deserialize_with = "present")]
        placement: Option<AgentPlacement>,
    }
    let parse = |raw: &str| serde_json::from_str::<Input>(raw).map(|input| input.placement);
    assert_eq!(parse("{}").unwrap(), None);
    assert_eq!(
        parse(r#"{"placement":{}}"#).unwrap(),
        Some(AgentPlacement::default())
    );
    assert!(parse(r#"{"placement":null}"#).is_err());
}

#[test]
fn os_and_arch_match_independently() {
    let linux_x86 = AgentPlatform {
        os: NodeOs::Linux,
        arch: NodeArch::X86_64,
    };
    let matches = |raw: &str| {
        serde_json::from_str::<AgentPlacement>(raw)
            .unwrap()
            .matches_platform(linux_x86)
    };
    assert!(matches("{}"));
    assert!(matches(r#"{"os":"linux"}"#));
    assert!(matches(r#"{"arch":"x86_64"}"#));
    assert!(matches(r#"{"os":"linux","arch":"x86_64"}"#));
    assert!(!matches(r#"{"os":"macos"}"#));
    assert!(!matches(r#"{"arch":"aarch64"}"#));
    assert!(!matches(r#"{"os":"macos","arch":"x86_64"}"#));
}

#[test]
fn remote_launch_supports_the_documented_subset_only() {
    for raw in [
        "{}",
        r#"{"target":"remote"}"#,
        r#"{"target":"remote","checkout":"isolated","os":"linux","arch":"x86_64","nodeId":"node-1"}"#,
        r#"{"target":"remote","exclusive":false}"#,
    ] {
        let placement: AgentPlacement = serde_json::from_str(raw).unwrap();
        placement
            .check_remote_supported()
            .unwrap_or_else(|e| panic!("{raw}: {e}"));
    }
    let exclusive: AgentPlacement =
        serde_json::from_str(r#"{"target":"remote","exclusive":true}"#).unwrap();
    let err = exclusive.check_remote_supported().unwrap_err();
    assert!(
        matches!(&err, Error::InvalidParams(m) if m.contains("placement.exclusive")),
        "{err:?}"
    );
    assert_eq!(err.code(), -32602);
    let local: AgentPlacement =
        serde_json::from_str(r#"{"target":"local","checkout":"shared"}"#).unwrap();
    assert!(matches!(
        local.check_remote_supported(),
        Err(Error::InvalidParams(m)) if m.contains("target")
    ));
    for raw in [r#"{"checkout":"shared"}"#, r#"{"checkout":"worktree"}"#] {
        let placement: AgentPlacement = serde_json::from_str(raw).unwrap();
        placement
            .validate()
            .unwrap_or_else(|e| panic!("{raw}: {e}"));
        let err = placement.check_remote_supported().unwrap_err();
        assert!(
            matches!(&err, Error::InvalidParams(m) if m.contains("isolated checkout")),
            "{raw}: {err:?}"
        );
    }
    let built = AgentPlacement {
        node_id: Some(String::new()),
        ..AgentPlacement::default()
    };
    assert!(
        built.check_remote_supported().is_err(),
        "placements built in Rust are validated too"
    );
}

fn platform(os: NodeOs, arch: NodeArch) -> AgentPlatform {
    AgentPlatform { os, arch }
}

/// The two `errors` of the protocol fixture, rebuilt from typed data.
#[test]
fn unavailable_errors_match_the_protocol_fixture() {
    let linux_x86 = platform(NodeOs::Linux, NodeArch::X86_64);
    let observed = "2026-10-01T00:00:00Z".to_string();

    let no_capacity = PlatformAvailability::new([linux_x86], [], observed.clone())
        .unavailable(serde_json::from_str(r#"{"arch":"x86_64"}"#).unwrap());
    assert_eq!(
        no_capacity.message(),
        "No capacity for x86_64; available: none; supported: linux/x86_64"
    );
    assert_eq!(
        no_capacity.data(),
        json!({
            "code": "placement-unavailable",
            "requested": { "arch": "x86_64" },
            "reason": "no-capacity",
            "availablePlatforms": [],
            "supportedPlatforms": [{ "os": "linux", "arch": "x86_64" }],
            "availableOs": [],
            "retryable": true,
            "observedAt": "2026-10-01T00:00:00Z"
        })
    );

    let unsupported = PlatformAvailability::new([linux_x86], [linux_x86], observed)
        .unavailable(serde_json::from_str(r#"{"os":"macos","arch":"x86_64"}"#).unwrap());
    assert_eq!(
        unsupported.message(),
        "Unsupported macos/x86_64; available: linux/x86_64; supported: linux/x86_64"
    );
    assert_eq!(
        unsupported.data(),
        json!({
            "code": "placement-unavailable",
            "requested": { "os": "macos", "arch": "x86_64" },
            "reason": "unsupported-platform",
            "availablePlatforms": [{ "os": "linux", "arch": "x86_64" }],
            "supportedPlatforms": [{ "os": "linux", "arch": "x86_64" }],
            "availableOs": ["linux"],
            "retryable": false,
            "observedAt": "2026-10-01T00:00:00Z"
        })
    );
}

#[test]
fn availability_sorts_dedupes_and_projects_available_os() {
    let availability = PlatformAvailability::new(
        [
            platform(NodeOs::Macos, NodeArch::Aarch64),
            platform(NodeOs::Linux, NodeArch::X86_64),
            platform(NodeOs::Linux, NodeArch::Aarch64),
        ],
        [
            platform(NodeOs::Macos, NodeArch::Aarch64),
            platform(NodeOs::Linux, NodeArch::X86_64),
            platform(NodeOs::Linux, NodeArch::Aarch64),
            platform(NodeOs::Linux, NodeArch::X86_64),
        ],
        "t".into(),
    );
    assert_eq!(
        availability.available_platforms,
        [
            platform(NodeOs::Linux, NodeArch::Aarch64),
            platform(NodeOs::Linux, NodeArch::X86_64),
            platform(NodeOs::Macos, NodeArch::Aarch64),
        ]
    );
    assert_eq!(availability.supported_platforms.len(), 3);
    assert_eq!(availability.available_os, [NodeOs::Linux, NodeOs::Macos]);
    let failure = availability.unavailable(AgentPlacement::default());
    assert_eq!(failure.reason, PlacementUnavailableReason::NoCapacity);
    assert!(failure.message().starts_with(
        "No capacity for any platform; available: linux/aarch64, linux/x86_64, macos/aarch64;"
    ));
}

#[test]
fn with_no_node_every_request_is_an_unsupported_platform() {
    let failure = PlatformAvailability::none("t".into()).unavailable(AgentPlacement::default());
    assert_eq!(
        failure.reason,
        PlacementUnavailableReason::UnsupportedPlatform
    );
    assert!(!failure.reason.retryable());
    assert_eq!(
        failure.message(),
        "Unsupported any platform; available: none; supported: none"
    );
}

#[test]
fn the_error_text_keeps_the_typed_data_for_mcp() {
    let failure =
        PlatformAvailability::new([platform(NodeOs::Linux, NodeArch::X86_64)], [], "t".into())
            .unavailable(serde_json::from_str(r#"{"arch":"aarch64"}"#).unwrap());
    let error = Error::PlacementUnavailable(Box::new(failure));
    assert_eq!(error.code(), -32602);
    let text = error.to_string();
    for expected in [
        "Unsupported aarch64; available: none; supported: linux/x86_64",
        "\"code\":\"placement-unavailable\"",
        "\"requested\":{\"arch\":\"aarch64\"}",
        "\"reason\":\"unsupported-platform\"",
        "\"supportedPlatforms\":[{\"os\":\"linux\",\"arch\":\"x86_64\"}]",
        "\"availablePlatforms\":[]",
        "\"retryable\":false",
    ] {
        assert!(text.contains(expected), "{expected} missing from {text}");
    }
}

fn build_box() -> MachineRef {
    MachineRef {
        node_id: "d-build-box".into(),
        name: "Build box".into(),
    }
}

/// The `no-capacity` example of `docs/protocol/methods/nodes.md` "Remote
/// machine errors", rebuilt from typed data.
#[test]
fn no_capacity_on_a_machine_matches_the_documented_example() {
    let requested: AgentPlacement =
        serde_json::from_str(r#"{"target":"remote","nodeId":"d-build-box"}"#).unwrap();
    let failure = PlatformAvailability::none("2026-10-30T00:00:00Z".into()).machine_unavailable(
        requested,
        PlacementUnavailableReason::NoCapacity,
        build_box(),
        Some(CapacityRefusal::Count {
            running_agents: 4,
            agent_cap: 4,
        }),
    );
    assert_eq!(
        failure.message(),
        "No capacity on Build box: 4 of 4 agents running"
    );
    let data = failure.data();
    let documented = json!({
        "code": "placement-unavailable", "reason": "no-capacity", "nodeId": "d-build-box",
        "limit": "count", "runningAgents": 4, "agentCap": 4, "retryable": true,
        "observedAt": "2026-10-30T00:00:00Z"
    });
    for (key, value) in documented.as_object().unwrap() {
        assert_eq!(&data[key], value, "{key}");
    }
    assert_eq!(data["requested"]["nodeId"], "d-build-box");
}

#[test]
fn memory_refusals_use_the_documented_member_names() {
    let failure = PlatformAvailability::none("t".into()).machine_unavailable(
        AgentPlacement::default(),
        PlacementUnavailableReason::NoCapacity,
        build_box(),
        Some(CapacityRefusal::Memory {
            charged_memory_bytes: 7 << 30,
            memory_budget_bytes: 8 << 30,
        }),
    );
    assert_eq!(
        failure.message(),
        "No capacity on Build box: 7168 of 8192 MiB agent memory in use"
    );
    let data = failure.data();
    assert_eq!(data["limit"], "memory");
    assert_eq!(data["chargedMemoryBytes"], 7_u64 << 30);
    assert_eq!(data["memoryBudgetBytes"], 8_u64 << 30);
    assert_eq!(data["retryable"], true);
}

#[test]
fn several_full_candidates_list_their_limits_in_machines() {
    let failure =
        PlatformAvailability::new([platform(NodeOs::Linux, NodeArch::X86_64)], [], "t".into())
            .unavailable(AgentPlacement::default())
            .with_machines(vec![
                MachineCapacityRefusal {
                    node_id: "a".into(),
                    refusal: CapacityRefusal::Count {
                        running_agents: 2,
                        agent_cap: 2,
                    },
                },
                MachineCapacityRefusal {
                    node_id: "b".into(),
                    refusal: CapacityRefusal::Memory {
                        charged_memory_bytes: 9,
                        memory_budget_bytes: 9,
                    },
                },
            ]);
    let data = failure.data();
    assert_eq!(data["reason"], "no-capacity");
    assert!(data.get("nodeId").is_none());
    assert_eq!(
        data["machines"],
        json!([
            { "nodeId": "a", "limit": "count", "runningAgents": 2, "agentCap": 2 },
            { "nodeId": "b", "limit": "memory", "chargedMemoryBytes": 9, "memoryBudgetBytes": 9 },
        ])
    );
    let plain = PlatformAvailability::none("t".into()).unavailable(AgentPlacement::default());
    assert!(plain.data().get("machines").is_none());
}

/// `CapacityRefusal` is closed: `docs/protocol/node-link.md` lists it with
/// the payloads that reject unknown or mistyped members.
#[test]
fn capacity_refusals_round_trip_and_stay_closed() {
    for (refusal, wire) in [
        (
            CapacityRefusal::Count {
                running_agents: 1,
                agent_cap: 2,
            },
            json!({ "limit": "count", "runningAgents": 1, "agentCap": 2 }),
        ),
        (
            CapacityRefusal::Memory {
                charged_memory_bytes: 5,
                memory_budget_bytes: 9,
            },
            json!({ "limit": "memory", "chargedMemoryBytes": 5, "memoryBudgetBytes": 9 }),
        ),
    ] {
        assert_eq!(serde_json::to_value(refusal).unwrap(), wire);
        assert_eq!(
            serde_json::from_value::<CapacityRefusal>(wire.clone()).unwrap(),
            refusal
        );
        let mut extra = wire.clone();
        extra["note"] = json!(1);
        assert!(serde_json::from_value::<CapacityRefusal>(extra).is_err());
    }
    for bad in [
        json!({ "limit": "count", "runningAgents": "1", "agentCap": 2 }),
        json!({ "limit": "count", "runningAgents": -1, "agentCap": 2 }),
        json!({ "limit": "disk", "usedBytes": 1 }),
        json!({ "limit": "memory", "chargedMemoryBytes": 5 }),
    ] {
        assert!(
            serde_json::from_value::<CapacityRefusal>(bad.clone()).is_err(),
            "{bad}"
        );
    }
}

#[test]
fn machine_refusals_name_the_machine_and_say_whether_to_retry() {
    let requested: AgentPlacement =
        serde_json::from_str(r#"{"target":"remote","nodeId":"d-build-box"}"#).unwrap();
    for (reason, wire, message, retryable) in [
        (
            PlacementUnavailableReason::MachineUnreachable,
            "machine-unreachable",
            "Build box is unreachable",
            true,
        ),
        (
            PlacementUnavailableReason::MachineUnknown,
            "machine-unknown",
            "No machine d-build-box is exposed to this backend",
            false,
        ),
        (
            PlacementUnavailableReason::MachineRevoked,
            "machine-revoked",
            "Build box revoked this backend's access",
            false,
        ),
    ] {
        let failure = PlatformAvailability::none("t".into()).machine_unavailable(
            requested.clone(),
            reason,
            build_box(),
            None,
        );
        assert_eq!(reason.retryable(), retryable);
        assert_eq!(failure.message(), message);
        let data = failure.data();
        assert_eq!(data["code"], "placement-unavailable");
        assert_eq!(data["reason"], wire);
        assert_eq!(data["retryable"], retryable);
        assert_eq!(data["nodeId"], "d-build-box");
        assert!(data.get("limit").is_none());
    }
}

#[test]
fn platform_of_names_only_supported_pairs() {
    assert_eq!(
        AgentPlatform::of("linux", "x86_64"),
        Some(AgentPlatform {
            os: NodeOs::Linux,
            arch: NodeArch::X86_64,
        })
    );
    assert_eq!(
        AgentPlatform::of("macos", "aarch64"),
        Some(AgentPlatform {
            os: NodeOs::Macos,
            arch: NodeArch::Aarch64,
        })
    );
    assert_eq!(AgentPlatform::of("windows", "x86_64"), None);
    assert_eq!(AgentPlatform::of("linux", "riscv64"), None);
    assert_eq!(
        AgentPlatform::host(),
        AgentPlatform::of(std::env::consts::OS, std::env::consts::ARCH)
    );
}

/// `{ target: "local" }` alone asks for the backend, from any caller; any
/// other member alongside it is refused, and every other placement is a
/// remote one.
#[test]
fn target_local_alone_runs_on_the_backend() {
    let local: AgentPlacement = serde_json::from_str(r#"{"target":"local"}"#).unwrap();
    assert!(local.runs_on_backend().unwrap());
    for raw in [
        "{}",
        r#"{"target":"remote"}"#,
        r#"{"os":"linux"}"#,
        r#"{"checkout":"shared"}"#,
    ] {
        let placement: AgentPlacement = serde_json::from_str(raw).unwrap();
        assert!(!placement.runs_on_backend().unwrap(), "{raw}");
    }
    for raw in [
        r#"{"target":"local","os":"linux"}"#,
        r#"{"target":"local","arch":"x86_64"}"#,
        r#"{"target":"local","nodeId":"node-1"}"#,
        r#"{"target":"local","checkout":"shared"}"#,
        r#"{"target":"local","checkout":"isolated"}"#,
        r#"{"target":"local","exclusive":false}"#,
    ] {
        let placement: AgentPlacement = serde_json::from_str(raw).unwrap();
        let err = placement.runs_on_backend().unwrap_err();
        assert_eq!(err.code(), -32602, "{raw}");
        assert_eq!(
            err.to_string(),
            "invalid params: \
             placement.target \"local\" runs the agent on the backend; omit os, arch, nodeId, checkout and exclusive",
            "{raw}"
        );
    }
}

/// The hint a sub-agent's inherited placement adds to an admission
/// failure is appended to the message only; `error.data` is unchanged.
#[test]
fn a_hint_extends_the_message_but_not_the_data() {
    let failure = PlatformAvailability::none("2026-11-03T00:00:00Z".into())
        .unavailable(AgentPlacement::default());
    let data = failure.data();
    let plain = failure.message();
    let hinted = failure.with_hint("Run it elsewhere.");
    assert_eq!(hinted.message(), format!("{plain}. Run it elsewhere."));
    assert_eq!(hinted.data(), data);
}

#[test]
fn placement_members_beside_placement_and_unknown_options_are_named() {
    let map = |v: serde_json::Value| v.as_object().unwrap().clone();
    assert_eq!(
        misplaced_member(&map(json!({"name": "a", "placement": {}}))),
        None
    );
    for member in PLACEMENT_MEMBERS {
        let message = misplaced_member(&map(json!({ *member: "x" }))).unwrap();
        assert!(
            message.starts_with(&format!("`{member}` belongs inside `placement`")),
            "{message}"
        );
    }
    let accepted = ["name", "placement"];
    assert_eq!(
        check_option_keys(&map(json!({"name": "a"})), "create", &accepted),
        Ok(())
    );
    let unknown = check_option_keys(&map(json!({"nmae": "a"})), "create", &accepted).unwrap_err();
    assert_eq!(
        unknown,
        "unknown option `nmae` for create; accepted options: name, placement"
    );
    let misplaced =
        check_option_keys(&map(json!({"target": "remote"})), "create", &accepted).unwrap_err();
    assert!(
        misplaced.starts_with("`target` belongs inside `placement`"),
        "{misplaced}"
    );
}

/// A hint follows the message as its own sentence (the intent1 re-test
/// read "is unreachable The local runner ...").
#[test]
fn a_hint_starts_its_own_sentence() {
    let mut failure = PlatformAvailability::none("2026-12-08T00:00:00Z".into())
        .machine_unavailable(
            AgentPlacement::default(),
            PlacementUnavailableReason::MachineUnreachable,
            build_box(),
            None,
        );
    failure.hint = Some("Retry in a moment.".into());
    assert_eq!(
        failure.message(),
        "Build box is unreachable. Retry in a moment."
    );
    failure.reason = PlacementUnavailableReason::NoIsolatedPlace;
    assert!(
        !failure.message().contains(".."),
        "a message that ends a sentence is not given a second stop: {}",
        failure.message()
    );
}
