use std::collections::HashMap;
use std::sync::Mutex;

use serde_json::json;

use super::*;
use crate::ids::ExecutorCredentialId;
use crate::machines::UpdateSide;
use crate::node_link::{MachineCapacity, ProtocolRange};
use crate::nodes::{NodeArch, NodeOs};
use crate::placement::{AgentPlatform, PlacementTarget};

const NOW: &str = "2026-10-31T12:00:00Z";
const FRESH: &str = "2026-10-31T11:30:00Z";
const STALE: &str = "2026-10-31T10:00:00Z";

fn now() -> OffsetDateTime {
    OffsetDateTime::parse(NOW, &Rfc3339).unwrap()
}

const MAC: AgentPlatform = AgentPlatform {
    os: NodeOs::Macos,
    arch: NodeArch::Aarch64,
};
const LINUX: AgentPlatform = AgentPlatform {
    os: NodeOs::Linux,
    arch: NodeArch::X86_64,
};

fn provider(id: &str, status: ProviderStatus, models: &[&str]) -> ProviderCapability {
    ProviderCapability {
        id: id.into(),
        visible: true,
        status,
        models: models.iter().map(|m| (*m).to_owned()).collect(),
        model_labels: std::collections::BTreeMap::new(),
        model_effort_levels: std::collections::BTreeMap::new(),
        models_stale: false,
    }
}

fn report(
    platform: AgentPlatform,
    observed_at: &str,
    providers: Vec<ProviderCapability>,
) -> MachineCapabilities {
    MachineCapabilities {
        resources: None,
        platform,
        intentd_version: "0.11.87".into(),
        capacity: MachineCapacity {
            running_agents: 0,
            agent_cap: 4,
            charged_memory_bytes: 0,
            memory_budget_bytes: None,
            reclaimable_agents: 0,
            host_memory_short: None,
        },
        providers,
        disabled_providers: vec![],
        observed_at: observed_at.into(),
        homes: None,
    }
}

fn machine(id: &str, caps: Option<MachineCapabilities>) -> ExposedMachine {
    ExposedMachine {
        id: id.into(),
        name: format!("{id}-name"),
        hosts: vec!["10.0.0.1".into()],
        port: 7443,
        tc_address: Some("100.64.0.1".into()),
        fingerprint: "ab".repeat(32),
        credential_id: ExecutorCredentialId::new(),
        platform: caps.as_ref().map(|c| c.platform),
        observed_at: caps.as_ref().map(|c| c.observed_at.clone()),
        capabilities: caps,
        state: RemoteMachineState::Standby,
        added_at: "2026-10-01T00:00:00Z".into(),
        last_connected_at: None,
        node_protocol: None,
        cloud: None,
    }
}

fn claude(models: &[&str]) -> Vec<ProviderCapability> {
    vec![provider("claude-code", ProviderStatus::SignedIn, models)]
}

/// The machine list plus the refresh outcome per machine (a machine
/// without one fails the test if refreshed).
#[derive(Default)]
struct Fake {
    rows: Vec<ExposedMachine>,
    refreshes: HashMap<String, std::result::Result<MachineCapabilities, RefreshFailure>>,
    refreshed: Mutex<Vec<String>>,
}

impl Fake {
    fn new(rows: Vec<ExposedMachine>) -> Self {
        Self {
            rows,
            ..Self::default()
        }
    }

    fn on_refresh(
        mut self,
        id: &str,
        outcome: std::result::Result<MachineCapabilities, RefreshFailure>,
    ) -> Self {
        self.refreshes.insert(id.into(), outcome);
        self
    }

    fn refreshed(&self) -> Vec<String> {
        self.refreshed.lock().unwrap().clone()
    }
}

impl PlacementMachines for Fake {
    fn machines(&self) -> BoxFuture<'_, Result<Vec<ExposedMachine>>> {
        Box::pin(async move { Ok(self.rows.clone()) })
    }

    fn refresh<'a>(
        &'a self,
        machine_id: &'a str,
    ) -> BoxFuture<'a, std::result::Result<MachineCapabilities, RefreshFailure>> {
        Box::pin(async move {
            self.refreshed.lock().unwrap().push(machine_id.to_owned());
            self.refreshes
                .get(machine_id)
                .cloned()
                .unwrap_or_else(|| panic!("unexpected refresh of {machine_id}"))
        })
    }
}

fn remote() -> AgentPlacement {
    AgentPlacement {
        target: Some(PlacementTarget::Remote),
        ..AgentPlacement::default()
    }
}

fn on(placement: &AgentPlacement, node_id: &str) -> AgentPlacement {
    AgentPlacement {
        node_id: Some(node_id.into()),
        ..placement.clone()
    }
}

fn request<'a>(placement: &'a AgentPlacement, model: Option<&'a str>) -> PlacementRequest<'a> {
    PlacementRequest {
        placement,
        provider: "claude-code",
        model,
        with_profile: false,
        machine_sign_in: false,
        profile_fallback: false,
    }
}

async fn select(fake: &Fake, request: PlacementRequest<'_>) -> Result<Vec<String>> {
    select_machines(fake, request, now())
        .await
        .map(|rows| rows.into_iter().map(|row| row.id).collect())
}

fn placement_failure(result: Result<Vec<String>>) -> PlacementUnavailable {
    match result {
        Err(Error::PlacementUnavailable(failure)) => *failure,
        other => panic!("expected placement-unavailable, got {other:?}"),
    }
}

fn model_failure(result: Result<Vec<String>>) -> ModelUnavailable {
    match result {
        Err(Error::ModelUnavailable(failure)) => *failure,
        other => panic!("expected model-unavailable, got {other:?}"),
    }
}

/// Candidates keep the user's order (the source lists machines in it),
/// whatever their running count or last use; a full machine drops out.
#[tokio::test]
async fn picks_in_the_users_order() {
    let mut busy = report(MAC, FRESH, claude(&["opus"]));
    busy.capacity.running_agents = 2;
    let mut full = report(MAC, FRESH, claude(&["opus"]));
    full.capacity.running_agents = full.capacity.agent_cap;
    let mut older = machine("older", Some(report(MAC, FRESH, claude(&["opus"]))));
    older.last_connected_at = Some("2026-10-30T00:00:00Z".into());
    let mut newer = machine("newer", Some(report(MAC, FRESH, claude(&["opus"]))));
    newer.last_connected_at = Some("2026-10-31T09:00:00Z".into());
    let unused = machine("never", Some(report(MAC, FRESH, claude(&["opus"]))));
    let fake = Fake::new(vec![
        machine("busy", Some(busy)),
        machine("full", Some(full)),
        older,
        unused,
        newer,
    ]);
    let placement = remote();
    assert_eq!(
        select(&fake, request(&placement, Some("opus")))
            .await
            .unwrap(),
        ["busy", "older", "never", "newer"]
    );
    assert!(
        fake.refreshed().is_empty(),
        "fresh reports are used as cached"
    );
}

#[tokio::test]
async fn filters_platform_installed_sign_in_and_model() {
    let fake = Fake::new(vec![
        machine("linux", Some(report(LINUX, FRESH, claude(&["opus"])))),
        machine(
            "missing",
            Some(report(
                MAC,
                FRESH,
                vec![provider(
                    "claude-code",
                    ProviderStatus::CliMissing,
                    &["opus"],
                )],
            )),
        ),
        machine(
            "prereq",
            Some(report(
                MAC,
                FRESH,
                vec![provider(
                    "claude-code",
                    ProviderStatus::PrerequisiteMissing,
                    &["opus"],
                )],
            )),
        ),
        machine(
            "out",
            Some(report(
                MAC,
                FRESH,
                vec![provider(
                    "claude-code",
                    ProviderStatus::SignedOut,
                    &["opus"],
                )],
            )),
        ),
        machine(
            "failed",
            Some(report(
                MAC,
                FRESH,
                vec![provider(
                    "claude-code",
                    ProviderStatus::AuthFailed,
                    &["opus"],
                )],
            )),
        ),
        machine(
            "unknown",
            Some(report(
                MAC,
                FRESH,
                vec![provider("claude-code", ProviderStatus::Unknown, &["opus"])],
            )),
        ),
        machine("sonnet-only", Some(report(MAC, FRESH, claude(&["sonnet"])))),
        machine(
            "codex-only",
            Some(report(
                MAC,
                FRESH,
                vec![provider("codex", ProviderStatus::SignedIn, &["opus"])],
            )),
        ),
        machine("ok", Some(report(MAC, FRESH, claude(&["opus", "sonnet"])))),
    ]);
    let placement = AgentPlacement {
        os: Some(NodeOs::Macos),
        ..remote()
    };
    let mut chosen = select(&fake, request(&placement, Some("opus")))
        .await
        .unwrap();
    chosen.sort();
    assert_eq!(chosen, ["ok", "unknown"]);

    // No model requested: any listed model will do.
    let mut chosen = select(&fake, request(&placement, None)).await.unwrap();
    chosen.sort();
    assert_eq!(chosen, ["ok", "sonnet-only", "unknown"]);
}

#[tokio::test]
async fn a_selected_profile_ignores_the_machines_own_sign_in() {
    let fake = Fake::new(vec![
        machine(
            "out",
            Some(report(
                MAC,
                FRESH,
                vec![provider(
                    "claude-code",
                    ProviderStatus::SignedOut,
                    &["opus"],
                )],
            )),
        ),
        machine(
            "failed",
            Some(report(
                MAC,
                FRESH,
                vec![provider(
                    "claude-code",
                    ProviderStatus::AuthFailed,
                    &["opus"],
                )],
            )),
        ),
        machine(
            "missing",
            Some(report(
                MAC,
                FRESH,
                vec![provider(
                    "claude-code",
                    ProviderStatus::CliMissing,
                    &["opus"],
                )],
            )),
        ),
    ]);
    let placement = remote();
    let mut chosen = select(
        &fake,
        PlacementRequest {
            with_profile: true,
            ..request(&placement, Some("opus"))
        },
    )
    .await
    .unwrap();
    chosen.sort();
    assert_eq!(chosen, ["failed", "out"], "installation still applies");
}

#[tokio::test]
async fn model_unavailable_lists_each_platform_matching_machine() {
    let fake = Fake::new(vec![
        machine(
            "mac",
            Some(report(MAC, FRESH, claude(&["sonnet", "haiku"]))),
        ),
        machine(
            "studio",
            Some(report(
                MAC,
                FRESH,
                vec![provider(
                    "claude-code",
                    ProviderStatus::SignedOut,
                    &["opus"],
                )],
            )),
        ),
        machine("linux", Some(report(LINUX, FRESH, claude(&["opus"])))),
    ]);
    let placement = AgentPlacement {
        os: Some(NodeOs::Macos),
        ..remote()
    };
    let failure = model_failure(select(&fake, request(&placement, Some("opus"))).await);
    assert_eq!(
        failure.data(),
        json!({
            "code": "model-unavailable",
            "provider": "claude-code",
            "model": "opus",
            "machines": [
                { "nodeId": "mac", "name": "mac-name",
                  "platform": { "os": "macos", "arch": "aarch64" },
                  "status": "signed-in", "models": ["sonnet", "haiku"], "observedAt": FRESH },
                { "nodeId": "studio", "name": "studio-name",
                  "platform": { "os": "macos", "arch": "aarch64" },
                  "status": "signed-out", "models": ["opus"], "observedAt": FRESH },
            ],
            "retryable": false,
        })
    );
    assert!(
        failure
            .message()
            .contains("isn't available on studio-name (macos/aarch64, claude-code: signed-out)"),
        "{}",
        failure.message()
    );
}

#[tokio::test]
async fn model_unavailable_without_a_model_names_the_provider_status() {
    let fake = Fake::new(vec![machine(
        "out",
        Some(report(
            MAC,
            FRESH,
            vec![provider(
                "claude-code",
                ProviderStatus::SignedOut,
                &["opus"],
            )],
        )),
    )]);
    let placement = remote();
    let failure = model_failure(select(&fake, request(&placement, None)).await);
    assert_eq!(
        failure.message(),
        "Provider \"claude-code\" can't start on out-name (macos/aarch64, status: signed-out)."
    );
    assert_eq!(failure.data()["model"], "");
}

/// A report listing `providers` and naming `disabled` as switched off on
/// the machine.
fn report_disabling(providers: Vec<ProviderCapability>, disabled: &[&str]) -> MachineCapabilities {
    MachineCapabilities {
        resources: None,
        disabled_providers: disabled.iter().map(|id| (*id).to_owned()).collect(),
        ..report(MAC, FRESH, providers)
    }
}

/// A provider switched off in the machine's own settings reads `disabled`,
/// not `cli-missing`, so the user knows to switch it on there rather than
/// install it; a provider merely absent stays `cli-missing`, and neither is
/// a placement candidate.
#[tokio::test]
async fn model_unavailable_reports_a_provider_switched_off_on_the_machine_as_disabled() {
    let fake = Fake::new(vec![
        machine(
            "off",
            Some(report_disabling(
                vec![provider("codex", ProviderStatus::SignedIn, &["gpt-5"])],
                &["claude-code"],
            )),
        ),
        machine(
            "absent",
            Some(report_disabling(
                vec![provider("codex", ProviderStatus::SignedIn, &["gpt-5"])],
                &["droid"],
            )),
        ),
    ]);
    let placement = remote();
    let failure = model_failure(select(&fake, request(&placement, Some("opus"))).await);
    assert_eq!(
        failure.data()["machines"],
        json!([
            { "nodeId": "off", "name": "off-name",
              "platform": { "os": "macos", "arch": "aarch64" },
              "status": "disabled", "models": [], "observedAt": FRESH },
            { "nodeId": "absent", "name": "absent-name",
              "platform": { "os": "macos", "arch": "aarch64" },
              "status": "cli-missing", "models": [], "observedAt": FRESH },
        ])
    );
    let message = failure.message();
    assert!(
        message.contains("claude-code is disabled on off-name (macos/aarch64)"),
        "{message}"
    );
    assert!(
        message
            .contains("isn't available on absent-name (macos/aarch64, claude-code: cli-missing)"),
        "{message}"
    );

    let failure = model_failure(select(&fake, request(&placement, None)).await);
    assert!(
        failure.message().starts_with(
            "Provider \"claude-code\" can't start: it is disabled on off-name (macos/aarch64)"
        ),
        "{}",
        failure.message()
    );
}

/// A machine that switched every provider off sends a report with no
/// providers, which is not the "no report yet" case: the provider reads
/// `disabled`, not `unknown`, and the report is not refreshed for it.
#[tokio::test]
async fn a_report_with_every_provider_disabled_reads_disabled_not_unknown() {
    let fake = Fake::new(vec![machine(
        "off",
        Some(report_disabling(vec![], &["claude-code", "codex"])),
    )]);
    let placement = remote();
    let failure = model_failure(select(&fake, request(&placement, Some("opus"))).await);
    assert_eq!(failure.machines[0].status, ProviderStatus::Disabled);
    assert!(!failure.retryable);
    assert!(fake.refreshed().is_empty(), "{:?}", fake.refreshed());
}

/// A report from a machine that does not send `disabledProviders` decodes
/// with none disabled: every absent provider stays `cli-missing`.
#[tokio::test]
async fn an_older_machines_report_keeps_absent_providers_cli_missing() {
    let mut value = serde_json::to_value(report(
        MAC,
        FRESH,
        vec![provider("codex", ProviderStatus::SignedIn, &["gpt-5"])],
    ))
    .unwrap();
    value.as_object_mut().unwrap().remove("disabledProviders");
    let caps: MachineCapabilities = serde_json::from_value(value).unwrap();
    let fake = Fake::new(vec![machine("old", Some(caps))]);
    let placement = remote();
    let failure = model_failure(select(&fake, request(&placement, Some("opus"))).await);
    assert_eq!(failure.machines[0].status, ProviderStatus::CliMissing);
}

#[tokio::test]
async fn model_unavailable_is_retryable_with_a_stale_list_or_an_unreachable_machine() {
    let mut stale = provider("claude-code", ProviderStatus::SignedIn, &["sonnet"]);
    stale.models_stale = true;
    // Refreshed first; the machine still could not refresh its list.
    let fake = Fake::new(vec![machine(
        "mac",
        Some(report(MAC, FRESH, vec![stale.clone()])),
    )])
    .on_refresh("mac", Ok(report(MAC, NOW, vec![stale])));
    let placement = remote();
    assert!(model_failure(select(&fake, request(&placement, Some("opus"))).await).retryable);
    assert_eq!(fake.refreshed(), ["mac"]);

    let fake = Fake::new(vec![
        machine("mac", Some(report(MAC, FRESH, claude(&["sonnet"])))),
        machine("away", None),
    ])
    .on_refresh("away", Err(RefreshFailure::Unreachable));
    assert!(model_failure(select(&fake, request(&placement, Some("opus"))).await).retryable);
}

#[tokio::test]
async fn refreshes_missing_stale_and_update_required_reports_first() {
    let mut needs_update = machine("updated", Some(report(MAC, FRESH, claude(&["sonnet"]))));
    needs_update.state = RemoteMachineState::UpdateRequired;
    let fake = Fake::new(vec![
        machine("fresh", Some(report(MAC, FRESH, claude(&["sonnet"])))),
        machine("stale", Some(report(MAC, STALE, claude(&["sonnet"])))),
        machine("new", None),
        needs_update,
        // A cached platform that cannot match is not dialed.
        machine("linux", Some(report(LINUX, STALE, claude(&["opus"])))),
    ])
    .on_refresh("stale", Ok(report(MAC, NOW, claude(&["opus"]))))
    .on_refresh("new", Ok(report(MAC, NOW, claude(&["opus"]))))
    .on_refresh("updated", Ok(report(MAC, NOW, claude(&["opus"]))));
    let placement = AgentPlacement {
        os: Some(NodeOs::Macos),
        ..remote()
    };
    let mut chosen = select(&fake, request(&placement, Some("opus")))
        .await
        .unwrap();
    chosen.sort();
    assert_eq!(chosen, ["new", "stale", "updated"]);
    assert_eq!(fake.refreshed(), ["stale", "new", "updated"]);
}

#[test]
fn a_report_is_stale_after_an_hour_or_when_unreadable() {
    assert!(!report_is_stale(Some(FRESH), now()));
    assert!(!report_is_stale(Some("2026-10-31T11:00:00Z"), now()));
    assert!(report_is_stale(Some(STALE), now()));
    assert!(report_is_stale(Some("yesterday"), now()));
    assert!(report_is_stale(None, now()));
}

#[tokio::test]
async fn no_capacity_names_the_limit_of_one_full_machine() {
    let mut full = report(MAC, FRESH, claude(&["opus"]));
    full.capacity.running_agents = 4;
    let fake = Fake::new(vec![machine("full", Some(full))]);
    let placement = remote();
    let failure = placement_failure(select(&fake, request(&placement, Some("opus"))).await);
    assert_eq!(failure.reason, PlacementUnavailableReason::NoCapacity);
    assert_eq!(
        failure.message(),
        "No capacity on full-name: 4 of 4 agents running"
    );
    let data = failure.data();
    assert_eq!(data["nodeId"], "full");
    assert_eq!(data["limit"], "count");
    assert_eq!(data["retryable"], true);
}

/// A machine at a limit that reports idle local agents takes them back
/// before it refuses, so it stays a candidate.
#[tokio::test]
async fn a_full_machine_with_idle_local_agents_stays_a_candidate() {
    let mut count = report(MAC, FRESH, claude(&["opus"]));
    count.capacity.running_agents = 4;
    count.capacity.reclaimable_agents = 1;
    let mut memory = report(MAC, FRESH, claude(&["opus"]));
    memory.capacity.charged_memory_bytes = 8 << 30;
    memory.capacity.memory_budget_bytes = Some(8 << 30);
    memory.capacity.host_memory_short = Some(true);
    memory.capacity.reclaimable_agents = 2;
    let fake = Fake::new(vec![
        machine("count", Some(count)),
        machine("memory", Some(memory)),
    ]);
    let chosen = select(&fake, request(&remote(), Some("opus")))
        .await
        .unwrap();
    assert_eq!(chosen, ["count", "memory"]);
}

/// Over the memory budget, a machine whose host still has headroom admits
/// (the budget only denies when the host is short), so it stays a
/// candidate. An older machine that omits the fact is refused as before.
#[tokio::test]
async fn an_over_budget_machine_with_host_headroom_stays_a_candidate() {
    let over = |short: Option<bool>| {
        let mut caps = report(MAC, FRESH, claude(&["opus"]));
        caps.capacity.running_agents = 1;
        caps.capacity.charged_memory_bytes = 47 << 30;
        caps.capacity.memory_budget_bytes = Some(40 << 30);
        caps.capacity.host_memory_short = short;
        caps
    };
    let fake = Fake::new(vec![
        machine("headroom", Some(over(Some(false)))),
        machine("short", Some(over(Some(true)))),
        machine("older", Some(over(None))),
    ]);
    let chosen = select(&fake, request(&remote(), Some("opus")))
        .await
        .unwrap();
    assert_eq!(chosen, ["headroom"]);
}

#[tokio::test]
async fn no_capacity_lists_each_full_machine_and_its_limit() {
    let mut count = report(MAC, FRESH, claude(&["opus"]));
    count.capacity.running_agents = 4;
    let mut memory = report(MAC, FRESH, claude(&["opus"]));
    memory.capacity.running_agents = 1;
    memory.capacity.charged_memory_bytes = 8 << 30;
    memory.capacity.memory_budget_bytes = Some(8 << 30);
    let fake = Fake::new(vec![
        machine("count", Some(count)),
        machine("memory", Some(memory)),
    ]);
    let placement = remote();
    let failure = placement_failure(select(&fake, request(&placement, Some("opus"))).await);
    assert_eq!(failure.reason, PlacementUnavailableReason::NoCapacity);
    assert_eq!(
        failure.data()["machines"],
        json!([
            { "nodeId": "count", "limit": "count", "runningAgents": 4, "agentCap": 4 },
            { "nodeId": "memory", "limit": "memory",
              "chargedMemoryBytes": 8u64 << 30, "memoryBudgetBytes": 8u64 << 30 },
        ])
    );
}

#[tokio::test]
async fn unsupported_platform_reports_what_is_supported() {
    let fake = Fake::new(vec![machine(
        "linux",
        Some(report(LINUX, FRESH, claude(&["opus"]))),
    )]);
    let placement = AgentPlacement {
        os: Some(NodeOs::Macos),
        ..remote()
    };
    let failure = placement_failure(select(&fake, request(&placement, Some("opus"))).await);
    assert_eq!(
        failure.reason,
        PlacementUnavailableReason::UnsupportedPlatform
    );
    assert_eq!(failure.availability.supported_platforms, [LINUX]);

    let named = on(&placement, "linux");
    let failure = placement_failure(select(&fake, request(&named, Some("opus"))).await);
    assert_eq!(
        failure.reason,
        PlacementUnavailableReason::UnsupportedPlatform
    );
    assert_eq!(failure.message(), "linux-name does not run macos");
}

#[tokio::test]
async fn a_named_machine_never_falls_back() {
    let fake = Fake::new(vec![
        machine("a", Some(report(MAC, FRESH, claude(&["sonnet"])))),
        machine("b", Some(report(MAC, FRESH, claude(&["opus"])))),
    ]);
    let placement = on(&remote(), "a");
    let failure = model_failure(select(&fake, request(&placement, Some("opus"))).await);
    assert_eq!(failure.machines.len(), 1);
    assert_eq!(failure.machines[0].node_id, "a");

    let placement = on(&remote(), "b");
    assert_eq!(
        select(&fake, request(&placement, Some("opus")))
            .await
            .unwrap(),
        ["b"]
    );
}

#[tokio::test]
async fn unknown_and_revoked_machines() {
    let mut revoked = machine("gone", Some(report(MAC, FRESH, claude(&["opus"]))));
    revoked.state = RemoteMachineState::Revoked;
    let fake = Fake::new(vec![revoked]);

    let placement = on(&remote(), "nope");
    let failure = placement_failure(select(&fake, request(&placement, None)).await);
    assert_eq!(failure.reason, PlacementUnavailableReason::MachineUnknown);
    assert_eq!(
        failure.message(),
        "No machine nope is exposed to this backend"
    );
    assert_eq!(failure.data()["retryable"], false);

    let placement = on(&remote(), "gone");
    let failure = placement_failure(select(&fake, request(&placement, None)).await);
    assert_eq!(failure.reason, PlacementUnavailableReason::MachineRevoked);
    assert_eq!(failure.message(), "gone-name revoked this backend's access");

    // Unnamed: revoked machines are not candidates.
    let placement = remote();
    let failure = placement_failure(select(&fake, request(&placement, None)).await);
    assert_eq!(failure.reason, PlacementUnavailableReason::MachineRevoked);
    assert!(fake.refreshed().is_empty());

    // No machine at all keeps the single-node shape.
    let failure = placement_failure(select(&Fake::new(vec![]), request(&placement, None)).await);
    assert_eq!(
        failure.reason,
        PlacementUnavailableReason::UnsupportedPlatform
    );
}

#[tokio::test]
async fn refresh_failures_of_the_only_candidates() {
    let placement = remote();
    let fake =
        Fake::new(vec![machine("away", None)]).on_refresh("away", Err(RefreshFailure::Unreachable));
    let failure = placement_failure(select(&fake, request(&placement, None)).await);
    assert_eq!(
        failure.reason,
        PlacementUnavailableReason::MachineUnreachable
    );
    assert_eq!(failure.data()["retryable"], true);
    let named = on(&remote(), "away");
    let failure = placement_failure(select(&fake, request(&named, None)).await);
    assert_eq!(failure.message(), "away-name is unreachable");

    let fake =
        Fake::new(vec![machine("gone", None)]).on_refresh("gone", Err(RefreshFailure::Revoked));
    let failure = placement_failure(select(&fake, request(&placement, None)).await);
    assert_eq!(failure.reason, PlacementUnavailableReason::MachineRevoked);
}

/// A machine on protocol 6 when this backend offers only 7 (stop
/// acknowledgement): the machine must update.
#[tokio::test]
async fn a_version_gap_is_machine_update_required() {
    let update = MachineUpdateRequired {
        machine_name: "old-name".into(),
        machine_version: "0.11.80".into(),
        backend_version: "0.11.90".into(),
        update: UpdateSide::for_ranges(
            ProtocolRange { min: 7, max: 7 },
            ProtocolRange { min: 6, max: 6 },
        ),
        hint: None,
        reason: None,
    };
    assert_eq!(update.update, UpdateSide::Machine);
    let mut old = machine("old", Some(report(MAC, STALE, claude(&["opus"]))));
    old.state = RemoteMachineState::UpdateRequired;
    let fake = Fake::new(vec![old]).on_refresh(
        "old",
        Err(RefreshFailure::UpdateRequired(Box::new(update.clone()))),
    );
    for placement in [remote(), on(&remote(), "old")] {
        match select(&fake, request(&placement, Some("opus"))).await {
            Err(Error::MachineUpdateRequired(failure)) => {
                assert_eq!(*failure, update);
                assert_eq!(
                    failure.message(),
                    "Update Intent on old-name (it runs 0.11.80; this backend needs 0.11.90 or newer)."
                );
            }
            other => panic!("expected machine-update-required, got {other:?}"),
        }
    }
    // A newer machine against an older backend: the backend must update.
    assert_eq!(
        UpdateSide::for_ranges(
            ProtocolRange { min: 6, max: 6 },
            ProtocolRange { min: 7, max: 7 }
        ),
        UpdateSide::Backend
    );
}

#[tokio::test]
async fn an_unreachable_candidate_does_not_hide_a_reachable_one() {
    let fake = Fake::new(vec![
        machine("away", None),
        machine("here", Some(report(MAC, FRESH, claude(&["opus"])))),
    ])
    .on_refresh("away", Err(RefreshFailure::Unreachable));
    let placement = remote();
    assert_eq!(
        select(&fake, request(&placement, Some("opus")))
            .await
            .unwrap(),
        ["here"]
    );
}

#[test]
fn help_lists_machines_providers_and_sign_in_without_routes() {
    let mut mac = machine(
        "d-mac",
        Some(report(
            MAC,
            FRESH,
            vec![
                provider("claude-code", ProviderStatus::SignedIn, &["opus", "sonnet"]),
                provider("codex", ProviderStatus::SignedOut, &[]),
                provider("droid", ProviderStatus::CliMissing, &["x"]),
            ],
        )),
    );
    mac.name = "Mac mini".into();
    let mut linux = machine("d-box", Some(report(LINUX, FRESH, claude(&["opus"]))));
    linux.last_connected_at = Some("2026-10-30T08:00:00Z".into());
    let mut revoked = machine("d-gone", None);
    revoked.state = RemoteMachineState::Revoked;
    let rows = [mac, linux, revoked];
    // codex is signed out there and this backend has no profile for it, so
    // it is not offered on that machine.
    let text =
        exposed_machines_help(&PlacementHelpInputs::new(&rows, &|id| id == "d-mac")).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(
        lines[0],
        "Remote placement (experimental): machines and cloud entries this backend can run agents on (2):"
    );
    assert_eq!(lines[1], PREFERENCE_LINE);
    assert_eq!(
        lines[2],
        format!(
            "1. \"Mac mini\" (nodeId `d-mac`, macos/aarch64, connected, report {FRESH}): claude-code signed-in [opus, sonnet]"
        )
    );
    assert_eq!(
        lines[3],
        format!(
            "2. \"d-box-name\" (nodeId `d-box`, linux/x86_64, last seen 2026-10-30T08:00:00Z, report {FRESH}): claude-code signed-in [opus]"
        )
    );
    assert!(lines[4].starts_with("To run an agent on one, pass `placement"));
    assert!(text.contains("`profile-not-remote-compatible`"), "{text}");
    assert!(text.contains("Only the user can switch it"), "{text}");
    assert_eq!(text.lines().last(), Some(REMOTE_LONG_COMMANDS_HINT));
    for secret in ["10.0.0.1", "100.64.0.1", "7443", &"ab".repeat(32), "d-gone"] {
        assert!(!text.contains(secret), "{secret} leaked: {text}");
    }
    assert_eq!(
        exposed_machines_help(&PlacementHelpInputs::new(&[], &|_| false)),
        None
    );
}

#[test]
fn help_caps_models_machines_and_bytes() {
    let many: Vec<String> = (0..15).map(|i| format!("model-{i}")).collect();
    let refs: Vec<&str> = many.iter().map(String::as_str).collect();
    let rows: Vec<ExposedMachine> = (0..12)
        .map(|i| machine(&format!("m{i}"), Some(report(MAC, FRESH, claude(&refs)))))
        .collect();
    let text = exposed_machines_help(&PlacementHelpInputs::new(&rows, &|_| false)).unwrap();
    assert!(text.contains("model-9, +5 more]"), "{text}");
    assert!(!text.contains("model-10"));
    assert_eq!(
        text.lines().filter(|l| l.contains(". \"m")).count(),
        HELP_MAX_MACHINES
    );
    assert!(text.contains(
        "- … 4 more not shown; a `model-unavailable` error lists every machine's models."
    ));

    // Long names hit the byte budget before the machine cap.
    let wide: Vec<ExposedMachine> = (0..8)
        .map(|i| {
            let mut row = machine(&format!("w{i}"), Some(report(MAC, FRESH, claude(&refs))));
            row.name = "n".repeat(1500);
            row
        })
        .collect();
    let text = exposed_machines_help(&PlacementHelpInputs::new(&wide, &|_| false)).unwrap();
    let listed = text.lines().filter(|l| l.contains(". \"nnn")).count();
    assert!(listed < 8 && listed > 0, "{listed}");
    assert!(text.contains(&format!("- … {} more not shown", 8 - listed)));
}

fn profile(base: &str, id: &str, name: &str, remote: ProfileRemote) -> PlacementProfile {
    PlacementProfile {
        provider_ref: format!("{base}@{id}"),
        base_provider: base.into(),
        name: name.into(),
        backup: false,
        remote,
    }
}

#[test]
fn help_lists_profiles_with_their_syntax_and_remote_compatibility() {
    let rows = [machine(
        "d-mac",
        Some(report(MAC, FRESH, claude(&["opus"]))),
    )];
    let mut work = profile("claude-code", "pw1", "Work", ProfileRemote::Compatible);
    work.backup = true;
    let profiles = [
        work,
        profile(
            "codex",
            "px2",
            "Personal",
            ProfileRemote::Incompatible {
                keys: vec!["CODEX_HOME".into()],
            },
        ),
        profile("claude-code", "pu3", "Unread", ProfileRemote::Unknown),
        profile("codex", "pe4", "Empty", ProfileRemote::NoEnv),
    ];
    let defaults = [
        (
            "claude-code".to_owned(),
            ProfileRemote::Incompatible {
                keys: vec!["CLAUDE_CONFIG_DIR".to_owned()],
            },
        ),
        ("codex".to_owned(), ProfileRemote::Unknown),
    ];
    let inputs = PlacementHelpInputs {
        profiles: &profiles,
        incompatible_defaults: &defaults,
        ..PlacementHelpInputs::new(&rows, &|_| true)
    };
    let text = exposed_machines_help(&inputs).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    let at = lines
        .iter()
        .position(|l| l.starts_with("Provider profiles"))
        .unwrap();
    assert_eq!(
        lines[at],
        "Provider profiles (held by this backend, usable on every machine that has the base provider; select one with `provider: \"<base>@<profileId>\"`):"
    );
    assert_eq!(lines[at + 1], "- `claude-code@pw1` \"Work\" (backup)");
    assert_eq!(
        lines[at + 2],
        "- `codex@px2` \"Personal\": not remote-compatible (sets `CODEX_HOME`, an account folder on this backend)"
    );
    assert_eq!(
        lines[at + 3],
        "- `claude-code@pu3` \"Unread\": remote compatibility unknown (settings unreadable)"
    );
    assert_eq!(
        lines[at + 4],
        "- `codex@pe4` \"Empty\": has no environment variables to send, so it cannot run on another machine"
    );
    assert_eq!(
        lines[at + 5],
        "- Default `claude-code`: not remote-compatible (sets `CLAUDE_CONFIG_DIR`, an account folder on this backend)"
    );
    assert_eq!(
        lines[at + 6],
        "- Default `codex`: remote compatibility unknown (settings unreadable)"
    );
    assert!(
        lines[at + 7].starts_with("To run an agent on one"),
        "{text}"
    );
}

#[test]
fn help_without_profiles_has_no_profile_block() {
    let rows = [machine(
        "d-mac",
        Some(report(MAC, FRESH, claude(&["opus"]))),
    )];
    let text = exposed_machines_help(&PlacementHelpInputs::new(&rows, &|_| true)).unwrap();
    assert!(!text.contains("Provider profiles"), "{text}");
}

#[test]
fn help_caps_the_profile_list() {
    let rows = [machine(
        "d-mac",
        Some(report(MAC, FRESH, claude(&["opus"]))),
    )];
    let profiles: Vec<PlacementProfile> = (0..HELP_MAX_PROFILES + 3)
        .map(|i| {
            profile(
                "claude-code",
                &format!("p{i}"),
                "n",
                ProfileRemote::Compatible,
            )
        })
        .collect();
    let inputs = PlacementHelpInputs {
        profiles: &profiles,
        ..PlacementHelpInputs::new(&rows, &|_| true)
    };
    let text = exposed_machines_help(&inputs).unwrap();
    assert_eq!(
        text.lines()
            .filter(|l| l.starts_with("- `claude-code@"))
            .count(),
        HELP_MAX_PROFILES
    );
    assert!(text.contains("- … 3 more profiles not shown."), "{text}");
}

#[test]
fn help_marks_providers_the_backend_has_not_enabled() {
    let rows = [machine(
        "d-mac",
        Some(report(
            MAC,
            FRESH,
            vec![
                provider("claude-code", ProviderStatus::SignedIn, &["opus"]),
                provider("codex", ProviderStatus::SignedIn, &["gpt-5"]),
            ],
        )),
    )];
    let inputs = PlacementHelpInputs {
        disabled: &|id| id == "codex",
        ..PlacementHelpInputs::new(&rows, &|_| true)
    };
    let text = exposed_machines_help(&inputs).unwrap();
    assert!(
        text.contains(
            ": claude-code signed-in [opus]; codex signed-in [gpt-5], not enabled on this backend (Settings → Providers)\n"
        ),
        "{text}"
    );
}

#[test]
fn help_says_the_default_configuration_travels_before_the_machine_login() {
    let rows = [machine(
        "d-mac",
        Some(report(MAC, FRESH, claude(&["opus"]))),
    )];
    let text = exposed_machines_help(&PlacementHelpInputs::new(&rows, &|_| true)).unwrap();
    assert!(
        text.contains(
            "runs with the selected provider profile's environment, or the provider's Default configuration settings when no profile is selected"
        ),
        "{text}"
    );
    assert!(
        text.contains("only when the user marked that configuration for remote machines"),
        "{text}"
    );
    assert!(
        text.contains("uses the machine's own provider sign-in when the Default sends nothing"),
        "{text}"
    );
    assert!(!text.contains("or with the machine's own provider login when no profile is selected"));
}

#[test]
fn stable_help_lists_identity_only_in_the_users_order() {
    let mut mac = machine(
        "d-mac",
        Some(report(
            MAC,
            FRESH,
            vec![provider("claude-code", ProviderStatus::SignedIn, &["opus"])],
        )),
    );
    mac.name = "Mac mini".into();
    mac.last_connected_at = Some("2026-10-30T08:00:00Z".into());
    let mut fresh = machine("d-new", None);
    fresh.name = "Attic box".into();
    let mut revoked = machine("d-gone", None);
    revoked.state = RemoteMachineState::Revoked;
    let rows = [mac, fresh, revoked];
    let text = stable_machines_help(&PlacementHelpInputs::new(&rows, &|id| id == "d-mac")).unwrap();
    assert_eq!(
        text,
        "Remote placement (experimental): machines exposed to this backend:\n\
         Listed in the user's order of preference. When several can run what you need, use the first; pick a later one only when the task needs it (platform, model, capacity).\n\
         1. \"Mac mini\" (nodeId `d-mac`, macos/aarch64)\n\
         2. \"Attic box\" (nodeId `d-new`, platform unknown)\n\
         Before you choose a machine, provider or model for a remote agent, confirm it with `ws.agent.machineModels(nodeId?, { provider?, model? }?)`: each machine's state, provider sign-in status and full model list. How to place one: `ws.help(\"agent\")`.\n\
         On a remote machine, run anything over 30 s with `ws.script.start`; shell background jobs never wake you."
    );
    assert_eq!(
        stable_machines_help(&PlacementHelpInputs::new(&rows, &|_| false)).as_deref(),
        Some(text.as_str())
    );

    let profiles = [profile(
        "claude-code",
        "pw1",
        "Work",
        ProfileRemote::Compatible,
    )];
    let with_profiles = PlacementHelpInputs {
        profiles: &profiles,
        ..PlacementHelpInputs::new(&rows, &|id| id == "d-mac")
    };
    assert_eq!(
        stable_machines_help(&with_profiles).as_deref(),
        Some(text.as_str()),
        "profiles stay out of the prompt text"
    );
    let reference = stable_machines_reference(&with_profiles).unwrap();
    assert!(
        reference.contains("- `claude-code@pw1` \"Work\"\n"),
        "{reference}"
    );
    assert!(reference.starts_with(
        "Remote placement (experimental): machines exposed to this backend:\nListed in the user's order of preference."
    ));
    assert!(reference.contains("\n1. \"Mac mini\""), "{reference}");
    assert!(reference.contains(
        "\n  ws.agent.machineModels(nodeId?, { provider?, model? }?) → { machines }  // Experimental."
    ));
    assert!(
        reference.contains("`standby` (ready on demand"),
        "{reference}"
    );
    assert!(!reference.contains("`disconnected`"), "{reference}");
    assert!(reference.contains("To run an agent on one, pass `placement"));
    assert!(reference.contains("Only the user can switch it"));
    assert_eq!(reference.lines().last(), Some(REMOTE_LONG_COMMANDS_HINT));
    for text in [&text, &reference] {
        for live in [
            FRESH,
            "2026-10-30",
            "signed-in",
            "opus",
            // A machine line's live state; the lookup's doc line names the
            // state values, so the bare word may appear.
            ", connected",
            ", unreachable",
            "needs an Intent update",
            "last seen",
            "d-gone",
        ] {
            assert!(!text.contains(live), "{live} in {text}");
        }
        for secret in ["10.0.0.1", "100.64.0.1", "7443", &"ab".repeat(32)] {
            assert!(!text.contains(secret), "{secret} leaked: {text}");
        }
    }
    assert_eq!(
        stable_machines_help(&PlacementHelpInputs::new(&[], &|_| false)),
        None
    );
    assert_eq!(
        stable_machines_reference(&PlacementHelpInputs::new(&[], &|_| false)),
        None
    );
}

#[test]
fn stable_help_caps_machines_and_points_at_the_lookup() {
    let rows: Vec<ExposedMachine> = (0..12)
        .map(|i| {
            machine(
                &format!("m{i:02}"),
                Some(report(MAC, FRESH, claude(&["opus"]))),
            )
        })
        .collect();
    let text = stable_machines_help(&PlacementHelpInputs::new(&rows, &|_| false)).unwrap();
    assert_eq!(
        text.lines().filter(|l| l.contains(". \"m")).count(),
        HELP_MAX_MACHINES
    );
    assert!(text.contains("8. \"m07-name\""), "{text}");
    assert!(!text.contains("m08"), "{text}");
    assert!(text.contains("- … 4 more; `ws.agent.machineModels()` lists them all.\n"));
}

#[test]
fn a_requested_model_matches_its_listed_id_or_an_alias_of_it() {
    for (listed, requested, expected) in [
        ("claude-opus-4-1", "claude-opus-4-1", true),
        ("claude-opus-4-1", "Claude-Opus-4-1", true),
        ("claude-opus-4-1", "opus", true),
        ("claude-opus-4-1", "opus-4-1", true),
        ("claude-opus-4-1", "opus-4", true),
        ("claude-opus-4-1", "sonnet", false),
        ("claude-opus-4-1", "opus-4-5", false),
        ("gpt-5-codex", "gpt-5", true),
        ("gpt-5", "gpt-5-codex", false),
        ("gpt-5", "", false),
    ] {
        assert_eq!(
            model_listed(listed, requested),
            expected,
            "{listed} / {requested}"
        );
    }
}

/// A machine's welcome right after remote agents were turned on carries no
/// providers yet; placement asks for a fresh report instead of refusing.
#[tokio::test]
async fn a_report_without_providers_is_refreshed() {
    let fake = Fake::new(vec![machine("early", Some(report(MAC, FRESH, vec![])))])
        .on_refresh("early", Ok(report(MAC, NOW, claude(&["opus"]))));
    let placement = remote();
    assert_eq!(
        select(&fake, request(&placement, Some("opus")))
            .await
            .unwrap(),
        ["early"]
    );
    assert_eq!(fake.refreshed(), ["early"]);
}

/// A reachable machine that is slow to report keeps its cached report: an
/// empty one gives a retryable `model-unavailable` with status unknown, a
/// usable one still takes the agent.
#[tokio::test]
async fn a_slow_report_keeps_the_cached_one_and_is_retryable() {
    let fake = Fake::new(vec![machine("early", Some(report(MAC, FRESH, vec![])))])
        .on_refresh("early", Err(RefreshFailure::Slow));
    let placement = remote();
    let failure = model_failure(select(&fake, request(&placement, None)).await);
    assert!(failure.retryable);
    assert_eq!(failure.machines[0].status, ProviderStatus::Unknown);

    let fake = Fake::new(vec![machine(
        "stale",
        Some(report(MAC, STALE, claude(&["opus"]))),
    )])
    .on_refresh("stale", Err(RefreshFailure::Slow));
    assert_eq!(
        select(&fake, request(&placement, Some("opus")))
            .await
            .unwrap(),
        ["stale"]
    );
}

/// A machine with no report yet that is slow to send one is not taken as
/// unsupported: the refusal names it and is retryable.
#[tokio::test]
async fn a_slow_machine_without_a_report_is_a_retryable_refusal() {
    let fake = Fake::new(vec![machine("new", None)]).on_refresh("new", Err(RefreshFailure::Slow));
    let unnamed = remote();
    let failure = placement_failure(select(&fake, request(&unnamed, None)).await);
    assert_eq!(
        failure.reason,
        PlacementUnavailableReason::MachineUnreachable
    );
    assert_eq!(failure.data()["retryable"], true);

    let named = on(&remote(), "new");
    let failure = placement_failure(select(&fake, request(&named, None)).await);
    assert_eq!(
        failure.reason,
        PlacementUnavailableReason::MachineUnreachable
    );
    assert_eq!(failure.data()["nodeId"], "new");
    assert_eq!(failure.data()["retryable"], true);
}

/// A fresh report whose provider models are still being discovered (the
/// machine's quick first list: empty and stale) is refreshed when it cannot
/// answer the requested model, for named and unnamed placement.
#[tokio::test]
async fn a_stale_model_list_that_lacks_the_model_is_refreshed() {
    let mut primed = provider("claude-code", ProviderStatus::Unknown, &[]);
    primed.models_stale = true;
    for placement in [remote(), on(&remote(), "early")] {
        let fake = Fake::new(vec![machine(
            "early",
            Some(report(MAC, FRESH, vec![primed.clone()])),
        )])
        .on_refresh("early", Ok(report(MAC, NOW, claude(&["opus"]))));
        assert_eq!(
            select(&fake, request(&placement, Some("opus")))
                .await
                .unwrap(),
            ["early"]
        );
        assert_eq!(fake.refreshed(), ["early"]);
    }

    // Still discovering: the refusal stays retryable, and the next attempt
    // asks again.
    let fake = Fake::new(vec![machine(
        "early",
        Some(report(MAC, FRESH, vec![primed.clone()])),
    )])
    .on_refresh("early", Err(RefreshFailure::Slow));
    let placement = remote();
    assert!(model_failure(select(&fake, request(&placement, Some("opus"))).await).retryable);
    assert!(model_failure(select(&fake, request(&placement, Some("opus"))).await).retryable);
    assert_eq!(fake.refreshed(), ["early", "early"]);

    // A stale list that has the model, or a request without one, decides
    // on the cached report.
    let mut listed = provider("claude-code", ProviderStatus::SignedIn, &["opus"]);
    listed.models_stale = true;
    let fake = Fake::new(vec![
        machine("listed", Some(report(MAC, FRESH, vec![listed]))),
        machine("primed", Some(report(MAC, FRESH, vec![primed]))),
    ]);
    let mut chosen = select(&fake, request(&placement, None)).await.unwrap();
    chosen.sort();
    assert_eq!(chosen, ["listed", "primed"]);
    assert!(fake.refreshed().is_empty());
}

fn switch_check(
    rows: &[ExposedMachine],
    node_id: &str,
    provider: &str,
    model: Option<&str>,
    with_profile: bool,
) -> Result<()> {
    let placement = on(&remote(), node_id);
    check_switch_on_machine(
        rows,
        node_id,
        PlacementRequest {
            placement: &placement,
            provider,
            model,
            with_profile,
            machine_sign_in: false,
            profile_fallback: false,
        },
        now(),
    )
}

/// A running remote agent's switch is judged on its own machine's cached
/// report, with placement's sign-in and model rules and no connect: the
/// model listed (or an alias of it), the provider usable or a profile
/// selected.
#[test]
fn a_switch_is_judged_on_the_agents_machine_report() {
    let rows = vec![
        machine(
            "mac",
            Some(report(
                MAC,
                STALE,
                vec![
                    provider(
                        "claude-code",
                        ProviderStatus::SignedIn,
                        &["claude-opus-4-1"],
                    ),
                    provider("codex", ProviderStatus::SignedOut, &["gpt-5"]),
                ],
            )),
        ),
        machine("other", Some(report(MAC, FRESH, claude(&["sonnet"])))),
    ];
    switch_check(&rows, "mac", "claude-code", Some("opus"), false).expect("alias of a listed id");
    switch_check(&rows, "mac", "claude-code", None, false).expect("provider default");
    switch_check(&rows, "mac", "codex", Some("gpt-5"), true).expect("a profile skips sign-in");

    let Err(Error::ModelUnavailable(failure)) =
        switch_check(&rows, "mac", "claude-code", Some("sonnet"), false)
    else {
        panic!("expected model-unavailable");
    };
    assert_eq!(failure.model, "sonnet");
    assert_eq!(failure.machines.len(), 1, "only the agent's machine");
    assert_eq!(failure.machines[0].node_id, "mac");
    assert!(!failure.retryable);

    let Err(Error::ModelUnavailable(failure)) =
        switch_check(&rows, "mac", "codex", Some("gpt-5"), false)
    else {
        panic!("expected model-unavailable for a signed-out provider");
    };
    assert_eq!(failure.machines[0].status, ProviderStatus::SignedOut);
}

/// A switch on a machine with no stored report says `unknown` (nothing is
/// known of its providers), never `cli-missing`; one whose report names
/// the provider as switched off there says `disabled`.
#[test]
fn a_switch_without_a_report_reads_unknown_and_a_disabled_provider_disabled() {
    let mut unreported = machine("bare", None);
    unreported.platform = Some(MAC);
    let rows = vec![
        unreported,
        machine("off", Some(report_disabling(vec![], &["codex"]))),
    ];
    let status = |node_id: &str| match switch_check(&rows, node_id, "codex", Some("gpt-5"), false) {
        Err(Error::ModelUnavailable(failure)) => failure.machines[0].status,
        other => panic!("expected model-unavailable, got {other:?}"),
    };
    assert_eq!(status("bare"), ProviderStatus::Unknown);
    assert_eq!(status("off"), ProviderStatus::Disabled);
}

#[test]
fn a_switch_on_a_removed_or_revoked_machine_is_refused() {
    let mut revoked = machine("gone", Some(report(MAC, FRESH, claude(&["opus"]))));
    revoked.state = RemoteMachineState::Revoked;
    let rows = vec![revoked];
    let reason = |node_id: &str| match switch_check(&rows, node_id, "claude-code", None, false) {
        Err(Error::PlacementUnavailable(failure)) => failure.reason,
        other => panic!("expected placement-unavailable, got {other:?}"),
    };
    assert_eq!(reason("nope"), PlacementUnavailableReason::MachineUnknown);
    assert_eq!(reason("gone"), PlacementUnavailableReason::MachineRevoked);
}

fn remote_machine_data(result: Result<()>) -> serde_json::Value {
    match result {
        Err(Error::RemoteMachine(failure)) => failure.data.clone(),
        other => panic!("expected a remote machine error, got {other:?}"),
    }
}

fn signed_out_fleet() -> Fake {
    Fake::new(vec![
        machine(
            "out",
            Some(report(
                MAC,
                FRESH,
                vec![provider(
                    "claude-code",
                    ProviderStatus::SignedOut,
                    &["opus"],
                )],
            )),
        ),
        machine(
            "failed",
            Some(report(
                MAC,
                FRESH,
                vec![provider(
                    "claude-code",
                    ProviderStatus::AuthFailed,
                    &["opus"],
                )],
            )),
        ),
        machine(
            "missing",
            Some(report(
                MAC,
                FRESH,
                vec![provider(
                    "claude-code",
                    ProviderStatus::CliMissing,
                    &["opus"],
                )],
            )),
        ),
    ])
}

/// A machine sign-in launch (the Default sending nothing) whose only
/// obstacle is the machines' sign-in is refused as `machine-not-signed-in`,
/// naming those machines; other launches keep `model-unavailable`.
#[tokio::test]
async fn a_machine_sign_in_launch_on_signed_out_machines_is_machine_not_signed_in() {
    let fake = signed_out_fleet();
    let placement = remote();
    let result = select(
        &fake,
        PlacementRequest {
            machine_sign_in: true,
            ..request(&placement, Some("opus"))
        },
    )
    .await
    .map(|_| ());
    let data = remote_machine_data(result);
    assert_eq!(data["code"], "machine-not-signed-in");
    assert_eq!(data["providerRef"], "claude-code");
    let mut names: Vec<String> = data["machines"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            format!(
                "{}:{}",
                m["nodeId"].as_str().unwrap(),
                m["status"].as_str().unwrap()
            )
        })
        .collect();
    names.sort();
    assert_eq!(names, ["failed:auth-failed", "out:signed-out"]);
    assert_eq!(data["retryable"], false);

    model_failure(select(&fake, request(&placement, Some("opus"))).await);
    // A model no machine lists is still model-unavailable.
    model_failure(
        select(
            &fake,
            PlacementRequest {
                machine_sign_in: true,
                ..request(&placement, Some("sonnet"))
            },
        )
        .await,
    );
}

#[tokio::test]
async fn a_machine_sign_in_launch_still_tries_an_unknown_sign_in() {
    let fake = Fake::new(vec![machine(
        "unknown",
        Some(report(
            MAC,
            FRESH,
            vec![provider("claude-code", ProviderStatus::Unknown, &["opus"])],
        )),
    )]);
    let placement = remote();
    let chosen = select(
        &fake,
        PlacementRequest {
            machine_sign_in: true,
            ..request(&placement, Some("opus"))
        },
    )
    .await
    .unwrap();
    assert_eq!(chosen, ["unknown"]);
}

#[test]
fn a_machine_sign_in_switch_on_a_signed_out_machine_is_machine_not_signed_in() {
    let rows = vec![machine(
        "mac",
        Some(report(
            MAC,
            FRESH,
            vec![provider("codex", ProviderStatus::SignedOut, &["gpt-5"])],
        )),
    )];
    let placement = on(&remote(), "mac");
    let data = remote_machine_data(check_switch_on_machine(
        &rows,
        "mac",
        PlacementRequest {
            placement: &placement,
            provider: "codex",
            model: Some("gpt-5"),
            with_profile: false,
            machine_sign_in: true,
            profile_fallback: false,
        },
        now(),
    ));
    assert_eq!(data["code"], "machine-not-signed-in");
    assert_eq!(data["machines"][0]["name"], "mac-name");
}

/// A provider shows for a machine only when the machine's own sign-in can
/// run it (signed in or unknown), or when this backend can send a
/// remote-compatible profile for it and its CLI is installed there.
#[test]
fn help_hides_a_signed_out_provider_without_a_remote_compatible_profile() {
    let rows = [machine(
        "d-mac",
        Some(report(
            MAC,
            FRESH,
            vec![
                provider("claude-code", ProviderStatus::Unknown, &["opus"]),
                provider("codex", ProviderStatus::SignedOut, &["gpt-5"]),
            ],
        )),
    )];
    let hidden = exposed_machines_help(&PlacementHelpInputs::new(&rows, &|_| true)).unwrap();
    assert!(hidden.contains("claude-code unknown [opus]"), "{hidden}");
    assert!(!hidden.contains("codex"), "{hidden}");

    let bases = ["codex".to_owned()];
    let shown = exposed_machines_help(&PlacementHelpInputs {
        remote_profile_bases: &bases,
        ..PlacementHelpInputs::new(&rows, &|_| true)
    })
    .unwrap();
    assert!(
        shown.contains("codex signed-out [gpt-5], with a profile marked for remote machines"),
        "{shown}"
    );
}

/// A plain Default with a marked profile to fall back on keeps a machine
/// signed out of the provider as a candidate (its CLI installed); the
/// backend sends the profile after choosing it. Without one it does not.
#[tokio::test]
async fn a_profile_fallback_keeps_signed_out_machines_as_candidates() {
    let fake = signed_out_fleet();
    let placement = remote();
    let mut chosen = select(
        &fake,
        PlacementRequest {
            machine_sign_in: true,
            profile_fallback: true,
            ..request(&placement, Some("opus"))
        },
    )
    .await
    .unwrap();
    chosen.sort();
    assert_eq!(chosen, ["failed", "out"], "a missing CLI is still out");
}

fn cloud_entry(id: &str, name: &str) -> HelpCloudEntry {
    HelpCloudEntry {
        id: id.to_owned(),
        name: name.to_owned(),
        providers: vec!["claude-code".to_owned(), "codex".to_owned()],
    }
}

/// Cloud entries are rows too, and every list follows the saved order; a
/// machine the order does not name yet comes last.
#[test]
fn help_lists_machines_and_cloud_entries_in_the_saved_order() {
    use crate::machine_order::MachineOrderKey;
    let mut alpha = machine("m-a", Some(report(MAC, FRESH, claude(&["opus"]))));
    alpha.name = "Alpha".into();
    let mut beta = machine("m-b", Some(report(LINUX, FRESH, claude(&["opus"]))));
    beta.name = "Beta".into();
    let mut late = machine("m-c", None);
    late.name = "Gamma".into();
    let rows = [alpha, beta, late];
    let entries = [cloud_entry("e2b", "E2B")];
    let order = [
        MachineOrderKey::Cloud {
            cloud_machine_id: "e2b".into(),
        },
        MachineOrderKey::Local,
        MachineOrderKey::Machine {
            node_id: "m-b".into(),
        },
        MachineOrderKey::Machine {
            node_id: "m-a".into(),
        },
    ];
    let inputs = PlacementHelpInputs {
        cloud_entries: &entries,
        order: &order,
        ..PlacementHelpInputs::new(&rows, &|_| false)
    };
    let text = stable_machines_help(&inputs).unwrap();
    assert!(
        text.contains(
            "1. \"E2B\" (cloudMachineId `e2b`, cloud: a new sandbox for each agent; claude-code, codex)\n\
             2. \"Beta\" (nodeId `m-b`, linux/x86_64)\n\
             3. \"Alpha\" (nodeId `m-a`, macos/aarch64)\n\
             4. \"Gamma\" (nodeId `m-c`, platform unknown)\n"
        ),
        "{text}"
    );
    let legacy_text = exposed_machines_help(&inputs).unwrap();
    let numbered: Vec<&str> = legacy_text
        .lines()
        .filter(|line| line.starts_with(|c: char| c.is_ascii_digit()))
        .collect();
    assert_eq!(numbered.len(), 4, "{legacy_text}");
    assert!(
        numbered[0].starts_with("1. \"E2B\" (cloudMachineId `e2b`"),
        "{legacy_text}"
    );
    assert!(
        numbered[1].starts_with("2. \"Beta\" (nodeId `m-b`"),
        "{legacy_text}"
    );
    assert!(legacy_text.contains("Listed in the user's order of preference."));

    let reordered = [
        MachineOrderKey::Machine {
            node_id: "m-a".into(),
        },
        MachineOrderKey::Cloud {
            cloud_machine_id: "e2b".into(),
        },
        MachineOrderKey::Machine {
            node_id: "m-b".into(),
        },
    ];
    let moved = stable_machines_help(&PlacementHelpInputs {
        order: &reordered,
        ..inputs
    })
    .unwrap();
    assert_ne!(moved, text, "a reorder changes the text");
    assert!(moved.contains("1. \"Alpha\""), "{moved}");

    let only_cloud = stable_machines_help(&PlacementHelpInputs {
        cloud_entries: &entries,
        ..PlacementHelpInputs::new(&[], &|_| false)
    })
    .unwrap();
    assert!(
        only_cloud.contains("1. \"E2B\" (cloudMachineId `e2b`"),
        "{only_cloud}"
    );
}

/// Harness 3.16: the prompt text says the backend places agents by the
/// user's machine strategy, `ws.help("agent")` still shows each machine's
/// load, and the lookup's
/// line documents `load` and `local`. The identity list is unchanged and
/// the text still carries no live facts.
#[test]
fn load_aware_help_points_at_each_machines_load() {
    let mut mac = machine(
        "d-mac",
        Some(report(
            MAC,
            FRESH,
            vec![provider("claude-code", ProviderStatus::SignedIn, &["opus"])],
        )),
    );
    mac.name = "Mac mini".into();
    let rows = [mac];
    let inputs = PlacementHelpInputs::new(&rows, &|_| false);
    let text = load_aware_machines_help(&inputs).unwrap();
    assert_eq!(
        text,
        "Remote placement (experimental): machines exposed to this backend:\n\
         Listed in the user's order of preference. You need not pick one: the backend places agents by the user's machine strategy.\n\
         1. \"Mac mini\" (nodeId `d-mac`, macos/aarch64)\n\
         Before you choose a machine, provider or model for a remote agent, confirm it with `ws.agent.machineModels(nodeId?, { provider?, model? }?)`: each machine's state, sign-in status, full model list and load. How to place one: `ws.help(\"agent\")`.\n\
         On a remote machine, run anything over 30 s with `ws.script.start`; shell background jobs never wake you."
    );
    let stable = stable_machines_help(&inputs).unwrap();
    assert!(
        text.len() <= stable.len(),
        "3.16's prompt text stays within 3.15's length (context budget)"
    );
    assert_eq!(
        text.lines().nth(2),
        stable.lines().nth(2),
        "the identity list is 3.15's"
    );

    let reference = load_aware_machines_reference(&inputs).unwrap();
    assert!(reference.starts_with(&format!(
        "Remote placement (experimental): machines exposed to this backend:\n{LOAD_PREFERENCE_LINE}\n1. \"Mac mini\""
    )));
    for doc in [
        "→ { machines, local? }  // Experimental.",
        "`standby` (ready on demand",
        "`load: { runningAgents, agentCap, cpuPercent?, memoryUsedBytes?, memoryTotalBytes?, loadAveragePercent? }`",
        "`runningAgents` (this backend's agents there)",
        "`local` is this backend's host in the same shape, counting every agent it runs",
        "the whole host's CPU use",
        "has no `load`",
        "the backend places agents itself",
    ] {
        assert!(reference.contains(doc), "{doc} missing: {reference}");
    }
    assert!(!reference.contains("`disconnected`"), "{reference}");
    assert!(reference.contains("To run an agent on one, pass `placement"));
    assert_eq!(reference.lines().last(), Some(REMOTE_LONG_COMMANDS_HINT));
    for live in [FRESH, "2026-10-30", "signed-in", "opus", "last seen"] {
        assert!(!text.contains(live), "{live} in {text}");
        assert!(!reference.contains(live), "{live} in {reference}");
    }
    let empty = PlacementHelpInputs::new(&[], &|_| false);
    assert_eq!(load_aware_machines_help(&empty), None);
    assert_eq!(load_aware_machines_reference(&empty), None);
}
