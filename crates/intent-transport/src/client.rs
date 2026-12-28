//! `client.hello` handshake fast-path: stable client identity (§5.17, §16).
//!
//! `client.hello` is a transport concern: it establishes the connection's
//! logical `clientId` (the disambiguation key for `drafts.*`, §5.16) and
//! advertises the daemon host's nature in a `server` block, exactly like the
//! `host.status` probe (§5.14). So, like the `system.*`/`host.status`/`forward.*`
//! fast-paths, every listener intercepts it before the JSON-RPC dispatcher and
//! threads the resolved id through the per-connection `client_id` binding.
//!
//! The presented `clientId` is a self-assigned handle, never an identity: on a
//! non-administrator connection it is namespaced by the bound principal
//! ([`scope_to_caller`]) so one member can never act as another member's
//! client (multiplayer w3).

use intent_core::{ClientHostInfo, ClientId, WorkspaceApi};
use serde_json::{json, Value};

use crate::events::{error_frame, success_frame};
use crate::host_env::detect_has_display;
use crate::protocol::PROTOCOL_VERSION;
use crate::reverse::{ClaimedHello, HelloClaim};

/// A classified `client.hello` request awaiting handling by the connection task.
pub(crate) struct ClientRequest {
    pub connection_role: ConnectionRole,
    /// The re-presented `clientId`, when a valid string was supplied.
    pub client_id: Option<String>,
    /// A `clientId` member was present but not a string ⇒ `-32602`.
    pub client_id_invalid: bool,
    pub name: Option<String>,
    pub capabilities: Option<Value>,
    /// The client's own `hostname` / `prettyHostname` / `deviceKind` — the
    /// same triple the daemon reports in `host.status` / `server.pairingInfo`,
    /// each taken only when a string (anything else reads as omitted).
    pub host: ClientHostInfo,
    pub id_present: bool,
    pub id_echo: Value,
}

/// An attachment is admitted by the original physical connection registry,
/// never by the ordinary profile-writing handler.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConnectionRole {
    Ordinary,
    ReviewMonitor,
    Invalid,
}

/// Classify a parsed frame as a `client.hello` request, or `None` to fall
/// through. Mirrors the `host`/`forward` fast-path pre-check: a JSON-RPC 2.0
/// object with a string `method` and an `id` (if present) that is a string,
/// number, or null.
pub(crate) fn classify(value: &Value) -> Option<ClientRequest> {
    let obj = value.as_object()?;
    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return None;
    }
    if obj.get("method").and_then(Value::as_str)? != "client.hello" {
        return None;
    }
    let id_member = obj.get("id");
    if let Some(v) = id_member {
        if !v.is_null() && !v.is_string() && !v.is_number() {
            return None;
        }
    }
    let params = obj.get("params").and_then(Value::as_object);
    let connection_role = match params.and_then(|p| p.get("connectionRole")) {
        None => ConnectionRole::Ordinary,
        Some(Value::String(role)) if role == "review-monitor" => ConnectionRole::ReviewMonitor,
        Some(_) => ConnectionRole::Invalid,
    };
    let client_id_member = params.and_then(|p| p.get("clientId"));
    let (client_id, client_id_invalid) = match client_id_member {
        None | Some(Value::Null) => (None, false),
        Some(Value::String(s)) => (Some(s.clone()), false),
        Some(_) => (None, true),
    };
    let string_param = |key: &str| {
        params
            .and_then(|p| p.get(key))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let name = string_param("name");
    let capabilities = params.and_then(|p| p.get("capabilities")).cloned();
    let host = ClientHostInfo {
        hostname: string_param("hostname"),
        pretty_hostname: string_param("prettyHostname"),
        device_kind: string_param("deviceKind"),
    };
    Some(ClientRequest {
        connection_role,
        client_id,
        client_id_invalid,
        name,
        capabilities,
        host,
        id_present: id_member.is_some(),
        id_echo: id_member.cloned().unwrap_or(Value::Null),
    })
}

/// Build the `server` capability block (§5.17): `{ locality, hasDisplay, osArch,
/// version, protocolVersion, capabilities }`. `osArch` is the daemon host's
/// `os/arch` (e.g. `darwin/arm64`). `protocolVersion` is the frozen JSON-RPC
/// surface version (v2.0). `capabilities.liveState` advertises the live-state
/// push surface (D+E) so the FE can feature-detect it without version-sniffing.
/// Pure (inputs injected) so it is unit-testable.
pub(crate) fn server_json(
    has_display: bool,
    os: &str,
    arch: &str,
    version: &str,
    build_commit: Option<&str>,
    is_local: bool,
) -> Value {
    let capabilities = json!({ "desktopControl": 1, "discussionConversations": 1, "discussionMessageActions": 1, "discussionReactions": 1, "discussionAgentMessaging": 1, "discussionAgentActivity": 1, "discussionPrincipalMentions": 1, "discussionManagement": 1, "liveState": true, "eventStreamRecovery": 1, "collaborationIdentity": 1, "hostMembership": 1, "workspaceMembershipEvents": 1, "workspaceGuestRoles": 1, "invitationAccountSearch": 1, "personalPairing": 1, "authenticatedDevices": 1, "agentRetire": 1, "scriptLifecycle": 1, "scriptMonitors": 2, "scriptActiveLists": 1, "scriptAutoStartInPlace": 1, "repositoryContext": 1, "repositorySelection": 1, "nativeReview": 1, "nativeReviewCompanion": 1, "repositoryResourceRead": 1, "repositoryResourcePages": 1, "gitlabChildGitPolicy": 1, "gitlabCheckout": 1, "gitlabCheckoutRepoConfig": 1, "gitlabCheckoutOwnerAvatar": 1, "submissionCorrelation": 1, "prWorkspaceLookup": 1, "agentWorkers": 1, "noteTruncatedRead": 1, "workspaceLabels": 1, "secretRequests": 1, "workspaceAutoArchiveOptOut": 1, "messageBlockPages": 1, "boundedReads": 1 });
    let mut capabilities = capabilities;
    capabilities["remoteAgentSkills"] = json!(1);
    capabilities["agentPlugins"] = json!(1);
    // Intent apps (§5.60, Labs): the app library, approval per bundle hash
    // and app principals. Grants nothing; clients hide the library without it.
    capabilities["intentApps"] = json!(1);
    // Intent app packages (§5.60 "App packages"): the `app-package` upload
    // purpose and the `uploadId` arm of `app.install`.
    capabilities["intentAppPackages"] = json!(1);
    // Intent apps workspace read (§5.60 M2): `workspaceRead` feature,
    // `app.workspaces.list` and `app.workspaces.get`.
    capabilities["intentAppsWorkspaceRead"] = json!(1);
    // Intent apps privileged capabilities (§5.60 M3): level 3 install and
    // approval, permission scopes, the M3 features, methods and events.
    if intent_core::apps::APPS_PRIVILEGED {
        capabilities["intentAppsPrivileged"] = json!(1);
    }
    // Daemon-side condensed timeline pagination (§5.5 / §7.1):
    // `agent.getCondensedTimeline`, `agent.getCondensedGroup`, and
    // `chat.subscribe { timeline: "condensed" }`.
    capabilities["condensedTimeline"] = json!(1);
    // agent.importableSessions.list / agent.importSession (§5.5).
    capabilities["sessionImport"] = json!(1);
    // Conversation goal (§5.5): the `goal` session field, `agent.setGoal`,
    // `interpretCommands` on sends and `goal_command` notice rows.
    capabilities["conversationGoal"] = json!(1);
    // Agent steer (§5.5 "Steering a running turn"): `steerable`,
    // `priority: "steer"` and `agent.sendQueuedMessageNow { mode: "steer" }`.
    capabilities["agentSteer"] = json!(1);
    // Resume cost (§5.5): persisted `contextUsage` with its cache expiry,
    // `compactable` and `agent.compact`.
    capabilities["agentCompact"] = json!(1);
    // `agent.handOff` and read-only retired transcript reads on the agent
    // surface (§5.5).
    capabilities["agentHandOff"] = json!(1);
    // `script.output` `cursor: true` and positioned `script:output` (§5.8).
    capabilities["scriptOutputCursor"] = json!(1);
    // Guest service preview (§1 "Guest service preview tunnel", §5.8 "Served
    // ports"): `/tunnel?workspaceId=` for workspace guests and `servedPorts`.
    capabilities["guestServicePreview"] = json!(1);
    // Guest browser tabs: a workspace guest may use the tab registry
    // (`browser.listTabs` / `upsertTab` / `removeTab` / `syncTabs` and
    // `navigateTab` / `closeTab` on its own tabs); `browser.exec` stays refused.
    capabilities["guestBrowserTabs"] = json!(1);
    // Per-agent CoW sandboxes are retired (protocol 16).
    capabilities["agentIsolation"] = json!(2);
    // Repository creation (§5.27 "Creating repositories", §5.53 "Creating a
    // project"): `github.repos.owners` / `create` and, with
    // `gitlabCheckout`, `sourceControl.checkout.namespaces` / `createProject`.
    capabilities["repoCreate"] = json!(1);
    // Workspace lineage (§5.1 "Workspace lineage"): `Workspace.parentWorkspaceId`,
    // `workspace.create { parentWorkspaceId }` and lineage access for
    // `ws.crossWorkspace.*`.
    capabilities["workspaceLineage"] = json!(1);
    // Single-RPC workspace creation (§5.1 / §5.9): creation-time attachments,
    // `importSession`, `prNumber`, `pullSourceBranch`, and `launch-failed`
    // kept `workspace` / `initialAgent`.
    capabilities["workspaceCreateAtomic"] = json!(1);
    // Only daemon-composed sends carry a cross-workspace sender
    // (`lineage_message` / `chief_message`, `fromWorkspaceId`; §5.17).
    capabilities["lineageSenderVerified"] = json!(1);
    // The Assistant workspace (`__chief__`) has an attachment registry:
    // `file.placeAttachment`, `file.getAttachmentInfo`, `file.readChunk` and
    // `attachmentId` image references resolve against its root (§5.17).
    capabilities["chiefAttachments"] = json!(1);
    // `specialist.list` `projectOnly: true` (§5.11): project-tier specialists
    // and project import diagnostics only for a workspace.
    capabilities["specialistProjectOnly"] = json!(1);
    // Binary HTTP `Range` media streaming (§1.5, §5.9): `media.mintTicket`
    // and `GET`/`HEAD /media/<ticket>` on WSS and UDS.
    capabilities["mediaStream"] = json!(1);
    let mut server = json!({
        "locality": if is_local { "local" } else { "remote" },
        "hasDisplay": has_display,
        "osArch": format!("{os}/{arch}"),
        "version": version,
        "protocolVersion": PROTOCOL_VERSION,
        "capabilities": capabilities,
    });
    if let Some(build_commit) = build_commit {
        server
            .as_object_mut()
            .expect("server_json literal is an object")
            .insert("buildCommit".into(), build_commit.into());
    }
    server
}

/// Add what depends on the running daemon to a successful hello `frame`:
/// `server.daemonMode` (`regular` | `node`), `startupStatus: 1` when the full
/// composition tracks startup, `remoteMachines: 1` when this backend places
/// agents on exposed machines (the remote feature, not node mode), together
/// with `remoteInitialAgent: 1`: `workspace.create` accepts
/// `initialAgent.placement`; `workspaceHomes: 1` on every orchestrator.
pub(crate) fn with_runtime_capabilities(
    frame: Option<String>,
    daemon_mode: intent_core::settings_file::DaemonMode,
    startup_status: bool,
    remote_machines: bool,
) -> Option<String> {
    frame.map(|frame| {
        let mut value: Value = serde_json::from_str(&frame).expect("encoded hello");
        if value.get("result").is_some() {
            value["result"]["server"]["daemonMode"] =
                json!(crate::catalog::daemon_mode(daemon_mode));
            let capabilities = &mut value["result"]["server"]["capabilities"];
            if startup_status {
                capabilities["startupStatus"] = json!(1);
            }
            if remote_machines {
                capabilities["remoteMachines"] = json!(1);
                capabilities["remoteInitialAgent"] = json!(1);
                // Link traffic capture is served wherever exposed machines
                // are: never in node mode.
                capabilities["remoteLinkTraffic"] = json!(1);
                // Remote agents' saved scripts run on their machines
                // (nodeProtocol 8): advertised only with `remoteMachines`.
                capabilities["remoteScripts"] = json!(1);
                // E2B cloud machines: the backend starts its own machines,
                // only where it places agents on exposed machines.
                capabilities["cloudMachines"] = json!(1);
                // Several named E2B entries, each with its own key.
                capabilities["cloudMachineEntries"] = json!(1);
                // Northflank entries next to E2B ones, and the
                // provider-neutral placement `target: "cloud"`.
                capabilities["cloudMachineProviders"] = json!(1);
                // `remoteMachines.models`, the experimental machine model
                // lookup (and the agents' `ws.agent.machineModels`).
                capabilities["remoteMachineModels"] = json!(1);
                // `remoteMachines.claim`: add a machine from an
                // `intent://node` link.
                capabilities["remoteMachineClaim"] = json!(1);
                // `remoteMachines.order` / `setOrder`: the user-ordered
                // list that placements without a machine walk.
                capabilities["machineOrder"] = json!(1);
                // `remoteMachines.setStrategy`: the walk may rank the
                // list by load (`leastBusy`).
                capabilities["machineStrategy"] = json!(1);
                // `remoteMachines.setRole`: per-row role (`auto`, `overflow`,
                // `onRequest`) on the ordered machine list.
                capabilities["machineRoles"] = json!(1);
                // `isolated: true` on create routes: never a shared
                // checkout (nodes.md "Isolated sub-agents").
                capabilities["isolatedPlacement"] = json!(1);
                // A regular daemon gives "This computer" isolated
                // checkouts through its local runner.
                if daemon_mode == intent_core::settings_file::DaemonMode::Regular {
                    capabilities["localRunners"] = json!(1);
                }
                // `agent.retrySetup`: a remote agent's failed setup runs
                // again in its kept checkout (nodeProtocol 22).
                capabilities["remoteSetupRetry"] = json!(1);
                // Machine transfer: copy-only transfer of runners, cloud
                // entries, order/strategy, and saved hosts.
                capabilities["machineTransfer"] = json!(1);
            }
            // Guided provider auth flow (§5.62): served by regular daemons
            // (never orchestrators or node-mode hosts).
            if daemon_mode == intent_core::settings_file::DaemonMode::Regular {
                capabilities["providerAuthFlow"] = json!(1);
            }
            // Workspace homes are part of orchestrator mode
            // (`Services::workspace_homes`).
            if daemon_mode == intent_core::settings_file::DaemonMode::Orchestrator {
                capabilities["workspaceHomes"] = json!(1);
                // Terminals on other machines and sandboxes (nodes.md
                // "Terminal targets").
                capabilities["terminalTargets"] = json!(1);
            }
        }
        value.to_string()
    })
}

/// Add `localWhisper: 1` to a successful hello `frame` when the daemon runs
/// Whisper in-process (`WorkspaceApi::local_whisper_capability`): it gates
/// the `whisper` voice provider and `voice.whisperModels.*` (§5.41).
pub(crate) fn with_local_whisper(frame: Option<String>, local_whisper: bool) -> Option<String> {
    if !local_whisper {
        return frame;
    }
    frame.map(|frame| {
        let mut value: Value = serde_json::from_str(&frame).expect("encoded hello");
        if value.get("result").is_none() {
            return frame;
        }
        value["result"]["server"]["capabilities"]["localWhisper"] = json!(1);
        value.to_string()
    })
}

/// A deliberately compiled test host can exercise the real negotiation path.
/// This signal supplies compatibility only, never source or recipient authority.
fn connection_server_json(is_local: bool, version: &str) -> Value {
    let server = server_json(
        detect_has_display(),
        std::env::consts::OS,
        std::env::consts::ARCH,
        version,
        crate::build_commit(),
        is_local,
    );
    #[cfg(feature = "repository-test-fixtures")]
    let server = {
        let mut server = server;
        apply_monitor_test_support(
            &mut server,
            std::env::var("INTENTD_REVIEW_MONITOR_TEST_SUPPORT").as_deref() == Ok("1"),
        );
        server
    };
    server
}

#[cfg(feature = "repository-test-fixtures")]
fn apply_monitor_test_support(server: &mut Value, enabled: bool) {
    if enabled {
        server["capabilities"]["reviewMonitoring"] = json!(1);
    }
}

/// Result of [`handle`]: the response frame (`None` for a notification) and,
/// on success, the identity the connection now carries — what the connection
/// task binds onto its reverse-registry entry (REV-2). It comes from the
/// hello's [`HelloClaim`], so it names the claimed id: reserved, and so
/// bindable, only as [`ClaimedHello::Reserved`] — a detached guard's claim
/// reserves nothing.
pub(crate) struct HelloOutcome {
    pub frame: Option<String>,
    pub bound: Option<ClaimedHello>,
}

pub(crate) fn reject_role(req: &ClientRequest) -> Option<String> {
    frame(
        req.id_present,
        &req.id_echo,
        Err((
            -32602,
            "monitor attachment requires a current acknowledged source connection".into(),
        )),
    )
}

pub(crate) fn attachment_result(
    req: &ClientRequest,
    client_id: &ClientId,
    is_local: bool,
    version: &str,
) -> String {
    success_frame(
        &req.id_echo,
        &json!({
            "clientId":client_id.as_str(),
            "connectionRole":"review-monitor",
            "protocolVersion":PROTOCOL_VERSION,
            "server":connection_server_json(is_local, version)
        }),
    )
}

/// Namespace a `clientId` by the caller's principal when the request is bound
/// to a non-administrator principal (multiplayer w3): `{principalId}:{raw}`.
///
/// A collaborator can only ever act as a client id inside its own namespace,
/// so re-presenting an id learned from another member's `draft:changed` event
/// never reaches that member's draft or presence. Idempotent: an id already
/// carrying the caller's prefix is kept as is, so a client that persists the
/// id returned by `client.hello` re-hellos to the same identity. The
/// administrator, agents, the daemon, and unbound requests keep the raw id.
pub(crate) fn scope_to_caller(raw: ClientId) -> ClientId {
    let Some(caller) = crate::context::current_caller() else {
        return raw;
    };
    if caller.is_administrator() {
        return raw;
    }
    let Some(principal) = caller.principal_id() else {
        return raw;
    };
    let prefix = format!("{}:", principal.as_str());
    if raw.as_str().starts_with(&prefix) {
        return raw;
    }
    ClientId::from_string(format!("{prefix}{}", raw.as_str()))
}

/// Handle a classified `client.hello`: resolve (or mint) the `clientId`, scope
/// it to the caller ([`scope_to_caller`]), persist the logical `client` row,
/// set the connection's `client_id` binding, and reply with
/// `{ clientId, protocolVersion, server }` — `clientId` being the scoped id the
/// client should persist. The top-level `protocolVersion` is an explicit copy
/// of `server.protocolVersion` so clients can version-check without digging
/// into the `server` block. A non-string `clientId` is `-32602`; a persistence
/// failure is `-32603`. Idempotent: re-sending updates name / capabilities /
/// host identification and re-returns the same `server` block (PROTOCOL
/// §5.17). `version` is the daemon binary's version
/// ([`crate::SystemControl::daemon_version`]), never this crate's own.
///
/// `claim` claims the resolved id for the connection
/// ([`crate::reverse::PrimaryReverseGuard::claim_hello`]) before the client
/// row is persisted, so the id is active for the superseded-id rehome
/// throughout (intent-hq/intent#8045) — a server-generated id too, before the
/// response reveals it. The claim alone supplies the id this hello persists,
/// replies with and binds; a failed hello drops it, releasing any reservation.
pub(crate) async fn handle(
    req: ClientRequest,
    api: &dyn WorkspaceApi,
    client_id: &mut Option<ClientId>,
    is_local: bool,
    version: &str,
    claim: impl FnOnce(ClientId) -> HelloClaim,
) -> HelloOutcome {
    if req.connection_role != ConnectionRole::Ordinary {
        return HelloOutcome {
            frame: frame(
                req.id_present,
                &req.id_echo,
                Err((
                    -32602,
                    "connectionRole requires an admitted monitor attachment".into(),
                )),
            ),
            bound: None,
        };
    }
    if req.client_id_invalid {
        return HelloOutcome {
            frame: frame(
                req.id_present,
                &req.id_echo,
                Err((-32602, "clientId must be a string".to_string())),
            ),
            bound: None,
        };
    }
    let claim = claim(scope_to_caller(
        req.client_id.map(ClientId::from_string).unwrap_or_default(),
    ));
    let resolved = claim.client_id().clone();
    if let Err(e) = api
        .upsert_client(
            resolved.clone(),
            req.name.clone(),
            req.capabilities.clone(),
            req.host.clone(),
        )
        .await
    {
        return HelloOutcome {
            frame: frame(req.id_present, &req.id_echo, Err((-32603, e.to_string()))),
            bound: None,
        };
    }
    let superseded = superseded_client_ids(&resolved);
    // Rehoming tabs is browser management: it needs the same current host
    // execution authority as the browser RPCs, not just namespace ownership
    // (a member demoted to guest keeps its namespace but loses the browser).
    if !superseded.is_empty() && crate::context::may_manage_workspaces(api).await {
        if let Err(e) = api
            .rehome_superseded_browser_tabs(resolved.clone(), superseded)
            .await
        {
            tracing::warn!(
                client_id = %resolved.as_str(),
                error = %e,
                "client.hello: rehoming browser tabs from superseded client ids failed"
            );
        }
    }
    *client_id = Some(resolved.clone());
    let server = connection_server_json(is_local, version);
    HelloOutcome {
        frame: frame(
            req.id_present,
            &req.id_echo,
            Ok(json!({
                "clientId": resolved.as_str(),
                "protocolVersion": PROTOCOL_VERSION,
                "server": server,
            })),
        ),
        bound: Some(claim.complete(
            req.name,
            req.capabilities.unwrap_or_else(|| json!({})),
            req.host,
        )),
    }
}

/// Earlier ids of the device that hello'd as `resolved` (intent-hq/intent#8045):
/// every proper `:`-suffix of `resolved` (for `a:b:c`, `b:c` then `c`) — the
/// ids it presented before a backend namespaced it ([`scope_to_caller`]) —
/// kept only when the caller may already act as that id
/// (`scope_to_caller(id) == id`). The administrator may act as any id; a
/// collaborator only inside its own `{principalId}:` namespace, so presenting
/// another member's raw id (resolved to `{principalId}:{raw}`) never reaches
/// that member's tabs.
pub(crate) fn superseded_client_ids(resolved: &ClientId) -> Vec<ClientId> {
    let raw = resolved.as_str();
    raw.match_indices(':')
        .map(|(i, _)| &raw[i + 1..])
        .filter(|tail| !tail.is_empty())
        .map(|tail| ClientId::from_string(tail.to_string()))
        .filter(|id| scope_to_caller(id.clone()) == *id)
        .collect()
}

/// Build the response frame for a `client.hello` result, or `None` for a
/// notification (no `id`).
fn frame(
    id_present: bool,
    id_echo: &Value,
    result: Result<Value, (i32, String)>,
) -> Option<String> {
    if !id_present {
        return None;
    }
    Some(match result {
        Ok(value) => success_frame(id_echo, &value),
        Err((code, message)) => error_frame(id_echo, code, &message),
    })
}

#[cfg(test)]
mod hello_capabilities_fixture;
#[cfg(test)]
mod tests;
