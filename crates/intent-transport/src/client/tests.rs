//! Unit tests for the `client.hello` handshake fast-path (§5.17, §16).

use intent_core::settings_file::DaemonMode;
use std::sync::Mutex;

use intent_core::{BoxFuture, ClientHostInfo, ClientId, PrincipalId, Result, WorkspaceApi};
use serde_json::{json, Value};

use super::*;
use crate::context::{with_request_context, Caller};

/// The daemon version the composition root injects; deliberately not this
/// crate's `CARGO_PKG_VERSION`, which can lag `intentd` (intent-hq/intent#7256).
const TEST_DAEMON_VERSION: &str = "9.9.9-daemon";

/// One recorded `upsert_client` call: `(clientId, name, capabilities, host)`.
type UpsertCall = (String, Option<String>, Option<Value>, ClientHostInfo);

/// Records the last `upsert_client` call so tests can assert persistence wiring.
#[derive(Default)]
struct RecordingApi {
    last: Mutex<Option<UpsertCall>>,
}

impl WorkspaceApi for RecordingApi {
    fn upsert_client(
        &self,
        client_id: ClientId,
        name: Option<String>,
        capabilities: Option<Value>,
        host: ClientHostInfo,
    ) -> BoxFuture<'_, Result<()>> {
        *self.last.lock().unwrap() = Some((client_id.0, name, capabilities, host));
        Box::pin(async { Ok(()) })
    }
}

/// [`super::handle`] with an unreserved claim — what a detached guard's
/// claim is — for tests about the hello itself rather than its reservation.
async fn handle(
    req: ClientRequest,
    api: &dyn WorkspaceApi,
    client_id: &mut Option<ClientId>,
    is_local: bool,
    version: &str,
) -> HelloOutcome {
    super::handle(
        req,
        api,
        client_id,
        is_local,
        version,
        HelloClaim::unreserved,
    )
    .await
}

fn parsed(outcome: HelloOutcome) -> Value {
    serde_json::from_str(&outcome.frame.expect("a response frame")).unwrap()
}

#[tokio::test]
async fn monitor_attachment_cannot_fall_through_to_profile_upsert_without_source_admission() {
    let api = RecordingApi::default();
    let mut binding = Some(ClientId::from_string("original-desktop"));
    let req = classify(&json!({
        "jsonrpc":"2.0", "id":1, "method":"client.hello",
        "params": {
            "clientId":"original-desktop", "connectionRole":"review-monitor",
            "name":"replacement", "hostname":"replacement-host",
            "capabilities":{"reviewMonitoring":1,"browserExec":true}
        }
    }))
    .unwrap();
    let outcome = handle(req, &api, &mut binding, true, TEST_DAEMON_VERSION).await;
    assert!(
        outcome.bound.is_none(),
        "attachment requires admitted physical source"
    );
    assert!(parsed(outcome).get("error").is_some());
    assert!(
        api.last.lock().unwrap().is_none(),
        "attachment cannot overwrite desktop profile"
    );
    assert_eq!(binding.unwrap().as_str(), "original-desktop");
}

#[tokio::test]
async fn unknown_or_malformed_connection_role_cannot_mutate_client_profile() {
    for role in [
        json!("unknown"),
        Value::Null,
        json!(false),
        json!(1),
        json!({}),
    ] {
        let api = RecordingApi::default();
        let mut binding = None;
        let req = classify(&json!({
            "jsonrpc":"2.0", "id":1, "method":"client.hello",
            "params":{"clientId":"desktop", "connectionRole":role}
        }))
        .unwrap();
        let outcome = handle(req, &api, &mut binding, true, TEST_DAEMON_VERSION).await;
        assert!(
            outcome.bound.is_none(),
            "unknown role cannot become ordinary hello"
        );
        assert_eq!(parsed(outcome)["error"]["code"], -32602);
        assert!(api.last.lock().unwrap().is_none());
        assert!(binding.is_none());
    }
}

#[tokio::test]
async fn mints_client_id_when_omitted() {
    let api = RecordingApi::default();
    let mut binding: Option<ClientId> = None;
    let req = classify(&json!({
        "jsonrpc": "2.0", "id": 1, "method": "client.hello", "params": { "name": "Intent" }
    }))
    .unwrap();
    let outcome = handle(req, &api, &mut binding, true, TEST_DAEMON_VERSION).await;
    let bound = outcome
        .bound
        .as_ref()
        .map(|c| c.identity().clone())
        .expect("a successful hello binds an identity");
    let resp = parsed(outcome);
    let cid = resp["result"]["clientId"].as_str().unwrap();
    assert!(!cid.is_empty(), "server mints a clientId when omitted");
    assert_eq!(
        binding.as_ref().unwrap().0,
        cid,
        "binding is set to the minted id"
    );
    assert_eq!(bound.client_id.as_str(), cid);
    assert_eq!(bound.name.as_deref(), Some("Intent"));
    assert_eq!(
        bound.capabilities,
        json!({}),
        "omitted capabilities normalize to an empty object"
    );
    assert!(!bound.browser_exec());
    assert_eq!(bound.capabilities.get("desktopControl"), None);
    assert_eq!(
        bound.host,
        ClientHostInfo::default(),
        "omitted host identification stays absent"
    );
    assert_eq!(
        resp["result"]["protocolVersion"],
        json!(crate::protocol::PROTOCOL_VERSION),
        "explicit top-level protocolVersion in the hello result"
    );
    let server = &resp["result"]["server"];
    // Advertising these APIs does not grant capabilities to the connecting client.
    assert_eq!(server["capabilities"]["desktopControl"], 1);
    assert_eq!(server["capabilities"]["workspaceMembershipEvents"], 1);
    assert_eq!(server["capabilities"]["gitlabCheckoutRepoConfig"], 1);
    assert_eq!(server["capabilities"]["scriptMonitors"], 2);
    assert_eq!(server["capabilities"]["scriptActiveLists"], 1);
    assert_eq!(server["capabilities"]["scriptAutoStartInPlace"], 1);
    assert_eq!(server["capabilities"]["scriptReadiness"], 1);
    assert_eq!(server["capabilities"]["scriptOutputCursor"], 1);
    assert_eq!(server["capabilities"]["boundedReads"], 1);
    assert_eq!(server["capabilities"]["specialistProjectOnly"], 1);
    assert_eq!(
        server["capabilities"]["agentIsolation"], 2,
        "per-agent CoW sandboxes are retired (protocol 16)"
    );
    assert_eq!(crate::protocol::PROTOCOL_VERSION, "18.2");
    assert_eq!(server["locality"], json!("local"));
    assert_eq!(
        server["version"],
        json!(TEST_DAEMON_VERSION),
        "server.version is the injected daemon version, not this crate's"
    );
    match crate::build_commit() {
        Some(build_commit) => assert_eq!(server["buildCommit"], json!(build_commit)),
        None => assert!(server.get("buildCommit").is_none()),
    }
    assert_eq!(
        server["protocolVersion"],
        json!(crate::protocol::PROTOCOL_VERSION)
    );
    assert!(
        server["osArch"].as_str().unwrap().contains('/'),
        "osArch is os/arch"
    );
    assert!(server.get("hasDisplay").is_some());
    assert_eq!(
        server["capabilities"]["liveState"],
        json!(true),
        "server advertises the liveState capability (§5.17)"
    );
}

#[test]
fn shared_host_capabilities_are_independent_of_client_authority() {
    for local in [true, false] {
        let server = server_json(false, "linux", "x86_64", "test", None, local);
        assert_eq!(server["capabilities"]["hostMembership"], 1);
        assert_eq!(server["capabilities"]["eventStreamRecovery"], 1);
        assert_eq!(
            server["capabilities"]["workspaceMembershipEvents"],
            json!(1)
        );
        assert_eq!(server["capabilities"]["invitationAccountSearch"], 1);
        assert_eq!(server["capabilities"]["personalPairing"], 1);
        assert_eq!(server["capabilities"]["authenticatedDevices"], 1);
        assert_eq!(server["capabilities"]["agentRetire"], 1);
        assert_eq!(server["capabilities"]["scriptMonitors"], 2);
        assert_eq!(server["capabilities"]["scriptActiveLists"], 1);
        assert_eq!(server["capabilities"]["submissionCorrelation"], json!(1));
        assert_eq!(server["capabilities"]["prWorkspaceLookup"], json!(1));
        assert_eq!(server["capabilities"]["agentWorkers"], json!(1));
        assert_eq!(server["capabilities"]["workspaceLabels"], json!(1));
        assert_eq!(server["capabilities"]["boundedReads"], json!(1));
        assert_eq!(server["capabilities"]["secretRequests"], json!(1));
        assert_eq!(server["capabilities"]["boundedReads"], json!(1));
        assert_eq!(
            server["capabilities"]["workspaceAutoArchiveOptOut"],
            json!(1)
        );
        assert_eq!(server["capabilities"]["messageBlockPages"], json!(1));
        assert_eq!(server["capabilities"]["sessionImport"], json!(1));
        assert_eq!(server["capabilities"]["conversationGoal"], json!(1));
        assert_eq!(server["capabilities"]["agentSteer"], json!(1));
        assert_eq!(server["capabilities"]["boundedReads"], json!(1));
        for capability in [
            "repositoryContext",
            "repositorySelection",
            "nativeReview",
            "nativeReviewCompanion",
            "repositoryResourceRead",
            "repositoryResourcePages",
            "gitlabChildGitPolicy",
        ] {
            assert_eq!(server["capabilities"][capability], json!(1));
        }
    }
}

#[test]
fn server_identity_omits_an_unknown_build_commit() {
    let server = server_json(true, "linux", "x86_64", "1.2.3", None, true);
    assert_eq!(server["version"], "1.2.3");
    assert!(server.get("buildCommit").is_none());
}

#[tokio::test]
async fn re_presents_persisted_id_and_is_idempotent() {
    let api = RecordingApi::default();
    let mut binding: Option<ClientId> = None;
    let req = |id: i64| {
        classify(&json!({
            "jsonrpc": "2.0", "id": id, "method": "client.hello",
            "params": { "clientId": "cli-7f3a", "name": "A", "capabilities": { "forward": true } }
        }))
        .unwrap()
    };
    let r1 = parsed(handle(req(1), &api, &mut binding, false, TEST_DAEMON_VERSION).await);
    assert_eq!(r1["result"]["clientId"], json!("cli-7f3a"));
    assert_eq!(binding.as_ref().unwrap().0, "cli-7f3a");
    assert_eq!(
        r1["result"]["protocolVersion"],
        json!(crate::protocol::PROTOCOL_VERSION)
    );
    assert_eq!(r1["result"]["server"]["locality"], json!("remote"));
    // Re-sending updates name/capabilities and re-returns the same server block.
    let r2 = parsed(handle(req(2), &api, &mut binding, false, TEST_DAEMON_VERSION).await);
    assert_eq!(r2["result"]["clientId"], json!("cli-7f3a"));
    assert_eq!(r1["result"]["server"], r2["result"]["server"]);
    let last = api.last.lock().unwrap().clone().unwrap();
    assert_eq!(last.0, "cli-7f3a");
    assert_eq!(last.2, Some(json!({ "forward": true })));
    assert_eq!(last.3, ClientHostInfo::default());
}

/// `hostname` / `prettyHostname` / `deviceKind` mirror the daemon's own
/// `host.status` identification: parsed when strings, persisted through
/// `upsert_client`, and carried on the bound reverse identity so
/// `client.list` can label the client by device. A non-string value reads as
/// omitted rather than rejecting the hello.
#[tokio::test]
async fn host_identification_is_parsed_persisted_and_bound() {
    let api = RecordingApi::default();
    let mut binding: Option<ClientId> = None;
    let req = classify(&json!({
        "jsonrpc": "2.0", "id": 1, "method": "client.hello",
        "params": {
            "clientId": "cli-host", "name": "Intent Desktop",
            "hostname": "mbp.local", "prettyHostname": "Clement's MacBook Pro",
            "deviceKind": "laptop"
        }
    }))
    .unwrap();
    let expected = ClientHostInfo {
        hostname: Some("mbp.local".to_string()),
        pretty_hostname: Some("Clement's MacBook Pro".to_string()),
        device_kind: Some("laptop".to_string()),
    };
    let outcome = handle(req, &api, &mut binding, true, TEST_DAEMON_VERSION).await;
    let bound = outcome
        .bound
        .as_ref()
        .map(|c| c.identity().clone())
        .expect("bound identity");
    assert_eq!(bound.host, expected);
    let last = api.last.lock().unwrap().clone().unwrap();
    assert_eq!(last.0, "cli-host");
    assert_eq!(last.3, expected, "host identification reaches persistence");
    let resp = parsed(outcome);
    assert_eq!(resp["result"]["clientId"], json!("cli-host"));

    let partial = classify(&json!({
        "jsonrpc": "2.0", "id": 2, "method": "client.hello",
        "params": { "clientId": "cli-host", "hostname": 42, "deviceKind": "desktop" }
    }))
    .unwrap();
    let outcome = handle(partial, &api, &mut binding, true, TEST_DAEMON_VERSION).await;
    let bound = outcome
        .bound
        .as_ref()
        .map(|c| c.identity().clone())
        .expect("bound identity");
    assert_eq!(
        bound.host,
        ClientHostInfo {
            hostname: None,
            pretty_hostname: None,
            device_kind: Some("desktop".to_string()),
        },
        "non-string members read as omitted; the hello still succeeds"
    );
    assert!(parsed(outcome).get("error").is_none());
}

#[tokio::test]
async fn non_string_client_id_is_invalid_params() {
    let api = RecordingApi::default();
    let mut binding: Option<ClientId> = None;
    let req = classify(&json!({
        "jsonrpc": "2.0", "id": 1, "method": "client.hello", "params": { "clientId": 42 }
    }))
    .unwrap();
    let outcome = handle(req, &api, &mut binding, true, TEST_DAEMON_VERSION).await;
    assert!(
        outcome.bound.is_none(),
        "an invalid hello binds no reverse identity"
    );
    let resp = parsed(outcome);
    assert_eq!(resp["error"]["code"], json!(-32602));
    assert_eq!(resp["error"]["data"]["code"], "invalid-params");
    assert!(
        binding.is_none(),
        "an invalid hello leaves the binding unset"
    );
}

#[tokio::test]
async fn notification_has_no_response_but_sets_binding() {
    let api = RecordingApi::default();
    let mut binding: Option<ClientId> = None;
    let req = classify(&json!({
        "jsonrpc": "2.0", "method": "client.hello",
        "params": { "clientId": "cli-9b21", "capabilities": { "browserExec": true } }
    }))
    .unwrap();
    let outcome = handle(req, &api, &mut binding, true, TEST_DAEMON_VERSION).await;
    assert!(outcome.frame.is_none());
    assert_eq!(binding.as_ref().unwrap().0, "cli-9b21");
    let bound = outcome
        .bound
        .as_ref()
        .map(ClaimedHello::identity)
        .expect("notification hello still binds");
    assert_eq!(bound.client_id.as_str(), "cli-9b21");
    assert!(bound.browser_exec());
}

/// Multiplayer w3: a non-administrator principal's `clientId` is namespaced by
/// its principal id, so an id copied from another member (as seen on that
/// member's `draft:changed`) resolves to a distinct, caller-owned client; the
/// namespacing is idempotent so persisting the returned id re-hellos stably;
/// the administrator, agents, and unbound requests keep the raw id.
#[tokio::test]
async fn non_administrator_client_ids_are_scoped_to_their_principal() {
    let wire = |principal: &str, is_administrator: bool| Caller::Wire {
        principal_id: PrincipalId::from_string(principal),
        host_role: if is_administrator {
            intent_core::HostRole::Owner
        } else {
            intent_core::HostRole::Guest
        },
    };
    let hello = |id: i64, client_id: &str| {
        classify(&json!({
            "jsonrpc": "2.0", "id": id, "method": "client.hello",
            "params": { "clientId": client_id, "capabilities": { "browserExec": true } }
        }))
        .unwrap()
    };

    // Owner hellos as `cli-owner`; the raw id is kept.
    let api = RecordingApi::default();
    let mut owner_binding: Option<ClientId> = None;
    let owner = parsed(
        with_request_context(
            true,
            Some(wire("p-owner", true)),
            handle(
                hello(1, "cli-owner"),
                &api,
                &mut owner_binding,
                true,
                TEST_DAEMON_VERSION,
            ),
        )
        .await,
    );
    assert_eq!(owner["result"]["clientId"], json!("cli-owner"));
    assert_eq!(owner_binding.as_ref().unwrap().as_str(), "cli-owner");

    // Guest re-presents the owner's id: it lands in the guest's namespace.
    let mut guest_binding: Option<ClientId> = None;
    let guest = with_request_context(
        true,
        Some(wire("p-guest", false)),
        handle(
            hello(2, "cli-owner"),
            &api,
            &mut guest_binding,
            true,
            TEST_DAEMON_VERSION,
        ),
    )
    .await;
    let bound = guest
        .bound
        .as_ref()
        .map(|c| c.identity().clone())
        .expect("a successful hello binds");
    let guest = parsed(guest);
    assert_eq!(guest["result"]["clientId"], json!("p-guest:cli-owner"));
    assert_eq!(
        guest_binding.as_ref().unwrap().as_str(),
        "p-guest:cli-owner"
    );
    assert_eq!(bound.client_id.as_str(), "p-guest:cli-owner");
    let last = api.last.lock().unwrap().clone().unwrap();
    assert_eq!(
        last.0, "p-guest:cli-owner",
        "the client row is the scoped id"
    );

    // Re-hello with the returned (already scoped) id is stable.
    let again = parsed(
        with_request_context(
            true,
            Some(wire("p-guest", false)),
            handle(
                hello(3, "p-guest:cli-owner"),
                &api,
                &mut guest_binding,
                true,
                TEST_DAEMON_VERSION,
            ),
        )
        .await,
    );
    assert_eq!(again["result"]["clientId"], json!("p-guest:cli-owner"));

    // Another guest presenting the first guest's scoped id gets its own.
    let mut other_binding: Option<ClientId> = None;
    let other = parsed(
        with_request_context(
            true,
            Some(wire("p-other", false)),
            handle(
                hello(4, "p-guest:cli-owner"),
                &api,
                &mut other_binding,
                true,
                TEST_DAEMON_VERSION,
            ),
        )
        .await,
    );
    assert_eq!(
        other["result"]["clientId"],
        json!("p-other:p-guest:cli-owner")
    );

    // A minted id on a guest connection is scoped as well.
    let mut minted_binding: Option<ClientId> = None;
    let minted = parsed(
        with_request_context(
            true,
            Some(wire("p-guest", false)),
            handle(
                classify(&json!({ "jsonrpc": "2.0", "id": 5, "method": "client.hello" })).unwrap(),
                &api,
                &mut minted_binding,
                true,
                TEST_DAEMON_VERSION,
            ),
        )
        .await,
    );
    assert!(minted["result"]["clientId"]
        .as_str()
        .unwrap()
        .starts_with("p-guest:"));

    // Unbound (legacy administrator token without a principal store) keeps
    // the raw id.
    let mut unbound_binding: Option<ClientId> = None;
    let unbound = parsed(
        handle(
            hello(6, "cli-owner"),
            &api,
            &mut unbound_binding,
            true,
            TEST_DAEMON_VERSION,
        )
        .await,
    );
    assert_eq!(unbound["result"]["clientId"], json!("cli-owner"));
}

#[test]
fn classify_ignores_other_methods_and_bad_envelope() {
    assert!(classify(&json!({ "jsonrpc": "2.0", "id": 1, "method": "host.status" })).is_none());
    assert!(classify(&json!({ "jsonrpc": "1.0", "id": 1, "method": "client.hello" })).is_none());
}

/// Characterization of the daemon half of the desktop's shared-pref defect.
/// A foreign canonical ID must be scoped, not stripped: stripping would let
/// another principal claim legacy drafts/pins by supplying a matching suffix.
#[tokio::test]
async fn identity_drift_cross_principal_round_trip_keeps_foreign_namespaces() {
    let api = RecordingApi::default();
    let mut binding = None;
    for (principal, presented, expected) in [
        ("alice", "desktop", "alice:desktop"),
        ("alice", "alice:desktop", "alice:desktop"),
        ("bob", "alice:desktop", "bob:alice:desktop"),
        ("alice", "bob:alice:desktop", "alice:bob:alice:desktop"),
        (
            "alice",
            "alice:bob:alice:desktop",
            "alice:bob:alice:desktop",
        ),
        ("alice", "alice-other:desktop", "alice:alice-other:desktop"),
    ] {
        let req = classify(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "client.hello",
            "params": { "clientId": presented, "capabilities": { "browserExec": true } }
        }))
        .unwrap();
        let response = parsed(
            with_request_context(
                true,
                Some(Caller::Wire {
                    principal_id: PrincipalId::from_string(principal),
                    host_role: intent_core::HostRole::Guest,
                }),
                handle(req, &api, &mut binding, false, TEST_DAEMON_VERSION),
            )
            .await,
        );
        assert_eq!(response["result"]["clientId"], expected);
        assert_eq!(binding.as_ref().unwrap().as_str(), expected);
        assert_eq!(api.last.lock().unwrap().as_ref().unwrap().0, expected);
        // A fresh transport binding (reconnect/restart) with the same canonical
        // input takes the same path; there is no connection-local namespace map.
        binding = None;
    }
}

#[cfg(feature = "repository-test-fixtures")]
#[test]
fn monitor_test_host_support_requires_explicit_opt_in() {
    let ordinary = server_json(false, "linux", "x86_64", "test", None, true);
    assert!(ordinary["capabilities"].get("reviewMonitoring").is_none());
    let mut disabled = ordinary.clone();
    apply_monitor_test_support(&mut disabled, false);
    assert_eq!(disabled, ordinary);
    let mut enabled = ordinary.clone();
    apply_monitor_test_support(&mut enabled, true);
    assert_eq!(enabled["capabilities"]["reviewMonitoring"], 1);
    enabled["capabilities"]
        .as_object_mut()
        .unwrap()
        .remove("reviewMonitoring");
    assert_eq!(
        enabled, ordinary,
        "test support changes no other host claims"
    );
}

/// Records `rehome_superseded_browser_tabs` calls (intent-hq/intent#8045) and
/// optionally fails them.
#[derive(Default)]
struct RehomeApi {
    calls: Mutex<Vec<(String, Vec<String>)>>,
    fail: bool,
    /// The durable host role `principal_host_role` reports (`None` ⇒ error).
    role: Option<intent_core::HostRole>,
}

impl WorkspaceApi for RehomeApi {
    fn upsert_client(
        &self,
        _client_id: ClientId,
        _name: Option<String>,
        _capabilities: Option<Value>,
        _host: ClientHostInfo,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn principal_host_role(
        &self,
        _principal_id: PrincipalId,
    ) -> BoxFuture<'_, Result<intent_core::HostRole>> {
        let role = self.role;
        Box::pin(
            async move { role.ok_or_else(|| intent_core::Error::NotFound("principal".into())) },
        )
    }

    fn rehome_superseded_browser_tabs(
        &self,
        client_id: ClientId,
        superseded: Vec<ClientId>,
    ) -> BoxFuture<'_, Result<usize>> {
        self.calls
            .lock()
            .unwrap()
            .push((client_id.0, superseded.into_iter().map(|c| c.0).collect()));
        let fail = self.fail;
        Box::pin(async move {
            if fail {
                Err(intent_core::Error::Internal("rehome exploded".into()))
            } else {
                Ok(1)
            }
        })
    }
}

fn wire_caller(principal: &str, is_administrator: bool) -> Caller {
    Caller::Wire {
        principal_id: PrincipalId::from_string(principal),
        host_role: if is_administrator {
            intent_core::HostRole::Owner
        } else {
            intent_core::HostRole::Guest
        },
    }
}

fn hello_as(client_id: &str) -> ClientRequest {
    classify(&json!({
        "jsonrpc": "2.0", "id": 1, "method": "client.hello",
        "params": { "clientId": client_id, "capabilities": { "browserExec": true } }
    }))
    .unwrap()
}

/// A device whose id other backends prefixed twice re-hellos as the
/// administrator: the tabs of both earlier ids are offered for rehome, most
/// recent first, so they move to the current id.
#[tokio::test]
async fn administrator_hello_rehomes_tabs_from_every_superseded_suffix() {
    let api = RehomeApi::default();
    let mut binding = None;
    let out = parsed(
        with_request_context(
            true,
            Some(wire_caller("p-owner", true)),
            handle(
                hello_as("aaccc21a:4d61d017:60420340"),
                &api,
                &mut binding,
                true,
                TEST_DAEMON_VERSION,
            ),
        )
        .await,
    );
    assert_eq!(
        out["result"]["clientId"],
        json!("aaccc21a:4d61d017:60420340")
    );
    assert_eq!(
        *api.calls.lock().unwrap(),
        vec![(
            "aaccc21a:4d61d017:60420340".to_string(),
            vec!["4d61d017:60420340".to_string(), "60420340".to_string()],
        )]
    );
}

/// A plain (unprefixed) id has no earlier ids, so no rehome is attempted.
#[tokio::test]
async fn unprefixed_hello_attempts_no_rehome() {
    let api = RehomeApi::default();
    let mut binding = None;
    let _ = handle(
        hello_as("60420340"),
        &api,
        &mut binding,
        true,
        TEST_DAEMON_VERSION,
    )
    .await;
    assert!(api.calls.lock().unwrap().is_empty());
}

/// Multiplayer safety: a collaborator presenting another member's raw id
/// resolves to `{principal}:{raw}`, but may not act as `{raw}`, so the other
/// member's tabs are never offered for rehome. Its own namespaced earlier id
/// (`{principal}:{raw}` under a further `{principal}:` prefix) is.
#[tokio::test]
async fn collaborator_hello_never_rehomes_ids_outside_its_namespace() {
    let api = RehomeApi::default();
    let mut binding = None;
    let out = parsed(
        with_request_context(
            true,
            Some(wire_caller("p-guest", false)),
            handle(
                hello_as("cli-owner"),
                &api,
                &mut binding,
                true,
                TEST_DAEMON_VERSION,
            ),
        )
        .await,
    );
    assert_eq!(out["result"]["clientId"], json!("p-guest:cli-owner"));
    assert!(
        api.calls.lock().unwrap().is_empty(),
        "the owner's raw id is not the guest's to rehome"
    );

    let mut binding = None;
    let _ = with_request_context(
        true,
        Some(wire_caller("p-other", false)),
        handle(
            hello_as("p-guest:cli-owner"),
            &api,
            &mut binding,
            true,
            TEST_DAEMON_VERSION,
        ),
    )
    .await;
    assert!(
        api.calls.lock().unwrap().is_empty(),
        "another guest's namespaced id is not p-other's to rehome"
    );

    assert_eq!(
        with_request_context(true, Some(wire_caller("p-guest", false)), async {
            superseded_client_ids(&ClientId::from_string("p-guest:x:p-guest:dev"))
        })
        .await,
        vec![ClientId::from_string("p-guest:dev")],
        "only ids inside the caller's own namespace qualify"
    );
}

/// A failed rehome is logged and never fails the hello.
#[tokio::test]
async fn failed_rehome_does_not_fail_the_hello() {
    let api = RehomeApi {
        fail: true,
        ..RehomeApi::default()
    };
    let mut binding = None;
    let out = handle(
        hello_as("4d61d017:60420340"),
        &api,
        &mut binding,
        true,
        TEST_DAEMON_VERSION,
    )
    .await;
    assert!(out.bound.is_some());
    let out = parsed(out);
    assert_eq!(out["result"]["clientId"], json!("4d61d017:60420340"));
    assert_eq!(binding.unwrap().as_str(), "4d61d017:60420340");
    assert_eq!(api.calls.lock().unwrap().len(), 1);
}

/// Rehoming is browser management: a collaborator whose connection still
/// carries a member snapshot but who has since been demoted to guest keeps
/// its namespace, yet its hello offers nothing for rehome (and still
/// succeeds); with current member authority its own namespaced earlier id
/// is offered.
#[tokio::test]
async fn demoted_collaborator_hello_rehomes_nothing_but_still_succeeds() {
    let member_snapshot = Caller::Wire {
        principal_id: PrincipalId::from_string("p-mem"),
        host_role: intent_core::HostRole::Member,
    };
    let demoted = RehomeApi {
        role: Some(intent_core::HostRole::Guest),
        ..RehomeApi::default()
    };
    let mut binding = None;
    let out = parsed(
        with_request_context(
            true,
            Some(member_snapshot.clone()),
            handle(
                hello_as("p-mem:x:p-mem:dev"),
                &demoted,
                &mut binding,
                true,
                TEST_DAEMON_VERSION,
            ),
        )
        .await,
    );
    assert_eq!(out["result"]["clientId"], json!("p-mem:x:p-mem:dev"));
    assert!(demoted.calls.lock().unwrap().is_empty());

    let member = RehomeApi {
        role: Some(intent_core::HostRole::Member),
        ..RehomeApi::default()
    };
    let mut binding = None;
    let _ = with_request_context(
        true,
        Some(member_snapshot),
        handle(
            hello_as("p-mem:x:p-mem:dev"),
            &member,
            &mut binding,
            true,
            TEST_DAEMON_VERSION,
        ),
    )
    .await;
    assert_eq!(
        *member.calls.lock().unwrap(),
        vec![(
            "p-mem:x:p-mem:dev".to_string(),
            vec!["p-mem:dev".to_string()]
        )]
    );
}

/// Records whether the hello's id was already active in `registry` when the
/// client row was persisted; fails the upsert when `fail` is set.
#[derive(Default)]
struct ReservationProbeApi {
    registry: crate::reverse::PrimaryReverseRegistry,
    active_during_upsert: Mutex<Option<(String, bool)>>,
    fail: bool,
}

impl WorkspaceApi for ReservationProbeApi {
    fn upsert_client(
        &self,
        client_id: ClientId,
        _name: Option<String>,
        _capabilities: Option<Value>,
        _host: ClientHostInfo,
    ) -> BoxFuture<'_, Result<()>> {
        let active = self.registry.client_active(&client_id);
        *self.active_during_upsert.lock().unwrap() = Some((client_id.0, active));
        let fail = self.fail;
        Box::pin(async move {
            if fail {
                Err(intent_core::Error::Internal("store down".into()))
            } else {
                Ok(())
            }
        })
    }
}

fn registered_guard(api: &ReservationProbeApi) -> crate::reverse::PrimaryReverseGuard {
    let (tx, _rx) = tokio::sync::mpsc::channel(4);
    api.registry.register(
        crate::reverse::ReverseChannel::new(tx),
        crate::reverse::ReverseTransport::Wss,
    )
}

/// intent-hq/intent#8045: `handle` claims the id it resolved — presented or
/// server-generated — before persisting the client row, and the identity it
/// returns for binding is that claim's, so the persisted, replied, reserved
/// and bound ids are one value.
#[tokio::test]
async fn hello_claims_its_resolved_id_before_persisting_and_binds_it() {
    for params in [json!({ "clientId": "cli-7f3a" }), json!({})] {
        let api = ReservationProbeApi::default();
        let guard = registered_guard(&api);
        let mut binding = None;
        let req = classify(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "client.hello", "params": params
        }))
        .unwrap();
        let outcome = super::handle(req, &api, &mut binding, true, TEST_DAEMON_VERSION, |id| {
            guard.claim_hello(id)
        })
        .await;
        let Some(ClaimedHello::Reserved(hello)) = outcome.bound.as_ref() else {
            panic!("a registered guard's hello completes reserved ({params})");
        };
        let bound = hello.client_id().clone();
        let (persisted, active) = api.active_during_upsert.lock().unwrap().clone().unwrap();
        assert!(active, "{persisted} reserved before its row is persisted");
        assert_eq!(persisted, bound.as_str());
        assert_eq!(binding.as_ref(), Some(&bound));
        let resp = parsed(outcome);
        assert_eq!(resp["result"]["clientId"], json!(bound.as_str()));
    }
}

/// A hello that fails after claiming its id drops the claim, so the id is
/// not left active and nothing is returned to bind.
#[tokio::test]
async fn failed_hello_releases_its_claim() {
    let api = ReservationProbeApi {
        fail: true,
        ..ReservationProbeApi::default()
    };
    let guard = registered_guard(&api);
    let mut binding = None;
    let req = classify(&json!({
        "jsonrpc": "2.0", "id": 1, "method": "client.hello",
        "params": { "clientId": "cli-7f3a" }
    }))
    .unwrap();
    let outcome = super::handle(req, &api, &mut binding, true, TEST_DAEMON_VERSION, |id| {
        guard.claim_hello(id)
    })
    .await;
    assert!(outcome.bound.is_none());
    assert!(parsed(outcome).get("error").is_some());
    let (persisted, active) = api.active_during_upsert.lock().unwrap().clone().unwrap();
    assert!(active, "claimed before the failed upsert");
    assert!(
        !api.registry
            .client_active(&ClientId::from_string(persisted)),
        "the failed hello released its claim"
    );
    assert_eq!(guard.bound_client_id(), None);
}

/// A hello rejected before resolving an id (an invalid `clientId`) never
/// claims one.
#[tokio::test]
async fn invalid_hello_claims_nothing() {
    let api = ReservationProbeApi::default();
    let mut binding = None;
    let req = classify(&json!({
        "jsonrpc": "2.0", "id": 1, "method": "client.hello", "params": { "clientId": 7 }
    }))
    .unwrap();
    let outcome = super::handle(req, &api, &mut binding, true, TEST_DAEMON_VERSION, |_| {
        panic!("an invalid hello must not claim an id")
    })
    .await;
    assert!(outcome.bound.is_none());
    assert!(api.active_during_upsert.lock().unwrap().is_none());
}

/// `remoteMachines: 1` (with `remoteInitialAgent: 1`: `workspace.create`
/// accepts `initialAgent.placement`) and `startupStatus: 1` are added only
/// when the running daemon supports them, and only to a successful hello.
#[test]
fn runtime_capabilities_are_added_only_when_on() {
    let ok = json!({ "jsonrpc": "2.0", "id": 1, "result": {
        "server": { "capabilities": { "liveState": true } } } })
    .to_string();
    let caps = |frame: Option<String>| -> Value {
        serde_json::from_str::<Value>(&frame.unwrap()).unwrap()["result"]["server"]["capabilities"]
            .clone()
    };
    assert_eq!(
        caps(with_runtime_capabilities(
            Some(ok.clone()),
            DaemonMode::Regular,
            false,
            false
        )),
        json!({ "liveState": true, "providerAuthFlow": 1 })
    );
    assert_eq!(
        caps(with_runtime_capabilities(
            Some(ok.clone()),
            DaemonMode::Regular,
            false,
            true
        )),
        json!({
            "liveState": true,
            "providerAuthFlow": 1,
            "remoteLinkTraffic": 1,
            "remoteMachines": 1,
            "remoteInitialAgent": 1,
            "remoteScripts": 1,
            "cloudMachines": 1,
            "cloudMachineEntries": 1,
            "cloudMachineProviders": 1,
            "remoteMachineModels": 1,
            "remoteMachineClaim": 1,
            "machineOrder": 1,
            "machineRoles": 1,
            "machineStrategy": 1,
            "isolatedPlacement": 1,
            "localRunners": 1,
            "remoteSetupRetry": 1,
            "machineTransfer": 1,
        })
    );
    assert_eq!(
        caps(with_runtime_capabilities(
            Some(ok.clone()),
            DaemonMode::Regular,
            true,
            true
        )),
        json!({
            "liveState": true,
            "providerAuthFlow": 1,
            "remoteLinkTraffic": 1,
            "remoteMachines": 1,
            "remoteInitialAgent": 1,
            "remoteScripts": 1,
            "cloudMachines": 1,
            "cloudMachineEntries": 1,
            "cloudMachineProviders": 1,
            "remoteMachineModels": 1,
            "remoteMachineClaim": 1,
            "machineOrder": 1,
            "machineRoles": 1,
            "machineStrategy": 1,
            "isolatedPlacement": 1,
            "localRunners": 1,
            "remoteSetupRetry": 1,
            "machineTransfer": 1,
            "startupStatus": 1,
        })
    );
    assert_eq!(
        caps(with_runtime_capabilities(
            Some(ok.clone()),
            DaemonMode::Orchestrator,
            false,
            false
        ))
        .get("providerAuthFlow"),
        None
    );
    assert_eq!(
        caps(with_runtime_capabilities(
            Some(ok.clone()),
            DaemonMode::Node,
            false,
            false
        ))
        .get("providerAuthFlow"),
        None
    );
    let homes = |mode: DaemonMode, remote: bool| {
        caps(with_runtime_capabilities(
            Some(ok.clone()),
            mode,
            false,
            remote,
        ))
        .get("workspaceHomes")
        .cloned()
    };
    assert_eq!(homes(DaemonMode::Orchestrator, true), Some(json!(1)));
    assert_eq!(homes(DaemonMode::Orchestrator, false), Some(json!(1)));
    assert_eq!(homes(DaemonMode::Regular, true), None);
    let orchestrator = caps(with_runtime_capabilities(
        Some(ok.clone()),
        DaemonMode::Orchestrator,
        false,
        true,
    ));
    assert_eq!(orchestrator["isolatedPlacement"], json!(1));
    assert_eq!(orchestrator.get("localRunners"), None);
    assert_eq!(homes(DaemonMode::Node, false), None);
    let error = json!({ "jsonrpc": "2.0", "id": 1, "error": { "code": -32602 } }).to_string();
    let patched =
        with_runtime_capabilities(Some(error.clone()), DaemonMode::Node, true, true).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&patched).unwrap(),
        serde_json::from_str::<Value>(&error).unwrap()
    );
    assert_eq!(
        with_runtime_capabilities(None, DaemonMode::Node, true, true),
        None
    );
}

/// `localWhisper: 1` is added only when on, and only to a successful hello.
#[test]
fn local_whisper_capability_is_added_only_when_on() {
    let ok = json!({ "jsonrpc": "2.0", "id": 1, "result": {
        "server": { "capabilities": { "liveState": true } } } })
    .to_string();
    let caps = |frame: Option<String>| -> Value {
        serde_json::from_str::<Value>(&frame.unwrap()).unwrap()["result"]["server"]["capabilities"]
            .clone()
    };
    assert_eq!(
        caps(with_local_whisper(Some(ok.clone()), false)),
        json!({ "liveState": true })
    );
    assert_eq!(
        caps(with_local_whisper(Some(ok), true)),
        json!({ "liveState": true, "localWhisper": 1 })
    );
    let error = json!({ "jsonrpc": "2.0", "id": 1, "error": { "code": -32600 } }).to_string();
    assert_eq!(
        with_local_whisper(Some(error.clone()), true).as_deref(),
        Some(error.as_str())
    );
}

/// `server.daemonMode` reports the running mode on every successful hello.
#[test]
fn hello_reports_the_daemon_mode() {
    let ok = json!({ "jsonrpc": "2.0", "id": 1, "result": { "server": { "capabilities": {} } } })
        .to_string();
    let mode = |mode: DaemonMode| -> Value {
        serde_json::from_str::<Value>(
            &with_runtime_capabilities(Some(ok.clone()), mode, false, false).unwrap(),
        )
        .unwrap()["result"]["server"]["daemonMode"]
            .clone()
    };
    assert_eq!(mode(DaemonMode::Regular), json!("regular"));
    assert_eq!(mode(DaemonMode::Node), json!("node"));
    assert_eq!(mode(DaemonMode::Orchestrator), json!("orchestrator"));
}
