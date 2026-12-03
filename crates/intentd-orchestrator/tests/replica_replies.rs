//! Replies on a replica (stage D, replica mode): a tenant's `Services` in a
//! process that does not hold the tenant lease, over a request store handle,
//! with empty owner memory (no agent manager, no running agents, no homes
//! opened here). Each request-safe reply that read owner memory in stage C
//! either reads a shared source on a replica or leaves the field out, as
//! documented in `ACCEPTED_OWNER_LOCAL`. See `docs/ARCHITECTURE.md`
//! (monorepo), "Replica mode".
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(feature = "postgres")]

use std::sync::Arc;
use std::time::Duration;

use intent_core::request_scope::{scope, ScopeCounts};
use intent_core::{
    with_caller, AgentId, AgentStatus, Caller, ContextItem, Principal, PrincipalId, WorkspaceId,
    WorkspaceRole,
};
use intent_services::feature_api::EventBus;
use intent_services::replica::ReplicaState;
use intent_services::test_support::fixtures;
use intent_services::{Services, SettingsRegistry};
use intent_store::postgres::{self, PgPool, PostgresOptions, SecretKeyring, TenantId, TenantLease};
use intent_store::{OrchestratorOnly, Store};
use intent_transport::router::handle_message;
use intentd_orchestrator::secrets::TenantSecrets;
use intentd_orchestrator::settings::TenantSettings;
use serde_json::{json, Value};
use tokio::sync::watch;

const LONG_TTL: Duration = Duration::from_secs(60);

/// The gates a request-safe call may still hand work to on a replica, each
/// annotated replica-safe in `ACCEPTED_OWNER_LOCAL`.
const REPLICA_ACCEPTED: &[&str] = &["event_writer", "event_fanout", "line_attribution_recompute"];

async fn pool() -> Option<PgPool> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    let pool = postgres::connect(&url, 8).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    Some(pool)
}

fn tenant(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    )
}

fn keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x44; 32]).unwrap())
}

/// A process's `Services` over `store`, wired as the orchestrator wires a
/// tenant's: its own event bus, the tenant's settings document (its own
/// registry) and the tenant's secret rows.
fn services(store: &Store) -> Services {
    let registry = SettingsRegistry::load_from_store(Arc::new(TenantSettings::new(store).unwrap()))
        .expect("load the tenant settings");
    Services::new_isolated(store.clone())
        .with_event_bus(EventBus::new(store.clone()))
        .with_settings_registry(Arc::new(registry))
        .with_secret_store(Arc::new(TenantSecrets::new(store, keyring()).unwrap()))
        .with_orchestrator_mode(true)
}

/// The owner: process `owner` claimed the tenant.
struct Owner {
    store: Store,
    api: Services,
    _lease: TenantLease,
}

async fn owner(pool: &PgPool, tenant: &str) -> Owner {
    let (store, lease) = Store::open_postgres_owned_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        "owner",
        "owner",
        LONG_TTL,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("claim the tenant");
    let api = services(&store);
    Owner {
        store,
        api,
        _lease: lease,
    }
}

/// A replica of the tenant in process `replica`: a request store handle
/// and `Services` with empty owner memory, whose lease watcher names the
/// owner.
struct Replica {
    store: Store,
    api: Services,
    _holder: watch::Sender<Option<String>>,
}

async fn replica(pool: &PgPool, tenant: &str) -> Replica {
    let store = Store::open_postgres_request_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        "replica",
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open a request handle");
    let (holder, watching) = watch::channel(Some("owner".to_owned()));
    let api = services(&store).with_replica(ReplicaState::new(watching));
    Replica {
        store,
        api,
        _holder: holder,
    }
}

async fn call(api: &Services, method: &str, params: Value) -> Value {
    let msg = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }).to_string();
    let reply = with_caller(Caller::Daemon, handle_message(api, &msg))
        .await
        .expect("a reply");
    serde_json::from_str(&reply).expect("a JSON reply")
}

/// `method` on the replica, inside the replica's request-write scope, as the
/// replica's router dispatches every call; with what the scope logged.
async fn replica_call(replica: &Replica, method: &str, params: Value) -> (Value, ScopeCounts) {
    let log = intent_core::WorkspaceApi::replica_scope(&replica.api).expect("a replica scope");
    let reply = scope(log.clone(), call(&replica.api, method, params)).await;
    (reply, log.counts())
}

#[track_caller]
fn result(reply: &Value) -> &Value {
    assert!(reply.get("error").is_none(), "{reply}");
    &reply["result"]
}

/// Nothing on the replica reached owner-only store work or a process-local
/// gate, and it handed work only to the replica-safe accepted gates.
#[track_caller]
fn assert_replica_safe(replica: &Replica, counts: &ScopeCounts) {
    assert!(counts.owner_writes.is_empty(), "{counts:?}");
    assert!(counts.owner_local.is_empty(), "{counts:?}");
    for gate in &counts.accepted {
        assert!(
            REPLICA_ACCEPTED.contains(gate),
            "{gate} reads owner memory on a replica: {counts:?}"
        );
    }
    let totals = replica.api.replica().expect("a replica").scope_totals();
    assert_eq!(totals.owner_local(), 0);
    assert_eq!(totals.owner_writes(), 0);
}

async fn seed_workspace(store: &Store) -> WorkspaceId {
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&fixtures::workspace(&ws))
        .await
        .expect("seed the workspace");
    ws
}

async fn seed_agent(store: &Store, ws: &WorkspaceId) -> AgentId {
    let agent = AgentId::from(format!("agent-{}", uuid::Uuid::new_v4()).as_str());
    store
        .insert_agent_session(&fixtures::session(&agent, ws))
        .await
        .expect("seed the agent");
    agent
}

/// Persist `agent`'s status as the owner's agent runtime does at a turn's
/// start (`active`, in flight) and end (`idle`, not).
async fn set_turn(store: &Store, ws: &WorkspaceId, agent: &AgentId, running: bool) {
    let status = if running {
        AgentStatus::Active
    } else {
        AgentStatus::RuntimeIdle
    };
    store
        .set_agent_session_status(ws, agent, status, running, &intent_core::now_iso(), None)
        .await
        .expect("persist the turn status");
}

async fn seed_principal(store: &Store) -> PrincipalId {
    let principal = Principal {
        id: PrincipalId::new(),
        identity: None,
        github_user_id: None,
        login: Some("guest".into()),
        display_name: Some("Guest".into()),
        avatar_url: None,
        is_primary: false,
        created_at: intent_core::now_iso(),
        updated_at: intent_core::now_iso(),
    };
    store
        .upsert_principal(&principal)
        .await
        .expect("seed the principal");
    store
        .insert_principal_credential(&principal.id, &uuid::Uuid::new_v4().simple().to_string())
        .await
        .expect("seed a credential");
    principal.id
}

async fn display_status_events(store: &Store, ws: &WorkspaceId) -> usize {
    store
        .events_after(0, -1)
        .await
        .expect("read the event log")
        .into_iter()
        .filter(|(event, _)| {
            event.workspace_id == *ws
                && event.event_type == intent_core::events::WORKSPACE_DISPLAY_STATUS_CHANGED
        })
        .count()
}

/// A replica runs no agents, so its own activity map is empty and would
/// always say `idle`. Its reply reads the stored session state the owner's
/// agent runtime writes at each turn's start and end instead, and reaches
/// no owner memory to do it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_reply_reads_agent_activity_from_stored_sessions() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("replica-activity");
    let owner = owner(&pool, &tenant).await;
    let replica = replica(&pool, &tenant).await;
    let ws = seed_workspace(&owner.store).await;
    let agent = seed_agent(&owner.store, &ws).await;

    set_turn(&owner.store, &ws, &agent, true).await;
    let (reply, counts) = replica_call(
        &replica,
        "workspace.update",
        json!({ "workspaceId": ws, "title": "Running" }),
    )
    .await;
    assert_eq!(
        result(&reply)["workspace"]["activity"],
        "agent_running",
        "{reply}"
    );
    assert_replica_safe(&replica, &counts);

    // A read the replica serves agrees with its writes.
    let got = intent_core::WorkspaceApi::get_workspace(&replica.api, ws.clone())
        .await
        .expect("read the workspace on the replica");
    assert_eq!(got.activity, intent_core::WorkspaceActivity::AgentRunning);

    set_turn(&owner.store, &ws, &agent, false).await;
    let (reply, counts) = replica_call(
        &replica,
        "workspace.update",
        json!({ "workspaceId": ws, "title": "Settled" }),
    )
    .await;
    assert_eq!(result(&reply)["workspace"]["activity"], "idle", "{reply}");
    assert_replica_safe(&replica, &counts);
}

/// Display-status transitions come from the owner, which runs the agents
/// and holds the baseline: a replica records no baseline and emits no
/// `workspace:displayStatus-changed`, where the owner, given the same
/// change, does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_emits_no_display_status_transition() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("replica-display");
    let owner = owner(&pool, &tenant).await;
    let replica = replica(&pool, &tenant).await;

    // Each process recomputes after a change the other one made.
    for (api, other, emits) in [
        (&replica.api, &owner.api, false),
        (&owner.api, &replica.api, true),
    ] {
        let ws = seed_workspace(&owner.store).await;
        seed_agent(&owner.store, &ws).await;
        // A baseline, then a change that moves the derivation (the
        // workspace flag at `review_required` raises needs-attention).
        api.maybe_emit_display_status_changed(&ws).await;
        result(
            &call(
                other,
                "workspace.update",
                json!({ "workspaceId": ws, "attention": "review_required" }),
            )
            .await,
        );
        let before = display_status_events(&owner.store, &ws).await;
        api.maybe_emit_display_status_changed(&ws).await;
        let emitted = display_status_events(&owner.store, &ws).await - before;
        assert_eq!(emitted, usize::from(emits), "replica: {}", api.is_replica());
    }
}

/// The reply of a request-safe workspace write on a replica leaves out what
/// only the owner's memory knows, and reads none of it: deferred attention
/// and secret-request waiters (`agent_attention`), the home's in-progress
/// setup (`home_setup_status`) and the display-status baseline
/// (`display_status_cache`). Its stored rows are still right.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_reply_reads_no_owner_memory() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("replica-omit");
    let owner = owner(&pool, &tenant).await;
    let replica = replica(&pool, &tenant).await;
    let ws = seed_workspace(&owner.store).await;
    seed_agent(&owner.store, &ws).await;

    for (method, params) in [
        (
            "workspace.update",
            json!({ "workspaceId": ws, "title": "Replica", "attention": "review_required" }),
        ),
        ("workspace.dismissAttention", json!({ "workspaceId": ws })),
        ("workspace.markSeen", json!({ "workspaceId": ws })),
        (
            "workspace.setAutoCommit",
            json!({ "workspaceId": ws, "enabled": false }),
        ),
    ] {
        let (reply, counts) = replica_call(&replica, method, params).await;
        result(&reply);
        assert_replica_safe(&replica, &counts);
    }
    let row = owner.store.get_workspace(&ws).await.expect("reload");
    assert_eq!(row.title, "Replica");
    assert_eq!(row.attention, intent_core::WorkspaceAttention::None);
}

/// `workspace.members.add` on a replica enforces the guest cap the tenant's
/// settings document holds when the add commits, not the replica's
/// snapshot: here the owner lowered the cap after the replica loaded its
/// settings, and no follower ran, so the snapshot still allows the add.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_members_add_reads_the_guest_cap_in_its_write() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("replica-cap");
    let owner = owner(&pool, &tenant).await;
    let replica = replica(&pool, &tenant).await;
    let ws = seed_workspace(&owner.store).await;
    let seated = seed_principal(&owner.store).await;
    owner
        .store
        .add_workspace_member(&ws, &seated, WorkspaceRole::Collaborator)
        .await
        .expect("seat a guest");
    result(
        &call(
            &owner.api,
            "settings.update",
            json!({ "changes": [{ "path": "sharing.maxGuestsPerWorkspace", "value": 1 }] }),
        )
        .await,
    );

    let next = seed_principal(&owner.store).await;
    let (reply, counts) = replica_call(
        &replica,
        "workspace.members.add",
        json!({ "workspaceId": ws, "principalId": next }),
    )
    .await;
    assert_eq!(
        reply["error"]["data"]["code"], "guest-limit",
        "the cap of 1 is full: {reply}"
    );
    assert_replica_safe(&replica, &counts);
    let role = owner
        .store
        .get_workspace_member_role(&ws, &next)
        .await
        .expect("read the member role");
    assert_eq!(role, None, "no seat past the cap");

    // Raised again by the owner: the replica's next add sees it at once.
    result(
        &call(
            &owner.api,
            "settings.update",
            json!({ "changes": [{ "path": "sharing.maxGuestsPerWorkspace", "value": 5 }] }),
        )
        .await,
    );
    let (reply, counts) = replica_call(
        &replica,
        "workspace.members.add",
        json!({ "workspaceId": ws, "principalId": next }),
    )
    .await;
    assert_eq!(result(&reply)["added"], true, "{reply}");
    assert_replica_safe(&replica, &counts);
}

/// A context or UI-context write that commits after another process
/// deleted the workspace is `NotFound` (the workspace's absence is read in
/// the write, under the tenant writer lock), not a foreign-key `Internal`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_context_write_after_a_delete_elsewhere_is_not_found() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("replica-context");
    let owner = owner(&pool, &tenant).await;
    let replica = replica(&pool, &tenant).await;
    let ws = seed_workspace(&owner.store).await;
    owner
        .store
        .delete_workspace(&ws)
        .await
        .expect("delete the workspace");

    let item: ContextItem =
        serde_json::from_value(json!({ "id": "ctx-1", "kind": "note", "label": "late" }))
            .expect("a context item");
    for items in [vec![item], Vec::new()] {
        let got = scope(
            intent_core::WorkspaceApi::replica_scope(&replica.api).unwrap(),
            replica.store.replace_workspace_context_items(&ws, &items),
        )
        .await;
        assert!(
            matches!(got, Err(intent_core::Error::NotFound(_))),
            "{} items: {got:?}",
            items.len()
        );
    }
    let got = scope(
        intent_core::WorkspaceApi::replica_scope(&replica.api).unwrap(),
        replica
            .store
            .update_workspace_ui_context(&ws, &json!({ "late": true })),
    )
    .await;
    assert!(
        matches!(got, Err(intent_core::Error::NotFound(_))),
        "{got:?}"
    );
}

/// The cap read in the write parses the stored document as the settings
/// registry loads it: a legacy key the registry tolerates (here
/// `[experimental]`) must not fail every member add.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cap_read_in_the_write_tolerates_legacy_settings_keys() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("replica-cap-legacy");
    let owner = owner(&pool, &tenant).await;
    let document = TenantSettings::new(&owner.store).unwrap();
    let current = intent_services::SettingsDocumentStore::load(&document)
        .unwrap()
        .map_or(0, |stored| stored.revision);
    let written = intent_services::SettingsDocumentStore::compare_and_set(
        &document,
        current,
        "[sharing]\nmaxGuestsPerWorkspace = 3\n\n[experimental]\nremoteAgents = true\n",
    )
    .unwrap();
    assert!(matches!(
        written,
        intent_services::SettingsWrite::Written(_)
    ));
    let replica = replica(&pool, &tenant).await;
    let ws = seed_workspace(&owner.store).await;
    let guest = seed_principal(&owner.store).await;

    let (reply, counts) = replica_call(
        &replica,
        "workspace.members.add",
        json!({ "workspaceId": ws, "principalId": guest }),
    )
    .await;
    assert_eq!(result(&reply)["added"], true, "{reply}");
    assert_replica_safe(&replica, &counts);
}
