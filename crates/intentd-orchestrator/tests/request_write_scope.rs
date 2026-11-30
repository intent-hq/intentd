//! The request-write scope (stage C, `intent_transport::request_role`) on a
//! Postgres tenant: each request-safe method, run through the router inside
//! the scope on an owner store, writes only through gates that hold across
//! processes, and a scoped write stops once another process took the tenant
//! over. See `docs/ARCHITECTURE.md` (monorepo), "Owner work vs request
//! writes".
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(feature = "postgres")]

use std::time::Duration;

use intent_core::request_scope::{scope, ScopeCounts, ScopeLog, ACCEPTED_OWNER_LOCAL};
use intent_core::{with_caller, AgentId, Caller, WorkspaceId};
use intent_services::feature_api::EventBus;
use intent_services::test_support::fixtures;
use intent_services::Services;
use intent_store::postgres::{self, PgPool, PostgresOptions, TenantId, TenantLease};
use intent_store::{OrchestratorOnly, Store};
use intent_transport::request_role::{self, RequestLabel};
use intent_transport::router::handle_message;
use intentd_test_support::{test_timeout, PausePoint};
use serde_json::{json, Value};

const LONG_TTL: Duration = Duration::from_secs(60);
const SHORT_TTL: Duration = Duration::from_millis(500);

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

/// The owner store of process `process`: it claimed `tenant` for `ttl`.
async fn open_owned(
    pool: &PgPool,
    tenant: &str,
    process: &str,
    ttl: Duration,
) -> (Store, TenantLease) {
    Store::open_postgres_owned_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        process,
        process,
        ttl,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("claim the tenant")
}

/// A process's `Services` over `store`, with its own durable event bus.
fn services(store: &Store) -> Services {
    Services::new_isolated(store.clone()).with_event_bus(EventBus::new(store.clone()))
}

async fn seed_workspace(store: &Store) -> WorkspaceId {
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&fixtures::workspace(&ws))
        .await
        .expect("seed the workspace");
    ws
}

/// Call `method` through the router, as the daemon.
async fn call(api: &Services, method: &str, params: Value) -> Value {
    let msg = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }).to_string();
    let reply = with_caller(Caller::Daemon, handle_message(api, &msg))
        .await
        .expect("a reply");
    serde_json::from_str(&reply).expect("a JSON reply")
}

/// [`call`] inside a request-write scope, with what the scope logged.
async fn scoped_call(api: &Services, method: &str, params: Value) -> (Value, ScopeCounts) {
    let log = ScopeLog::default();
    let reply = scope(log.clone(), call(api, method, params)).await;
    (reply, log.counts())
}

#[track_caller]
fn result(reply: &Value) -> &Value {
    assert!(reply.get("error").is_none(), "{reply}");
    &reply["result"]
}

/// The types of the durable events of `ws`, in seq order.
async fn event_types(store: &Store, ws: &WorkspaceId) -> Vec<String> {
    store
        .events_after(0, -1)
        .await
        .expect("read the event log")
        .into_iter()
        .map(|(event, _)| serde_json::to_value(event).unwrap())
        .filter(|event| event["workspaceId"] == ws.as_str())
        .map(|event| event["type"].as_str().unwrap_or_default().to_owned())
        .collect()
}

/// A top-level session of `ws` whose last message (from the assistant) its
/// user has not seen: `workspace.markSeen` advances its marker.
async fn seed_unseen_session(store: &Store, ws: &WorkspaceId) -> AgentId {
    let agent = AgentId::from(format!("agent-{}", uuid::Uuid::new_v4().simple()).as_str());
    store
        .insert_agent_session(&fixtures::session(&agent, ws))
        .await
        .expect("seed the session");
    for role in ["user", "assistant"] {
        store
            .append_agent_message(&agent, role, &json!("hi"), &intent_core::now_iso())
            .await
            .expect("seed a message");
    }
    agent
}

/// What one request-safe method's fixture checks after its scoped call.
enum Effect {
    /// The workspace's title is now this.
    Title(&'static str),
    /// `workspace.getAutoCommit` reports this workspace override.
    AutoCommit(bool),
    /// The workspace's attention is `none`.
    AttentionCleared,
}

/// The fixture of each request-safe method: its setup (outside the scope),
/// its params, the event types its call must add, and its effect. A
/// request-safe method without one fails the test.
struct Fixture {
    params: Value,
    events: &'static [&'static str],
    effect: Effect,
}

async fn fixture(method: &str, api: &Services, store: &Store, ws: &WorkspaceId) -> Fixture {
    match method {
        "workspace.update" => Fixture {
            params: json!({
                "workspaceId": ws,
                "title": "Renamed",
                "tags": ["scoped"],
                "statusMessage": "request write",
                "label": "R1",
                "autoArchiveDisabled": true,
                "statusImageAssetId": null,
                "attention": "review_required",
            }),
            events: &["workspace:updated"],
            effect: Effect::Title("Renamed"),
        },
        "workspace.setAutoCommit" => Fixture {
            params: json!({ "workspaceId": ws, "enabled": false }),
            events: &["workspace:updated"],
            effect: Effect::AutoCommit(false),
        },
        "workspace.markSeen" => {
            // An unseen session (its marker advances) and the stored flag.
            seed_unseen_session(store, ws).await;
            result(
                &call(
                    api,
                    "workspace.update",
                    json!({ "workspaceId": ws, "attention": "unread" }),
                )
                .await,
            );
            Fixture {
                params: json!({ "workspaceId": ws }),
                events: &["agent:updated", "workspace:attention-changed"],
                effect: Effect::AttentionCleared,
            }
        }
        "workspace.dismissAttention" => {
            result(
                &call(
                    api,
                    "workspace.update",
                    json!({ "workspaceId": ws, "attention": "review_required" }),
                )
                .await,
            );
            Fixture {
                params: json!({ "workspaceId": ws }),
                events: &["workspace:attention-changed"],
                effect: Effect::AttentionCleared,
            }
        }
        other => panic!(
            "{other} is RequestSafe but has no fixture in request_write_scope.rs: add one (setup, \
             params, events, effect) before labelling it"
        ),
    }
}

/// Every request-safe method, run through the router inside the scope on an
/// owner store, succeeds and has its effect; it opens at least one write
/// (as a request write), reaches no owner-only store work, touches no
/// process-local gate and spawns no daemon task; and its events reach the
/// durable log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn request_safe_methods_touch_only_shared_gates() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("request-safe");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let api = services(&store);

    let methods: Vec<_> = request_role::methods_labelled(RequestLabel::RequestSafe).collect();
    // The workspace.update fixture runs every request-safe field.
    let update = fixture("workspace.update", &api, &store, &WorkspaceId::new()).await;
    let mut fields: Vec<&str> = update
        .params
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .filter(|field| *field != "workspaceId")
        .collect();
    fields.sort_unstable();
    let mut safe = request_role::REQUEST_SAFE_UPDATE_FIELDS.to_vec();
    safe.sort_unstable();
    assert_eq!(
        fields, safe,
        "the workspace.update fixture covers every request-safe field"
    );
    assert!(!methods.is_empty());
    for method in methods {
        let ws = seed_workspace(&store).await;
        let fixture = fixture(method, &api, &store, &ws).await;
        assert!(
            request_role::request_safe_call(method, fixture.params.as_object().unwrap()),
            "{method}: the fixture's shape dispatches as the owner"
        );
        let before = event_types(&store, &ws).await;

        let (reply, counts) = scoped_call(&api, method, fixture.params).await;
        result(&reply);
        assert!(
            counts.owner_writes.is_empty(),
            "{method} reached owner-only store work: {counts:?}"
        );
        assert!(
            counts.owner_local.is_empty(),
            "{method} reached a process-local gate (or spawned a daemon task): {counts:?}"
        );
        // Owner-local state it still hands work to must be on the accepted
        // list, which says what stage D needs instead.
        for gate in &counts.accepted {
            assert!(
                ACCEPTED_OWNER_LOCAL.iter().any(|(name, _)| name == gate),
                "{method}: {gate} is not accepted: {counts:?}"
            );
        }
        assert!(
            counts.writes_opened >= 1,
            "{method} opened no write, so the fixture proves nothing: {counts:?}"
        );

        let after = event_types(&store, &ws).await;
        let added = &after[before.len()..];
        for expected in fixture.events {
            assert!(
                added.iter().any(|seen| seen == expected),
                "{method}: no {expected} event in {added:?}"
            );
        }
        let row = store.get_workspace(&ws).await.expect("reload");
        match fixture.effect {
            Effect::Title(title) => assert_eq!(row.title, title, "{method}"),
            Effect::AutoCommit(enabled) => {
                let read = call(
                    &api,
                    "workspace.getAutoCommit",
                    json!({ "workspaceId": ws }),
                )
                .await;
                assert_eq!(
                    result(&read)["autoCommit"],
                    json!({ "enabled": enabled, "source": "workspace" }),
                    "{method}"
                );
            }
            Effect::AttentionCleared => assert_eq!(
                row.attention,
                intent_core::WorkspaceAttention::None,
                "{method}"
            ),
        }
    }
}

/// A sample of read-only methods opens no write inside the scope.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sampled_read_only_methods_open_no_write() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("read-only");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let api = services(&store);
    let ws = seed_workspace(&store).await;
    seed_unseen_session(&store, &ws).await;

    let mut wrote = Vec::new();
    for method in [
        "workspace.get",
        "workspace.list",
        "workspace.getAutoCommit",
        "workspace.getContext",
        "workspace.getUiContext",
        "workspace.members.list",
        "workspace.getSetupScript",
        "task.list",
        "comment.list",
        "discussion.list",
        "hook.list",
        "prMonitor.list",
        "settings.list",
        "agent.list",
    ] {
        assert_eq!(
            request_role::label(method),
            Some(RequestLabel::ReadOnly),
            "{method}"
        );
        let (_reply, counts) = scoped_call(&api, method, json!({ "workspaceId": ws })).await;
        if counts.writes_opened > 0 || !counts.owner_writes.is_empty() {
            wrote.push((method, counts));
        }
    }
    assert!(
        wrote.is_empty(),
        "these ReadOnly methods wrote; label them OwnerOnly: {wrote:?}"
    );
}

/// Wait until `tenant`'s lease has expired by the database clock.
async fn wait_for_expiry(pool: &PgPool, tenant: &str) {
    tokio::time::timeout(test_timeout(Duration::from_secs(30)), async {
        loop {
            let expired: bool = sqlx::query_scalar(
                "SELECT expires_at <= clock_timestamp() FROM lease \
                 WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
            )
            .bind(tenant)
            .fetch_one(pool)
            .await
            .expect("read lease expiry");
            if expired {
                return;
            }
            // timing-guard: poll interval while waiting for the lease to expire by the database clock
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the lease expires");
}

/// Process 1 serves `workspace.setAutoCommit` inside the scope and is held
/// right after the scope opens; process 2 takes the tenant over; on
/// release, process 1's write is refused with `NotOwner` and the row is
/// unchanged. This proves the scope does not loosen the claim fence: the
/// request fence still compares the owner in a process that holds a claim
/// (an unscoped owner write is refused the same way). The scope-to-request
/// mapping itself is `write_role.rs`'s `request_scope_refuses_owner_only_writes`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scoped_request_write_is_refused_after_a_takeover() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("scope-takeover");
    let (store_1, _lease_1) = open_owned(&pool, &tenant, "process-1", SHORT_TTL).await;
    let ws = seed_workspace(&store_1).await;
    let api_1 = services(&store_1);
    let before = result(
        &call(
            &api_1,
            "workspace.getAutoCommit",
            json!({ "workspaceId": ws }),
        )
        .await,
    )
    .clone();

    let park = PausePoint::new("scoped setAutoCommit");
    let log = ScopeLog::default();
    let mut write = tokio::spawn({
        let (park, ws) = (park.clone(), ws.clone());
        scope(log.clone(), async move {
            park.pause().await;
            call(
                &api_1,
                "workspace.setAutoCommit",
                json!({ "workspaceId": ws, "enabled": false }),
            )
            .await
        })
    });
    assert!(park.reached(&mut write).await.is_none());

    wait_for_expiry(&pool, &tenant).await;
    let (store_2, _lease_2) = open_owned(&pool, &tenant, "process-2", LONG_TTL).await;
    park.release();
    let reply = write.await.expect("the write task");

    assert_eq!(
        reply["error"]["code"],
        json!(-32603),
        "refused as NotOwner (an internal-class domain error): {reply}"
    );
    let fence = store_1.tenant_fence().expect("process 1's claim");
    assert!(
        fence.is_fenced(),
        "the refused write fired process 1's fence"
    );
    let counts = log.counts();
    assert!(counts.writes_opened >= 1, "{counts:?}");
    assert!(counts.owner_writes.is_empty(), "{counts:?}");

    let api_2 = services(&store_2);
    let after = result(
        &call(
            &api_2,
            "workspace.getAutoCommit",
            json!({ "workspaceId": ws }),
        )
        .await,
    )
    .clone();
    assert_eq!(after, before, "the row is unchanged");
    assert!(
        !event_types(&store_2, &ws)
            .await
            .iter()
            .any(|t| t == "workspace:updated"),
        "no delta for the refused write"
    );
}
