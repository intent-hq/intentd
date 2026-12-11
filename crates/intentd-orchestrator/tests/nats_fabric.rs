//! The NATS event fabric between two processes of one Postgres tenant: each
//! process's bus (`EventBus::with_nats`, its own store and NATS connection)
//! sees the other's durable events, in the log's seq order, and the events
//! a process never sent to NATS are read from the log.
//!
//! Needs `--features postgres`, `INTENT_STORE_TEST_PG_URL` and a
//! `nats-server` (the `store-postgres` CI job has all three); skipped
//! without them unless `INTENT_STORE_REQUIRE_PG=1` / `INTENTD_REQUIRE_NATS=1`.
#![cfg(feature = "postgres")]

use std::time::Duration;

use intent_core::{with_caller, ActorType, Caller, EventActor, WorkspaceId};
use intent_services::events::{EventBus, NatsConfig, NatsLink, Subscription, SubscriptionFilter};
use intent_services::test_support::fixtures::workspace;
use intent_store::postgres::{self, PgPool, PostgresOptions, TenantId};
use intent_store::{NewEvent, OrchestratorOnly, Store};
use intentd_test_support::nats::NatsServer;

/// The hang guard of each wait.
fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(30))
}
const KIND: &str = "note:updated";
/// Events each process publishes in the two-process test.
const EACH: usize = 25;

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

/// An unclaimed store of `tenant`, as opened by the daemon `process`.
async fn open(pool: &PgPool, tenant: &str, process: &str) -> Store {
    Store::open_postgres_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        process,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant store")
}

async fn link(server: &NatsServer, instance: &str) -> NatsLink {
    let config = NatsConfig::parse(&server.url(), None).unwrap().unwrap();
    NatsLink::connect(&config, instance).await.unwrap()
}

fn tenant() -> String {
    format!(
        "nats-fabric-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    )
}

async fn publish(bus: &EventBus, ws: &WorkspaceId, label: &str) {
    let event = NewEvent {
        workspace_id: ws.clone(),
        timestamp: "2026-12-11T00:00:00Z".into(),
        event_type: KIND.into(),
        actor: EventActor {
            actor_type: ActorType::System,
            ..EventActor::default()
        },
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: serde_json::json!({ "label": label }),
    };
    with_caller(Caller::Daemon, bus.publish(&event))
        .await
        .unwrap_or_else(|e| panic!("publish {label}: {e}"));
}

/// The labels of the next `n` test events a subscription receives.
async fn labels(sub: &mut Subscription, n: usize) -> Vec<String> {
    let mut seen = Vec::new();
    while seen.len() < n {
        let batch = tokio::time::timeout(wait(), sub.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out after {seen:?}"))
            .expect("subscription open");
        seen.extend(
            batch
                .into_iter()
                .filter(|event| event.event_type == KIND)
                .map(|event| event.data["label"].as_str().unwrap().to_owned()),
        );
    }
    seen
}

/// The labels of the test events in the log, in seq order.
async fn log_order(store: &Store) -> Vec<String> {
    store
        .events_after(0, 10_000)
        .await
        .expect("read the log")
        .into_iter()
        .filter(|(event, _)| event.event_type == KIND)
        .map(|(event, _)| event.data["label"].as_str().unwrap().to_owned())
        .collect()
}

/// Two processes publish at once; each process's subscriber sees every
/// event of both, once, in the log's seq order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_buses_on_one_nats_server_see_each_others_durable_events_in_seq_order() {
    let Some(pool) = pool().await else { return };
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let tenant = tenant();
    let (store_a, store_b) = (
        open(&pool, &tenant, "process-a").await,
        open(&pool, &tenant, "process-b").await,
    );
    let ws = WorkspaceId::from("nats");
    store_a.insert_workspace(&workspace(&ws)).await.unwrap();
    let bus_a = EventBus::with_nats(store_a.clone(), &link(&server, "a").await, &tenant)
        .await
        .unwrap();
    let bus_b = EventBus::with_nats(store_b, &link(&server, "b").await, &tenant)
        .await
        .unwrap();
    let mut sub_a = bus_a.subscribe(SubscriptionFilter::default());
    let mut sub_b = bus_b.subscribe(SubscriptionFilter::default());

    let writers = [("a", bus_a.clone()), ("b", bus_b.clone())].map(|(name, bus)| {
        let ws = ws.clone();
        tokio::spawn(async move {
            for i in 0..EACH {
                publish(&bus, &ws, &format!("{name}{i}")).await;
            }
        })
    });
    for writer in writers {
        writer.await.unwrap();
    }
    let committed = log_order(&store_a).await;
    assert_eq!(committed.len(), 2 * EACH);
    assert_eq!(labels(&mut sub_a, 2 * EACH).await, committed, "process a");
    assert_eq!(labels(&mut sub_b, 2 * EACH).await, committed, "process b");
    bus_a.shutdown().await.unwrap();
    bus_b.shutdown().await.unwrap();
}

/// A process that commits an event but never sends it (here: a bus off
/// NATS, as a publisher that crashed after its commit): the next event of
/// the chain makes every other process read it from the log, in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_event_never_sent_is_filled_from_the_log() {
    let Some(pool) = pool().await else { return };
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let tenant = tenant();
    let (store_a, store_b, store_c) = (
        open(&pool, &tenant, "process-a").await,
        open(&pool, &tenant, "process-b").await,
        open(&pool, &tenant, "process-c").await,
    );
    let ws = WorkspaceId::from("nats");
    store_a.insert_workspace(&workspace(&ws)).await.unwrap();
    let bus_a = EventBus::with_nats(store_a, &link(&server, "a").await, &tenant)
        .await
        .unwrap();
    let bus_b = EventBus::with_nats(store_b, &link(&server, "b").await, &tenant)
        .await
        .unwrap();
    let silent = EventBus::new(store_c);
    let mut sub_b = bus_b.subscribe(SubscriptionFilter::default());
    publish(&silent, &ws, "never-sent").await;
    publish(&bus_a, &ws, "after").await;
    assert_eq!(labels(&mut sub_b, 2).await, ["never-sent", "after"]);
    for bus in [bus_a, bus_b, silent] {
        bus.shutdown().await.unwrap();
    }
}
