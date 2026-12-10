//! The guest connection caps (`sharing.maxConnectionsPerGuest`,
//! `sharing.maxGuestConnections`) across every process of a tenant: the
//! owner and its replicas count a guest's live connections in the store
//! (`guest_connection`), so two processes never admit more than the cap
//! between them, and a refused upgrade is the `503` a single process gives.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(all(unix, feature = "postgres"))]

mod common;
mod lease_timing;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use common::{refused_status, wss, Wss};
use intent_core::{PrincipalId, WorkspaceId};
use intent_services::test_support::fixtures;
use intent_store::postgres::{self, PgPool, SecretKeyring};
use intent_store::{OrchestratorOnly, Store};
use intentd_orchestrator::listen::{ClientListeners, ListenConfig};
use intentd_orchestrator::serve::{
    serve_replica_with, serve_tenant, ReplicaTiming, ServedReplica, ServedTenant,
};

/// `DEFAULT_SHARING_MAX_CONNECTIONS_PER_GUEST`: the orchestrator serves
/// the default caps.
const PER_GUEST: usize = intent_core::config::DEFAULT_SHARING_MAX_CONNECTIONS_PER_GUEST as usize;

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

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

fn keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x44; 32]).unwrap())
}

fn config(dir: &Path, name: &str) -> ListenConfig {
    ListenConfig {
        socket_path: dir.join(format!("{name}.sock")),
        bind_addresses: vec![std::net::IpAddr::from([127, 0, 0, 1])],
        ws_port: 0,
        tls_dir: dir.join(format!("{name}-tls")),
        insecure: false,
    }
}

/// Process A (the owner) and process B (a replica) serving one tenant,
/// each with its own listeners.
struct TwoProcesses {
    owner: ServedTenant,
    a: ClientListeners,
    replica: ServedReplica,
    b: ClientListeners,
    _dir: tempfile::TempDir,
}

impl TwoProcesses {
    async fn start(pool: &PgPool, tenant: &str, run: &str) -> Self {
        common::request_writes_from_env();
        let dir = tempfile::tempdir().unwrap();
        let owner = serve_tenant(
            pool.clone(),
            tenant,
            &dir.path().join("a"),
            &format!("orch-a-{run}"),
            lease_timing::lease_timing(),
            keyring(),
            OrchestratorOnly::for_tests(),
        )
        .await
        .expect("A serves the tenant");
        let a = owner
            .listen(&config(dir.path(), "a"))
            .await
            .expect("A listens");
        let replica = serve_replica_with(
            pool.clone(),
            tenant,
            &dir.path().join("b"),
            &format!("orch-b-{run}"),
            keyring(),
            OrchestratorOnly::for_tests(),
            ReplicaTiming {
                poll: Duration::from_millis(100),
            },
        )
        .await
        .expect("B serves the tenant as a replica");
        let b = replica
            .listen(&config(dir.path(), "b"))
            .await
            .expect("B listens");
        Self {
            owner,
            a,
            replica,
            b,
            _dir: dir,
        }
    }

    fn store(&self) -> &Store {
        self.owner.services().store()
    }

    async fn connect(&self, on: &ClientListeners, token: &str) -> Result<Wss, Option<u16>> {
        let fingerprint = on.fingerprint().expect("TLS is on");
        wss(on.ws_port(), fingerprint, Some(token))
            .await
            .map_err(|e| refused_status(&e))
    }

    async fn stop(self) {
        self.b.stop().await;
        self.replica.shutdown().await;
        self.a.stop().await;
        self.owner.close().await;
    }
}

/// A workspace guest with a credential; its token.
async fn seed_guest(store: &Store, login: &str) -> (PrincipalId, String) {
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&fixtures::workspace(&ws))
        .await
        .expect("seed the workspace");
    let principal = intent_core::Principal {
        id: PrincipalId::new(),
        identity: None,
        github_user_id: None,
        login: Some(login.into()),
        display_name: Some(login.into()),
        avatar_url: None,
        is_primary: false,
        created_at: intent_core::now_iso(),
        updated_at: intent_core::now_iso(),
    };
    store.upsert_principal(&principal).await.unwrap();
    store
        .add_workspace_member(&ws, &principal.id, intent_core::WorkspaceRole::Collaborator)
        .await
        .unwrap();
    let token = format!("guest-{}", uuid::Uuid::new_v4().simple());
    store
        .insert_principal_credential(&principal.id, &intent_transport::auth::hash_token(&token))
        .await
        .unwrap();
    (principal.id, token)
}

/// A guest holding its whole per-guest cap on A is refused a further
/// connection on B with the `503` one process gives, while another guest
/// still connects to B; once one of its connections on A closes, B admits
/// it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guest_at_its_cap_on_one_process_is_refused_on_another() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("guest-cap-{run}");
    let both = TwoProcesses::start(&pool, &tenant, &run).await;
    let (_guest, token) = seed_guest(both.store(), "guest").await;
    let (_other, other_token) = seed_guest(both.store(), "other").await;

    let mut held = Vec::new();
    for n in 0..PER_GUEST {
        held.push(
            both.connect(&both.a, &token)
                .await
                .unwrap_or_else(|status| panic!("connection {n} on A: {status:?}")),
        );
    }
    let refused = both.connect(&both.b, &token).await;
    assert_eq!(
        refused.err(),
        Some(Some(503)),
        "the guest already holds {PER_GUEST} connections on A"
    );
    let other = both
        .connect(&both.b, &other_token)
        .await
        .expect("another guest still connects to B");

    let mut closing = held.pop().unwrap();
    closing
        .close(None)
        .await
        .expect("close one connection on A");
    drop(closing);
    let admitted = tokio::time::timeout(common::wait(), async {
        loop {
            if let Ok(conn) = both.connect(&both.b, &token).await {
                return conn;
            }
            // timing-guard: poll while A releases the closed connection's seat
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("B admits the guest once a seat on A is free");

    drop((held, other, admitted));
    both.stop().await;
}

/// Twice the per-guest cap of connections race in at once, split across A
/// and B: exactly the cap are admitted, every other one is the `503`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_upgrades_on_two_processes_admit_exactly_the_cap() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("guest-cap-race-{run}");
    let both = Arc::new(TwoProcesses::start(&pool, &tenant, &run).await);
    let (_guest, token) = seed_guest(both.store(), "guest").await;

    let mut racers = Vec::new();
    for n in 0..PER_GUEST * 2 {
        let both = both.clone();
        let token = token.clone();
        racers.push(tokio::spawn(async move {
            let on = if n % 2 == 0 { &both.a } else { &both.b };
            both.connect(on, &token).await
        }));
    }
    let mut held = Vec::new();
    let mut refused = 0;
    for racer in racers {
        match racer.await.unwrap() {
            Ok(conn) => held.push(conn),
            Err(Some(503)) => refused += 1,
            Err(other) => panic!("an upgrade failed otherwise: {other:?}"),
        }
    }
    assert_eq!((held.len(), refused), (PER_GUEST, PER_GUEST));
    drop(held);
    Arc::into_inner(both)
        .expect("no racer holds the processes")
        .stop()
        .await;
}

/// A stopping process gives back its seats with its listeners: once B's
/// listeners stopped, the guest's cap is free on A at once (no wait for
/// the seats to expire).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_process_gives_its_seats_back() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("guest-cap-stop-{run}");
    let both = TwoProcesses::start(&pool, &tenant, &run).await;
    let (guest, token) = seed_guest(both.store(), "guest").await;
    let mut on_b = Vec::new();
    for n in 0..PER_GUEST {
        on_b.push(
            both.connect(&both.b, &token)
                .await
                .unwrap_or_else(|status| panic!("connection {n} on B: {status:?}")),
        );
    }
    assert_eq!(
        both.connect(&both.a, &token).await.err(),
        Some(Some(503)),
        "the guest holds its cap on B"
    );
    let TwoProcesses {
        owner,
        a,
        replica,
        b,
        _dir,
    } = both;
    b.stop().await;
    assert_eq!(
        owner
            .services()
            .store()
            .live_guest_seats(Some(&guest))
            .await
            .unwrap(),
        0,
        "B gave its seats back when it stopped"
    );
    let fingerprint = a.fingerprint().unwrap().to_owned();
    let mut on_a = Vec::new();
    for n in 0..PER_GUEST {
        on_a.push(
            wss(a.ws_port(), &fingerprint, Some(&token))
                .await
                .unwrap_or_else(|e| panic!("connection {n} on A: {e}")),
        );
    }
    drop((on_a, on_b));
    replica.shutdown().await;
    a.stop().await;
    owner.close().await;
}
