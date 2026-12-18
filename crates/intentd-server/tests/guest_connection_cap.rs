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
use futures_util::{SinkExt, StreamExt};
use intent_core::{with_caller, Caller, WorkspaceApi};
use intent_core::{PrincipalId, WorkspaceId};
use intent_services::test_support::fixtures;
use intent_services::Services;
use intent_store::postgres::{self, PgPool, SecretKeyring};
use intent_store::{OrchestratorOnly, Store};
use intentd_server::listen::{ClientListeners, ListenConfig};
use intentd_server::serve::{
    serve_replica_with, serve_tenant, ReplicaTiming, ServedReplica, ServedTenant,
};
use serde_json::json;
use tokio_tungstenite::tungstenite::Message;

/// `DEFAULT_SHARING_MAX_CONNECTIONS_PER_GUEST`: the cap a tenant serves
/// while its settings leave `sharing.maxConnectionsPerGuest` unset.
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

/// Write `sharing.maxConnectionsPerGuest` through `settings.update` on
/// `services`, as a client of that process would.
async fn set_per_guest(services: &Services, cap: u32) {
    with_caller(
        Caller::Daemon,
        services
            .settings_update(json!([{ "path": "sharing.maxConnectionsPerGuest", "value": cap }])),
    )
    .await
    .unwrap_or_else(|error| panic!("set sharing.maxConnectionsPerGuest = {cap}: {error}"));
}

/// `services`' effective `sharing.maxConnectionsPerGuest`.
fn per_guest(services: &Services) -> u32 {
    services
        .settings_registry()
        .expect("a tenant has a settings registry")
        .snapshot()
        .effective
        .sharing
        .max_connections_per_guest
}

/// Connect to `on` until it admits the guest: a settings change reaches the
/// listeners through each process's settings follower (one poll interval).
async fn connect_once_admitted(both: &TwoProcesses, on: &ClientListeners, token: &str) -> Wss {
    tokio::time::timeout(common::wait(), async {
        loop {
            match both.connect(on, token).await {
                Ok(conn) => return conn,
                Err(Some(503)) => {}
                Err(other) => panic!("the upgrade failed otherwise: {other:?}"),
            }
            // timing-guard: poll while the process's listeners adopt the raised cap
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the raised cap admits the guest without a restart")
}

/// The connection still answers: a ping gets its pong.
async fn still_open(conn: &mut Wss) {
    conn.send(Message::Ping(b"alive".to_vec().into()))
        .await
        .expect("send a ping on a held connection");
    loop {
        let next = tokio::time::timeout(common::wait(), conn.next())
            .await
            .expect("a held connection answers its ping");
        match next {
            Some(Ok(Message::Pong(payload))) if payload.as_ref() == b"alive" => return,
            Some(Ok(Message::Close(_)) | Err(_)) | None => {
                panic!("a lowered cap closed a held connection: {next:?}")
            }
            Some(Ok(_)) => {}
        }
    }
}

/// The caps follow the tenant's settings on every process, as `intentd`'s
/// follow its own: `sharing.maxConnectionsPerGuest = 2` written on A
/// refuses the guest's third connection on B; raising it admits more on A
/// and on B without a restart; lowering it below what the guest holds
/// keeps the open connections and refuses the next one; an out-of-range
/// value is refused and leaves the cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_per_guest_cap_follows_the_tenants_settings_on_every_process() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("guest-cap-settings-{run}");
    let both = TwoProcesses::start(&pool, &tenant, &run).await;
    let (guest, token) = seed_guest(both.store(), "guest").await;
    let a_services = both.owner.services().clone();
    let b_services = both.replica.services().clone();

    set_per_guest(&a_services, 2).await;
    common::until("B to adopt maxConnectionsPerGuest = 2", || {
        per_guest(&b_services) == 2
    })
    .await;
    let mut held = vec![
        both.connect(&both.a, &token)
            .await
            .expect("first connection on A"),
        both.connect(&both.b, &token)
            .await
            .expect("second connection on B"),
    ];
    assert_eq!(
        both.connect(&both.b, &token).await.err(),
        Some(Some(503)),
        "the tenant's maxConnectionsPerGuest = 2, not the default {PER_GUEST}"
    );

    set_per_guest(&a_services, 4).await;
    held.push(connect_once_admitted(&both, &both.a, &token).await);
    held.push(connect_once_admitted(&both, &both.b, &token).await);
    assert_eq!(
        both.connect(&both.a, &token).await.err(),
        Some(Some(503)),
        "the raised cap of 4 is spent"
    );

    set_per_guest(&a_services, 1).await;
    common::until("B to adopt maxConnectionsPerGuest = 1", || {
        per_guest(&b_services) == 1
    })
    .await;
    assert_eq!(
        both.connect(&both.b, &token).await.err(),
        Some(Some(503)),
        "a lowered cap refuses new connections"
    );
    for conn in &mut held {
        still_open(conn).await;
    }
    // Out of range, as on the desktop: refused, and the cap stays.
    let invalid = with_caller(
        Caller::Daemon,
        a_services
            .settings_update(json!([{ "path": "sharing.maxConnectionsPerGuest", "value": 1001 }])),
    )
    .await;
    assert!(
        invalid.is_err(),
        "maxConnectionsPerGuest = 1001 is refused: {invalid:?}"
    );
    assert_eq!(per_guest(&a_services), 1, "a refused value leaves the cap");
    assert_eq!(
        both.connect(&both.a, &token).await.err(),
        Some(Some(503)),
        "the cap stays at 1 after a refused value"
    );
    assert_eq!(
        both.store().live_guest_seats(Some(&guest)).await.unwrap(),
        4,
        "a lowered cap keeps every open connection's seat"
    );

    drop(held);
    both.stop().await;
}

/// Holders of `services`' settings registry besides the tenant itself:
/// `Services` clones share one handle, so a listener's guest cap follower
/// is the only lasting extra one. Others hold it briefly, e.g. the
/// tenant's settings follower for each poll (at startup and every two
/// seconds), so one read can count a holder that is about to let go.
fn registry_holders(services: &Services) -> usize {
    Arc::strong_count(&services.settings_registry().expect("a tenant has settings")) - 1
}

/// How long [`lasting_holders`] watches, and the fewest reads it takes:
/// a test process frozen mid-window still reads it for a while after.
const QUIET: Duration = Duration::from_millis(500);
const QUIET_READS: u32 = 50;

/// [`registry_holders`] without the brief ones: a brief holder only adds
/// to the count, so the fewest seen while watching for [`QUIET`] is the
/// lasting count. It is one too high only if one brief hold spans the
/// whole window: a settings poll holds it for one store read, a few ms.
async fn lasting_holders(services: &Services) -> usize {
    let started = tokio::time::Instant::now();
    let mut fewest = registry_holders(services);
    let mut reads = 1;
    while started.elapsed() < QUIET || reads < QUIET_READS {
        // timing-guard: spacing of the reads across the quiet window
        tokio::time::sleep(Duration::from_millis(5)).await;
        fewest = fewest.min(registry_holders(services));
        reads += 1;
    }
    fewest
}

/// A listener start that fails (its local socket cannot bind) or is
/// cancelled partway leaves no guest cap follower holding the tenant's
/// settings registry; a started one holds it until its listeners stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_or_cancelled_listener_start_leaves_no_guest_cap_follower() {
    let Some(pool) = pool().await else { return };
    common::request_writes_from_env();
    let run = run_id();
    let dir = tempfile::tempdir().unwrap();
    let owner = serve_tenant(
        pool.clone(),
        &format!("guest-cap-follower-{run}"),
        &dir.path().join("a"),
        &format!("orch-a-{run}"),
        lease_timing::lease_timing(),
        keyring(),
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("A serves the tenant");
    let services = owner.services().clone();
    // A single read taken during a settings poll was one too high, so the
    // running listener's follower then looked like no follower at all.
    let baseline = lasting_holders(&services).await;

    let mut unbindable = config(dir.path(), "unbindable");
    unbindable.socket_path = dir.path().join(format!("{}.sock", "s".repeat(200)));
    assert!(
        owner.listen(&unbindable).await.is_err(),
        "a socket path past the platform limit cannot bind"
    );
    common::until("the failed start's follower to end", || {
        registry_holders(&services) == baseline
    })
    .await;

    let cancelled = config(dir.path(), "cancelled");
    // Boxed, so dropping it drops the start itself (a pinned local would
    // only drop the reference).
    let mut listen = Box::pin(owner.listen(&cancelled));
    tokio::time::timeout(common::wait(), async {
        loop {
            while registry_holders(&services) == baseline {
                assert!(
                    futures_util::FutureExt::now_or_never(listen.as_mut()).is_none(),
                    "the start was to be cancelled before it finished"
                );
                tokio::task::yield_now().await;
            }
            // The start is not polled meanwhile, so a follower it made
            // stays; a brief holder's hold goes.
            if lasting_holders(&services).await > baseline {
                break;
            }
        }
    })
    .await
    .expect("the start reaches its guest cap follower");
    drop(listen);
    common::until("the cancelled start's follower to end", || {
        registry_holders(&services) == baseline
    })
    .await;

    let listeners = owner
        .listen(&config(dir.path(), "a"))
        .await
        .expect("A listens");
    assert_eq!(
        lasting_holders(&services).await,
        baseline + 1,
        "the running listener's follower"
    );
    listeners.stop().await;
    common::until("the stopped listener's follower to end", || {
        registry_holders(&services) == baseline
    })
    .await;
    owner.close().await;
}
