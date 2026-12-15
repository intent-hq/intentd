//! Seat lifetimes on a live listener: a seat this process can no longer
//! keep closes its connection before another process may take it, and a
//! closed connection's seat is never renewed again.
//!
//! Needs `INTENT_STORE_TEST_PG_URL`; skipped without it unless
//! `INTENT_STORE_REQUIRE_PG=1`.

use std::time::Duration;

use intent_store::postgres::{self, PgPool, PostgresOptions, TenantId};
use intent_store::{OrchestratorOnly, Store};

use super::*;

/// Short enough to watch several renewal rounds; long enough that a
/// renewal round delayed by a loaded test machine (one third of it) still
/// lands before the seat's database expiry.
const TTL: Duration = Duration::from_secs(3);

fn url() -> Option<String> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    Some(url)
}

/// A store of a fresh tenant on a pool of its own (so the test can cut
/// this "process" off the database), and an admin pool.
async fn process(url: &str) -> (Store, PgPool, PgPool, String) {
    let admin = postgres::connect(url, 2).await.expect("connect");
    postgres::migrate(&admin).await.expect("migrate");
    let own = postgres::connect(url, 2).await.expect("connect");
    let tenant = format!("guest-seats-{}", uuid::Uuid::new_v4().simple());
    let store = Store::open_postgres_as_process(
        own.clone(),
        TenantId::new(&tenant).unwrap(),
        PostgresOptions::default(),
        "listener-test",
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant");
    (store, own, admin, tenant)
}

fn guest_limits() -> GuestConnectionLimits {
    GuestConnectionLimits {
        max_guest_connections: 0,
        max_connections_per_guest: 0,
    }
}

async fn until_lost(seat: &mut SharedSeat) {
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        seat.lost.wait_for(|lost| *lost),
    )
    .await
    .expect("the seat is lost")
    .ok();
}

/// Whether `seat` still counts by the database clock.
async fn live(admin: &PgPool, tenant: &str, seat: &str) -> bool {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM guest_connection \
         WHERE tenant_id = $1 AND seat_id = $2 AND expires_at > clock_timestamp())",
    )
    .bind(tenant)
    .bind(seat)
    .fetch_one(admin)
    .await
    .unwrap()
}

/// A process that is still running but cannot reach the database (its
/// renewals fail) closes the connection while the seat still counts, so no
/// other process can admit the guest again while it is open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seat_that_cannot_be_renewed_closes_before_it_expires() {
    let Some(url) = url() else { return };
    let (store, own, admin, tenant) = process(&url).await;
    let seats = StoreGuestSeats::start(store, TTL);
    let guest = PrincipalId::new();
    let mut seat = seats.admit(&guest, guest_limits()).await.unwrap().unwrap();
    own.close().await;
    until_lost(&mut seat).await;
    assert!(
        live(&admin, &tenant, &seat.id).await,
        "closed while its seat still counted: no other process could take it yet"
    );
    assert!(seats.held().is_empty());
}

/// A seat that another process swept (it expired: this process stalled
/// past the TTL) is lost at the next renewal round.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seat_gone_from_the_store_closes_its_connection() {
    let Some(url) = url() else { return };
    let (store, _own, admin, tenant) = process(&url).await;
    let seats = StoreGuestSeats::start(store, TTL);
    let guest = PrincipalId::new();
    let mut seat = seats.admit(&guest, guest_limits()).await.unwrap().unwrap();
    let mut kept = seats.admit(&guest, guest_limits()).await.unwrap().unwrap();
    sqlx::query("DELETE FROM guest_connection WHERE tenant_id = $1 AND seat_id = $2")
        .bind(&tenant)
        .bind(&seat.id)
        .execute(&admin)
        .await
        .unwrap();
    until_lost(&mut seat).await;
    assert!(!*kept.lost.borrow_and_update(), "the other seat stays");
    assert!(live(&admin, &tenant, &kept.id).await);
}

/// A closed connection whose delete never reached the store (a transient
/// failure) is not renewed by the listener's later rounds: its seat
/// expires, while an open connection's seat is renewed past the TTL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_released_seat_whose_delete_failed_still_expires() {
    let Some(url) = url() else { return };
    let (store, _own, admin, tenant) = process(&url).await;
    let seats = StoreGuestSeats::start(store, TTL);
    let guest = PrincipalId::new();
    let mut open = seats.admit(&guest, guest_limits()).await.unwrap().unwrap();
    let closed = seats.admit(&guest, guest_limits()).await.unwrap().unwrap();
    // `release` without its delete: what a failed delete leaves behind.
    seats.held().remove(&closed.id);
    // Several renewal rounds and more than one TTL.
    // timing-guard: wall-clock wait spanning the TTL; asserted on the database clock
    tokio::time::sleep(TTL * 2).await;
    assert!(
        !live(&admin, &tenant, &closed.id).await,
        "the released seat expired"
    );
    assert!(
        live(&admin, &tenant, &open.id).await,
        "the open seat was renewed"
    );
    assert!(!*open.lost.borrow_and_update());
    seats.stop().await;
    assert!(
        *open.lost.borrow(),
        "stopping closes what still holds a seat"
    );
    assert!(
        !live(&admin, &tenant, &open.id).await,
        "and gives the seats back"
    );
}

/// A renewal that hangs on the database (here: waiting on the tenant's
/// writer lock, which another session holds past the seat's expiry) does
/// not keep the connection open: the deadline timer closes it while the
/// seat still counts. Whatever the stuck renewal does once it gets through
/// (renew the seat, which the listener then gives back, or find it
/// expired), the seat stops counting.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renewal_stuck_past_the_expiry_still_closes_in_time() {
    let Some(url) = url() else { return };
    let (store, _own, admin, tenant) = process(&url).await;
    let seats = StoreGuestSeats::start(store, TTL);
    let guest = PrincipalId::new();
    let mut seat = seats.admit(&guest, guest_limits()).await.unwrap().unwrap();

    let mut blocker = admin.begin().await.unwrap();
    let long = Duration::from_secs(60);
    let limits = postgres::WriterLimits {
        wait_budget: long,
        lock_attempt: long,
        statement_timeout: long,
        idle_in_transaction_timeout: long,
    };
    postgres::lock_tenant_writer(&mut blocker, &tenant, long, &limits)
        .await
        .expect("hold the tenant's writer lock");
    until_lost(&mut seat).await;
    assert!(
        live(&admin, &tenant, &seat.id).await,
        "closed while its seat still counted, with the renewal still waiting"
    );
    blocker.rollback().await.unwrap();

    let gone = intentd_test_support::test_timeout(Duration::from_secs(20));
    tokio::time::timeout(gone, async {
        loop {
            let rows: i64 =
                sqlx::query_scalar("SELECT count(*) FROM guest_connection WHERE tenant_id = $1")
                    .bind(&tenant)
                    .fetch_one(&admin)
                    .await
                    .unwrap();
            if rows == 0 {
                return;
            }
            // timing-guard: poll until the late renewal's seat stops counting
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the closed connection's seat stops counting");
}
