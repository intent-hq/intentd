//! Guest connection seats shared by every process of a tenant
//! (`guest_connection`): admission under both caps is atomic across
//! processes, a holder that stops renewing frees its seats once they expire
//! by the database clock, and a holder's release gives back only its own.

use std::sync::Arc;
use std::time::Duration;

use intent_core::PrincipalId;
use intent_store::{GuestSeatCaps, Store};

use crate::harness::{open_as_process, trapped_db, TestDb};

const LONG: Duration = Duration::from_secs(600);

fn caps(per_guest: u32, total: u32) -> GuestSeatCaps {
    GuestSeatCaps { per_guest, total }
}

/// Push every seat of `holder` `by` into the past on the database clock,
/// as if that much database time had passed without a renewal. The test
/// process's clock plays no part.
async fn age_seats(db: &TestDb, tenant: &str, holder: &str, by: Duration) {
    sqlx::query(
        "UPDATE guest_connection \
         SET expires_at = clock_timestamp() - $3::bigint * interval '1 millisecond' \
         WHERE tenant_id = $1 AND holder = $2",
    )
    .bind(tenant)
    .bind(holder)
    .bind(i64::try_from(by.as_millis()).unwrap())
    .execute(&db.admin)
    .await
    .expect("age the seats");
}

async fn admit(
    store: &Store,
    holder: &str,
    guest: &PrincipalId,
    caps: GuestSeatCaps,
) -> Option<String> {
    store
        .admit_guest_seat(holder, guest, caps, LONG)
        .await
        .expect("admit")
}

/// Two processes (two stores, two holders) admit one guest 10 times each,
/// all at once, under a per-guest cap of 4: exactly 4 seats are taken.
/// The same race under a tenant cap of 5 with 20 distinct guests takes
/// exactly 5.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_admission_on_two_processes_never_passes_the_cap() {
    let Some(db) = trapped_db().await else { return };
    let tenant = "guest-seat-race";
    let a = Arc::new(open_as_process(&db, tenant, "process-a").await);
    let b = Arc::new(open_as_process(&db, tenant, "process-b").await);

    let guest = PrincipalId::new();
    let mut racers = Vec::new();
    for n in 0..20 {
        let (store, holder) = if n % 2 == 0 {
            (a.clone(), "a")
        } else {
            (b.clone(), "b")
        };
        let guest = guest.clone();
        racers.push(tokio::spawn(async move {
            admit(&store, holder, &guest, caps(4, 0)).await.is_some()
        }));
    }
    let mut admitted = 0;
    for racer in racers {
        admitted += usize::from(racer.await.unwrap());
    }
    assert_eq!(admitted, 4, "one guest's racing admissions");
    assert_eq!(a.live_guest_seats(Some(&guest)).await.unwrap(), 4);

    let mut racers = Vec::new();
    for n in 0..20 {
        let store = if n % 2 == 0 { a.clone() } else { b.clone() };
        racers.push(tokio::spawn(async move {
            admit(&store, "c", &PrincipalId::new(), caps(0, 9))
                .await
                .is_some()
        }));
    }
    let mut admitted = 0;
    for racer in racers {
        admitted += usize::from(racer.await.unwrap());
    }
    assert_eq!(admitted, 5, "the tenant cap counts the first guest's 4");
    assert_eq!(b.live_guest_seats(None).await.unwrap(), 9);
}

/// Process A holds a guest's whole cap and crashes (stops renewing, never
/// releases). B is refused until A's seats expire on the database clock,
/// then admitted, and the expired rows are swept by that admission.
/// A holder that keeps renewing keeps its seats past the first expiry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crashed_holders_seats_free_up_once_they_expire() {
    let Some(db) = trapped_db().await else { return };
    let tenant = "guest-seat-crash";
    let a = open_as_process(&db, tenant, "process-a").await;
    let b = open_as_process(&db, tenant, "process-b").await;
    let guest = PrincipalId::new();
    for _ in 0..2 {
        admit(&a, "a", &guest, caps(2, 0)).await.expect("A's seat");
    }
    assert!(admit(&b, "b", &guest, caps(2, 0)).await.is_none());

    // Their expiry passes on the database clock (no wait in this process).
    age_seats(&db, tenant, "a", Duration::from_millis(1)).await;
    let seat = admit(&b, "b", &guest, caps(2, 0))
        .await
        .expect("A's expired seats no longer count");
    let rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM guest_connection WHERE tenant_id = $1")
            .bind(tenant)
            .fetch_one(&db.admin)
            .await
            .unwrap();
    assert_eq!(rows, 1, "the admission swept A's expired rows");

    // A renewal pushes B's live seat out; an expired (swept) seat stays
    // gone, and a seat is renewed only by its own holder.
    assert_eq!(
        b.renew_guest_seats("b", std::slice::from_ref(&seat), LONG)
            .await
            .unwrap(),
        vec![seat.clone()]
    );
    assert!(a
        .renew_guest_seats("a", std::slice::from_ref(&seat), LONG)
        .await
        .unwrap()
        .is_empty());
    assert!(b.release_guest_seat("b", &seat).await.unwrap());
    assert!(
        !b.release_guest_seat("b", &seat).await.unwrap(),
        "released once"
    );
}

/// Expiry is the database clock alone. A seat admitted with a short TTL
/// counts until the database says it passed, and a renewal measured on the
/// database clock keeps it: two processes whose own clocks disagree read
/// the same seats.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expiry_follows_the_database_clock() {
    let Some(db) = trapped_db().await else { return };
    let tenant = "guest-seat-clock";
    let a = open_as_process(&db, tenant, "process-a").await;
    let guest = PrincipalId::new();
    a.admit_guest_seat("a", &guest, caps(1, 0), Duration::from_millis(400))
        .await
        .unwrap()
        .expect("a seat");
    let (live, expires_in_ms): (bool, f64) = sqlx::query_as(
        "SELECT expires_at > clock_timestamp(), \
         (extract(epoch FROM expires_at - clock_timestamp()) * 1000)::float8 \
         FROM guest_connection WHERE tenant_id = $1",
    )
    .bind(tenant)
    .fetch_one(&db.admin)
    .await
    .unwrap();
    assert!(live);
    assert!(
        expires_in_ms <= 400.0,
        "set from the database clock: {expires_in_ms} ms"
    );
    // Wait on the database itself until the seat passed.
    sqlx::query("SELECT pg_sleep(0.5)")
        .execute(&db.admin)
        .await
        .unwrap();
    assert_eq!(a.live_guest_seats(Some(&guest)).await.unwrap(), 0);
    assert!(admit(&a, "a", &guest, caps(1, 0)).await.is_some());
}

/// A listener's release gives back its own seats only: another holder's
/// (another process's) stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn releasing_a_holder_keeps_other_holders_seats() {
    let Some(db) = trapped_db().await else { return };
    let tenant = "guest-seat-release";
    let a = open_as_process(&db, tenant, "process-a").await;
    let b = open_as_process(&db, tenant, "process-b").await;
    let guest = PrincipalId::new();
    for _ in 0..3 {
        admit(&a, "a", &guest, caps(0, 0)).await.unwrap();
    }
    let theirs = admit(&b, "b", &guest, caps(0, 0)).await.unwrap();
    assert_eq!(a.release_guest_seats("a").await.unwrap(), 3);
    assert!(
        !a.release_guest_seat("a", &theirs).await.unwrap(),
        "not A's seat"
    );
    assert_eq!(a.live_guest_seats(None).await.unwrap(), 1);
    assert_eq!(b.release_guest_seats("b").await.unwrap(), 1);
}

/// Seats are per tenant: one tenant's guests never count against another's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seats_are_per_tenant() {
    let Some(db) = trapped_db().await else { return };
    let one = open_as_process(&db, "guest-seat-one", "process-a").await;
    let two = open_as_process(&db, "guest-seat-two", "process-a").await;
    let guest = PrincipalId::new();
    admit(&one, "a", &guest, caps(1, 1))
        .await
        .expect("tenant one");
    admit(&two, "a", &guest, caps(1, 1))
        .await
        .expect("tenant two");
    assert_eq!(one.release_guest_seats("a").await.unwrap(), 1);
    assert_eq!(two.live_guest_seats(None).await.unwrap(), 1);
}

/// A renewal names its seats: one left out (its connection closed, its
/// release lost) is not renewed and expires, while the listed one stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_renews_only_the_listed_seats() {
    let Some(db) = trapped_db().await else { return };
    let tenant = "guest-seat-listed";
    let a = open_as_process(&db, tenant, "process-a").await;
    let guest = PrincipalId::new();
    let open = admit(&a, "a", &guest, caps(0, 0)).await.unwrap();
    let closed = admit(&a, "a", &guest, caps(0, 0)).await.unwrap();
    age_seats(&db, tenant, "a", Duration::ZERO).await;
    sqlx::query(
        "UPDATE guest_connection SET expires_at = clock_timestamp() + interval '1 hour' \
         WHERE tenant_id = $1",
    )
    .bind(tenant)
    .execute(&db.admin)
    .await
    .unwrap();
    assert_eq!(
        a.renew_guest_seats("a", std::slice::from_ref(&open), Duration::from_millis(1))
            .await
            .unwrap(),
        vec![open.clone()]
    );
    let left: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM guest_connection \
         WHERE tenant_id = $1 AND seat_id = $2 AND expires_at > clock_timestamp() + interval '30 minutes'",
    )
    .bind(tenant)
    .bind(&closed)
    .fetch_one(&db.admin)
    .await
    .unwrap();
    assert_eq!(left, 1, "the unlisted seat kept its own expiry, untouched");
}
