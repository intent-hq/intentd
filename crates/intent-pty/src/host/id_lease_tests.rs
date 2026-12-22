use std::collections::HashSet;

use super::id_lease::{IdAllocator, ID_LEASE_BLOCK, ID_LEASE_FILE};
use crate::{PtyHost, SpawnSpec};

fn temp_dir() -> tempfile::TempDir {
    let dir = tempfile::Builder::new()
        .prefix("pty-id-lease-")
        .tempdir()
        .unwrap();
    intentd_test_support::record_test_tempdir(dir.path());
    dir
}

#[test]
fn unpersisted_allocator_starts_at_zero() {
    let ids = IdAllocator::default();
    assert_eq!((ids.next().unwrap(), ids.next().unwrap()), (0, 1));
}

#[test]
fn fresh_data_dir_starts_at_zero() {
    let dir = temp_dir();
    let ids = IdAllocator::default();
    ids.persist_in(dir.path()).unwrap();
    assert_eq!(ids.next().unwrap(), 0);
}

#[test]
fn restart_on_the_same_data_dir_never_reuses_an_id() {
    let dir = temp_dir();
    let mut seen = HashSet::new();
    for boot in 0..3 {
        let ids = IdAllocator::default();
        ids.persist_in(dir.path()).unwrap();
        // The second boot spawns past its first lease block.
        let count = if boot == 1 { ID_LEASE_BLOCK * 2 + 3 } else { 5 };
        for _ in 0..count {
            let id = ids.next().unwrap();
            assert!(seen.insert(id), "boot {boot} reused id {id}");
        }
    }
}

#[test]
fn ids_handed_out_before_persisting_are_not_reissued() {
    let dir = temp_dir();
    std::fs::write(dir.path().join(ID_LEASE_FILE), "2").unwrap();
    let ids = IdAllocator::default();
    let early: Vec<u64> = (0..5).map(|_| ids.next().unwrap()).collect();
    ids.persist_in(dir.path()).unwrap();
    let next = ids.next().unwrap();
    assert!(!early.contains(&next), "{next} reissued");
}

#[test]
fn an_id_past_an_unsaved_floor_is_refused_then_retried() {
    let dir = temp_dir();
    let data = dir.path().join("data");
    std::fs::create_dir(&data).unwrap();
    let ids = IdAllocator::default();
    ids.persist_in(&data).unwrap();
    for _ in 0..ID_LEASE_BLOCK {
        ids.next().unwrap();
    }
    std::fs::remove_dir_all(&data).unwrap();
    assert!(
        ids.next().is_err(),
        "handed out an id the floor does not cover"
    );

    std::fs::create_dir(&data).unwrap();
    let id = ids.next().unwrap();
    assert_eq!(id, ID_LEASE_BLOCK);
    let saved: u64 = std::fs::read_to_string(data.join(ID_LEASE_FILE))
        .unwrap()
        .parse()
        .unwrap();
    assert!(saved > id, "floor {saved} does not cover {id}");
}

#[test]
fn unreadable_floor_is_an_error_and_never_lowered() {
    let dir = temp_dir();
    let path = dir.path().join(ID_LEASE_FILE);
    std::fs::write(&path, "not a number").unwrap();
    let ids = IdAllocator::default();
    assert!(ids.persist_in(dir.path()).is_err());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "not a number");
}

#[tokio::test]
async fn restarted_host_mints_a_new_terminal_id() {
    let dir = temp_dir();
    let first = PtyHost::new();
    first.persist_ids_in(dir.path()).unwrap();
    let old = first.spawn(SpawnSpec::new("s", "cat")).unwrap();
    first.kill_all().await;

    let second = PtyHost::new();
    second.persist_ids_in(dir.path()).unwrap();
    let new = second.spawn(SpawnSpec::new("s", "cat")).unwrap();
    assert_ne!(old, new);
    second.kill_all().await;
}

#[test]
fn a_floor_near_the_limit_is_refused_and_never_wrapped() {
    let dir = temp_dir();
    let path = dir.path().join(ID_LEASE_FILE);
    let near = (u64::MAX - 1).to_string();
    std::fs::write(&path, &near).unwrap();
    let ids = IdAllocator::default();
    assert!(ids.persist_in(dir.path()).is_err());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), near);
}

#[test]
fn a_leased_range_is_used_then_refused() {
    let ids = IdAllocator::default();
    ids.lease_range(100, 103).unwrap();
    let got: Vec<u64> = (0..3).map(|_| ids.next().unwrap()).collect();
    assert_eq!(got, [100, 101, 102]);
    assert!(
        ids.next().is_err(),
        "handed out an id past the leased range"
    );
}

#[test]
fn a_leased_range_never_goes_back_or_reissues_an_id() {
    let ids = IdAllocator::default();
    assert!(ids.lease_range(5, 5).is_err(), "accepted an empty range");
    assert!(ids.lease_range(9, 3).is_err(), "accepted an inverted range");
    assert_eq!(
        ids.next().unwrap(),
        0,
        "a refused range changed the allocator"
    );
    ids.lease_range(0, 10).unwrap();
    assert_eq!(ids.next().unwrap(), 1, "the range reissued an id");
    assert!(
        ids.lease_range(0, 2).is_err(),
        "accepted a range already used up"
    );
    ids.lease_range(u64::MAX - 1, u64::MAX).unwrap();
    assert_eq!(ids.next().unwrap(), u64::MAX - 1);
    assert!(ids.next().is_err());
}
