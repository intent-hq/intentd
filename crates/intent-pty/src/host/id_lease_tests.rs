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
    assert_eq!((ids.next(), ids.next()), (0, 1));
}

#[test]
fn fresh_data_dir_starts_at_zero() {
    let dir = temp_dir();
    let ids = IdAllocator::default();
    ids.persist_in(dir.path()).unwrap();
    assert_eq!(ids.next(), 0);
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
            let id = ids.next();
            assert!(seen.insert(id), "boot {boot} reused id {id}");
        }
    }
}

#[test]
fn ids_handed_out_before_persisting_are_not_reissued() {
    let dir = temp_dir();
    std::fs::write(dir.path().join(ID_LEASE_FILE), "2").unwrap();
    let ids = IdAllocator::default();
    let early: Vec<u64> = (0..5).map(|_| ids.next()).collect();
    ids.persist_in(dir.path()).unwrap();
    let next = ids.next();
    assert!(!early.contains(&next), "{next} reissued");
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
