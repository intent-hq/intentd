//! Settings adoption on a replica (stage D): the replica adopts another
//! process's settings write but runs none of the owner-only hooks.

use serde_json::json;
use tokio::sync::watch;

use super::TempDb;
use crate::replica::ReplicaState;
use crate::Services;

/// An `identity.provider` change adopted on a replica starts no identity
/// re-key (the lease holder runs it; two would race), while the owner does.
#[intent_test_macros::daemon_test]
async fn a_replica_adopting_identity_provider_starts_no_rekey() {
    let tmp = TempDb::new();
    let store = intent_store::Store::open(&tmp.path).await.unwrap();
    let applied = [json!({ "path": "identity.provider", "value": "github" })];

    let (_holder, watching) = watch::channel(Some("owner".to_owned()));
    let replica = Services::new_isolated(store.clone()).with_replica(ReplicaState::new(watching));
    replica.on_settings_applied(&applied);
    assert_eq!(replica.identity_rekeys_started(), 0);

    let owner = Services::new_isolated(store);
    owner.on_settings_applied(&applied);
    assert_eq!(owner.identity_rekeys_started(), 1);
}
