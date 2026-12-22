//! Settings and daemon id on both backends.

use crate::harness::parity_test;

// Leaves its rows behind and keeps a decoy-only row: on the subject run a
// read without its tenant filter sees the decoy's values, and a write
// without it changes the decoy's rows (the harness compares them).
parity_test!(settings_round_trip, |store, tenant| {
    assert_eq!(store.get_setting("userRules").await.unwrap(), None);
    store.set_setting("userRules", "\"a\"").await.unwrap();
    store
        .set_setting("userRules", &format!("\"{tenant}\""))
        .await
        .unwrap();
    assert_eq!(
        store.get_setting("userRules").await.unwrap(),
        Some(format!("\"{tenant}\""))
    );
    if tenant == "decoy" {
        store.set_setting("decoyOnly", "1").await.unwrap();
    } else {
        assert!(!store.delete_setting("decoyOnly").await.unwrap());
    }
    store.set_setting("other", "1").await.unwrap();
    assert!(store.delete_setting("other").await.unwrap());
});

// Each tenant keeps its own first value: the decoy's insert never blocks
// the subject's, and a second insert never replaces the first.
parity_test!(set_setting_if_absent_keeps_first_writer, |store, tenant| {
    let first = format!("\"{tenant}\"");
    assert!(store
        .set_setting_if_absent("usageStats.activityTrackedSince", &first)
        .await
        .unwrap());
    assert!(!store
        .set_setting_if_absent("usageStats.activityTrackedSince", "\"later\"")
        .await
        .unwrap());
    assert_eq!(
        store
            .get_setting("usageStats.activityTrackedSince")
            .await
            .unwrap(),
        Some(first)
    );
});

parity_test!(daemon_id_is_minted_once, |store| {
    let id = store.daemon_id().await.unwrap();
    assert!(!id.is_empty());
    assert_eq!(store.daemon_id().await.unwrap(), id);
});

parity_test!(agent_creation_preferences_default_to_empty, |store| {
    let ws = intent_core::WorkspaceId("ws-1".into());
    assert_eq!(
        store.get_agent_creation_preferences(&ws).await.unwrap(),
        serde_json::json!({})
    );
});

// Each reservation continues past the last, per tenant: a tenant that
// restarts on another server instance never gets back a block it already
// had. The decoy reserves first, so a missing tenant filter would hand the
// subject the decoy's counter.
parity_test!(
    reserve_setting_counter_never_repeats_a_block,
    |store, tenant| {
        if tenant == "decoy" {
            assert_eq!(
                store
                    .reserve_setting_counter("pty.idFloor", 7)
                    .await
                    .unwrap(),
                7
            );
            return;
        }
        assert_eq!(
            store
                .reserve_setting_counter("pty.idFloor", 100)
                .await
                .unwrap(),
            100
        );
        assert_eq!(
            store
                .reserve_setting_counter("pty.idFloor", 100)
                .await
                .unwrap(),
            200
        );
    }
);

// A value that is not a counter, or one the count would overflow, is an
// error and is left untouched. A negative value is not a counter: adding to
// it would hand out a range starting below ids already given out.
parity_test!(reserve_setting_counter_refuses_a_corrupt_value, |store| {
    let max = i64::MAX.to_string();
    for corrupt in ["\"text\"", "-5", "-200", "1.5", max.as_str()] {
        store.set_setting("pty.idFloor", corrupt).await.unwrap();
        assert!(
            store
                .reserve_setting_counter("pty.idFloor", 100)
                .await
                .is_err(),
            "{corrupt}"
        );
        assert_eq!(
            store.get_setting("pty.idFloor").await.unwrap().as_deref(),
            Some(corrupt)
        );
    }
    assert!(store
        .reserve_setting_counter("pty.idFloor", 0)
        .await
        .is_err());
});
