//! Intent apps library and per-app storage on both backends.
//!
//! Decoy rule: the decoy writes the same app ids with its own records and
//! values, so a missing tenant filter would show the decoy's data or count
//! its bytes against the subject's quota.

use intent_store::AppStorageWrite;

use crate::harness::parity_test;

parity_test!(app_records_and_storage_round_trip, |store, tenant| {
    let rec = |id: &str| format!("{{\"id\":\"{id}\",\"tenant\":\"{tenant}\"}}");
    assert_eq!(store.get_app_record("a").await.unwrap(), None);
    for id in ["b", "B", "a"] {
        store.put_app_record(id, &rec(id), "t0").await.unwrap();
    }
    assert_eq!(
        store.list_app_records().await.unwrap(),
        [rec("B"), rec("a"), rec("b")]
    );
    assert_eq!(store.get_app_record("a").await.unwrap(), Some(rec("a")));

    assert_eq!(
        store
            .app_storage_set("a", "k1", "1", 3, 6, &|_| true)
            .await
            .unwrap(),
        AppStorageWrite::Written { used_bytes: 3 }
    );
    assert_eq!(
        store
            .app_storage_set("a", "k2", "22", 4, 6, &|_| true)
            .await
            .unwrap(),
        AppStorageWrite::OverQuota { used_bytes: 3 }
    );
    assert_eq!(
        store
            .app_storage_set("a", "k1", "333", 6, 6, &|_| true)
            .await
            .unwrap(),
        AppStorageWrite::Written { used_bytes: 6 }
    );
    for key in ["p_", "pB", "pb", "q"] {
        store
            .app_storage_set("b", key, "0", 1, 100, &|_| true)
            .await
            .unwrap();
    }
    assert_eq!(
        store.app_storage_list("b", "p", None, 2).await.unwrap(),
        ["pB", "p_"]
    );
    assert_eq!(
        store
            .app_storage_list("b", "p", Some("p_"), 2)
            .await
            .unwrap(),
        ["pb"]
    );
    assert_eq!(
        store.app_storage_get("a", "k1").await.unwrap().as_deref(),
        Some("333")
    );
    assert_eq!(
        store.app_storage_delete("b", "q", &|_| true).await.unwrap(),
        Some(true)
    );
    assert_eq!(
        store.app_storage_delete("b", "q", &|_| true).await.unwrap(),
        Some(false)
    );

    assert!(store.delete_app("a").await.unwrap());
    assert_eq!(store.app_storage_get("a", "k1").await.unwrap(), None);
    assert!(!store.delete_app("a").await.unwrap());
    if tenant != "decoy" {
        store.delete_app("b").await.unwrap();
        store.delete_app("B").await.unwrap();
        assert!(store.list_app_records().await.unwrap().is_empty());
    }
});

parity_test!(
    app_audit_rows_are_newest_first_pruned_and_per_tenant,
    |store, tenant| {
        store.put_app_record("a", "{}", "t0").await.unwrap();
        for (i, at) in ["2026-01-01", "2026-02-01", "2026-03-01", "2026-03-02"]
            .iter()
            .enumerate()
        {
            let entry = format!("{tenant}-{i}");
            store
                .app_audit_append("a", &format!("aud_{i}"), at, &entry, "2026-01-15", 2)
                .await
                .unwrap();
        }
        // Row 0 is older than keep_from; row 1 is past the newest 2.
        let rows = store.app_audit_list("a", None, 10).await.unwrap();
        assert_eq!(
            rows,
            [
                ("aud_3".to_owned(), format!("{tenant}-3")),
                ("aud_2".to_owned(), format!("{tenant}-2")),
            ]
        );
        assert_eq!(
            store.app_audit_list("a", Some("aud_3"), 10).await.unwrap(),
            [("aud_2".to_owned(), format!("{tenant}-2"))]
        );
        if tenant != "decoy" {
            assert!(store.delete_app("a").await.unwrap());
            assert!(store
                .app_audit_list("a", None, 10)
                .await
                .unwrap()
                .is_empty());
        }
    }
);

parity_test!(app_secret_index_is_per_tenant, |store, tenant| {
    store.put_app_record("a", "{}", "t0").await.unwrap();
    store.app_secret_index_put("a", "T").await.unwrap();
    store.app_secret_index_put("a", "T").await.unwrap();
    store.app_secret_index_put("a", tenant).await.unwrap();
    let mut want = vec![
        ("a".to_owned(), "T".to_owned()),
        ("a".to_owned(), tenant.to_owned()),
    ];
    want.sort();
    assert_eq!(store.app_secret_index_list().await.unwrap(), want);
    assert_eq!(
        store.app_secret_index_delete("a", Some("T")).await.unwrap(),
        1
    );
    if tenant != "decoy" {
        assert!(store.delete_app("a").await.unwrap());
        assert!(store.app_secret_index_list().await.unwrap().is_empty());
    }
});

parity_test!(
    app_secret_pending_delete_markers_are_per_tenant,
    |store, tenant| {
        store.put_app_record("a", "{}", "t0").await.unwrap();
        store.app_secret_index_put("a", "T").await.unwrap();
        store.app_secret_index_mark_pending("a", "T").await.unwrap();
        store.app_secret_index_mark_pending("a", "U").await.unwrap();
        assert!(store.app_secret_index_list().await.unwrap().is_empty());
        assert_eq!(store.app_secret_index_pending().await.unwrap().len(), 2);
        if tenant != "decoy" {
            assert!(store.delete_app("a").await.unwrap());
            assert_eq!(
                store.app_secret_index_pending().await.unwrap().len(),
                2,
                "uninstall keeps markers"
            );
            store.app_secret_index_put("a", "T").await.unwrap();
            assert_eq!(
                store.app_secret_index_list().await.unwrap(),
                [("a".to_owned(), "T".to_owned())]
            );
        }
    }
);

// A storage write checks, inside its own write, that the app is installed
// and that `admit` accepts its record (the services' grant check): an
// uninstall, revoke or update committed first, in this process or another,
// leaves the rows as they were.
parity_test!(
    app_storage_writes_refuse_an_app_that_is_not_granted,
    |store| {
        let written = AppStorageWrite::Written { used_bytes: 1 };
        let grant = |want: &'static str| move |record: &str| record == want;
        assert_eq!(
            store
                .app_storage_set("gone", "k", "1", 1, 100, &|_| true)
                .await
                .unwrap(),
            AppStorageWrite::NotGranted,
            "never installed"
        );
        assert_eq!(
            store
                .app_storage_delete("gone", "k", &|_| true)
                .await
                .unwrap(),
            None
        );
        store.put_app_record("gone", "v1", "t0").await.unwrap();
        assert_eq!(
            store
                .app_storage_set("gone", "k", "1", 1, 100, &grant("v1"))
                .await
                .unwrap(),
            written
        );
        // The record changed (a revoke or an update): a grant of v1 is refused.
        store.put_app_record("gone", "v2", "t1").await.unwrap();
        assert_eq!(
            store
                .app_storage_set("gone", "k", "2", 1, 100, &grant("v1"))
                .await
                .unwrap(),
            AppStorageWrite::NotGranted
        );
        assert_eq!(
            store
                .app_storage_delete("gone", "k", &grant("v1"))
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            store.app_storage_get("gone", "k").await.unwrap().as_deref(),
            Some("1"),
            "a refused write changes nothing"
        );
        assert!(store.delete_app("gone").await.unwrap());
        assert_eq!(
            store
                .app_storage_set("gone", "k", "2", 1, 100, &|_| true)
                .await
                .unwrap(),
            AppStorageWrite::NotGranted,
            "uninstalled"
        );
        assert_eq!(store.app_storage_get("gone", "k").await.unwrap(), None);
    }
);
