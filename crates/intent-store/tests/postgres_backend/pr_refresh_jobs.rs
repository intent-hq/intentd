//! PR refresh as a keyed job on both backends (`pr_refresh_job_repo.rs`):
//! each workspace the background PR refresh serves has one `pr.refresh` job
//! row, written and deleted by the workspace's own writes (triggers on the
//! `workspace` table, so every write path keeps it), and the reconcile
//! repairs rows that drifted (an upgrade, an import).
//!
//! The parity tests run on `SQLite` and on Postgres (decoy, then subject).

use std::time::Duration;

use intent_core::{now_iso, Workspace, WorkspaceId, CHIEF_WORKSPACE_ID};
use intent_store::{
    Store, PR_REFRESH_JOB_KIND, PR_REFRESH_JOB_PERIOD, PR_REFRESH_KEYED_KIND,
    PR_REFRESH_RECONCILE_SPREAD,
};

use crate::harness::parity_test;

fn workspace(id: &str) -> Workspace {
    Workspace {
        id: WorkspaceId(id.into()),
        title: id.into(),
        branch: "main".into(),
        created_at: now_iso(),
        updated_at: now_iso(),
        ..Default::default()
    }
}

async fn row(store: &Store, id: &str) -> Option<intent_store::JobStatus> {
    store.job_status(PR_REFRESH_JOB_KIND, id).await.unwrap()
}

// The workspace's own writes keep its row: an insert of a workspace the
// refresh serves writes it due now, with the kind's period; archive, delete
// and an unarchive move it out and back; a remote, plain-folder, chief or
// home workspace never has one.
parity_test!(a_pr_refresh_row_follows_its_workspace, |store| {
    store.insert_workspace(&workspace("ws-a")).await.unwrap();
    let status = row(&store, "ws-a")
        .await
        .expect("a new workspace has a row");
    assert_eq!(status.due_in, Duration::ZERO, "due at once");
    assert_eq!(status.period, Some(PR_REFRESH_JOB_PERIOD));
    assert!(!status.started);

    for (id, edit) in [
        (
            "ws-remote",
            (|ws: &mut Workspace| ws.is_remote = true) as fn(&mut Workspace),
        ),
        ("ws-plain", |ws: &mut Workspace| ws.plain_folder = true),
        ("ws-archived", |ws: &mut Workspace| ws.archived = true),
        ("__home__:m1", |_: &mut Workspace| {}),
    ] {
        let mut ws = workspace(id);
        edit(&mut ws);
        store.insert_workspace(&ws).await.unwrap();
        assert!(row(&store, id).await.is_none(), "{id} has no row");
    }
    // The chief workspace is seeded with the schema; an update of it (here
    // an unarchive-shaped write) writes no row either.
    let chief = WorkspaceId(CHIEF_WORKSPACE_ID.into());
    if let Ok(mut ws) = store.get_workspace(&chief).await {
        ws.archived = false;
        ws.title = "chief".into();
        store.update_workspace(&ws).await.unwrap();
    }
    assert!(row(&store, CHIEF_WORKSPACE_ID).await.is_none(), "chief");

    let id = WorkspaceId("ws-a".into());
    store
        .archive_workspace_detaching_guests(&id, &now_iso())
        .await
        .unwrap();
    assert!(
        row(&store, "ws-a").await.is_none(),
        "archive deletes the row"
    );

    assert!(store
        .unarchive_workspace_if_archived(&id, &now_iso())
        .await
        .unwrap());
    let back = row(&store, "ws-a").await.expect("unarchive writes the row");
    assert_eq!(back.due_in, Duration::ZERO, "due at once after unarchive");

    // An unrelated update keeps the row's schedule.
    store
        .ensure_keyed_job(
            PR_REFRESH_JOB_KIND,
            "ws-a",
            Duration::ZERO,
            Some(PR_REFRESH_JOB_PERIOD),
            None,
        )
        .await
        .unwrap();
    let mut ws = store.get_workspace(&id).await.unwrap();
    ws.title = "renamed".into();
    store.update_workspace(&ws).await.unwrap();
    assert!(
        row(&store, "ws-a").await.is_some(),
        "a rename keeps the row"
    );

    store.delete_workspace(&id).await.unwrap();
    assert!(
        row(&store, "ws-a").await.is_none(),
        "delete deletes the row"
    );
});

// The reconcile inserts the missing row of each served workspace (due
// within the spread) and deletes rows whose workspace is gone or no longer
// served; an existing row keeps its schedule.
parity_test!(the_pr_refresh_reconcile_creates_and_deletes, |store| {
    store.insert_workspace(&workspace("ws-kept")).await.unwrap();
    store.insert_workspace(&workspace("ws-lost")).await.unwrap();
    let mut remote = workspace("ws-remote");
    remote.is_remote = true;
    store.insert_workspace(&remote).await.unwrap();

    // Drift: a served workspace lost its row, and rows exist for a gone
    // workspace and a remote one.
    store
        .delete_keyed_job(PR_REFRESH_JOB_KIND, "ws-lost")
        .await
        .unwrap();
    for key in ["ws-gone", "ws-remote"] {
        store
            .ensure_keyed_job(PR_REFRESH_JOB_KIND, key, Duration::ZERO, None, None)
            .await
            .unwrap();
    }
    let hour = Duration::from_secs(3600);
    store
        .delete_keyed_job(PR_REFRESH_JOB_KIND, "ws-kept")
        .await
        .unwrap();
    store
        .ensure_keyed_job(PR_REFRESH_JOB_KIND, "ws-kept", hour, Some(hour), None)
        .await
        .unwrap();

    let changed = store
        .reconcile_keyed_jobs(&PR_REFRESH_KEYED_KIND)
        .await
        .unwrap();
    assert_eq!((changed.inserted, changed.deleted), (1, 2));

    let lost = row(&store, "ws-lost")
        .await
        .expect("the missing row is back");
    assert!(lost.due_in <= PR_REFRESH_RECONCILE_SPREAD);
    assert_eq!(lost.period, Some(PR_REFRESH_JOB_PERIOD));
    assert!(row(&store, "ws-gone").await.is_none());
    assert!(row(&store, "ws-remote").await.is_none());
    let kept = row(&store, "ws-kept").await.unwrap();
    assert!(
        kept.due_in > hour.saturating_sub(Duration::from_secs(60)),
        "kept its schedule"
    );

    let again = store
        .reconcile_keyed_jobs(&PR_REFRESH_KEYED_KIND)
        .await
        .unwrap();
    assert_eq!((again.inserted, again.deleted), (0, 0));
});

// A finished run's age is readable (the idle nudge's gate), and a running
// row has none.
parity_test!(
    a_job_status_reports_the_time_since_its_last_finish,
    |store| {
        store.insert_workspace(&workspace("ws-f")).await.unwrap();
        let status = row(&store, "ws-f").await.unwrap();
        assert_eq!(status.since_finished, None, "never ran");
        let lease = store
            .acquire_job_lease(PR_REFRESH_JOB_KIND, "ws-f", Duration::from_secs(60), 8)
            .await
            .unwrap()
            .expect("lease");
        store
            .start_job(&lease, Duration::from_secs(60))
            .await
            .unwrap()
            .expect("started");
        assert_eq!(row(&store, "ws-f").await.unwrap().since_finished, None);
        store
            .finish_job(
                &lease,
                intent_store::JobResult::Done {
                    next: Some(Duration::from_secs(600)),
                },
            )
            .await
            .unwrap();
        let finished = row(&store, "ws-f").await.unwrap().since_finished;
        assert!(
            finished.is_some_and(|age| age < Duration::from_secs(30)),
            "{finished:?}"
        );
    }
);
