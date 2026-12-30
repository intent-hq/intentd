//! The desktop daemon runs the token-usage scan as a job: a real
//! `intentd serve` starts its job runner, runs a scan job whose row is
//! already due (as a row left by an earlier run would be), writes the
//! workspace's tally and announces it with `workspace:tokenUsage-changed`,
//! then schedules the next scan (a period later, or its retry time when the
//! stop cut the run short). The old in-memory loop only
//! scanned five minutes after each start.

#![cfg(unix)]

use crate::common;

use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use intent_core::{now_iso, Workspace, WorkspaceId};
use intentd_test_support::GuardedChild;
use serde_json::{json, Value};

const SCAN_JOB: &str = "usage.token-scan";
const SCAN_PERIOD: Duration = Duration::from_secs(300);

fn workspace(id: &WorkspaceId) -> Workspace {
    let ts = now_iso();
    Workspace {
        id: id.clone(),
        title: "Token Usage Scan Job".to_string(),
        branch: "main".to_string(),
        created_at: ts.clone(),
        updated_at: ts,
        ..Default::default()
    }
}

#[tokio::test]
async fn a_desktop_start_runs_a_due_token_usage_scan_job() {
    let base = common::test_tempdir_in("/tmp", "itdt-");
    let data_dir: PathBuf = base.path().join("data");
    let workspaces = base.path().join("workspaces");
    std::fs::create_dir_all(&workspaces).expect("mkdir workspaces root");
    let ws = WorkspaceId::new();
    common::seed_then_start(
        &data_dir,
        async |store, _| {
            store
                .insert_workspace(&workspace(&ws))
                .await
                .expect("seed a workspace");
            store
                .ensure_job(&intent_store::JobSeed {
                    kind: SCAN_JOB,
                    key: "",
                    period: Some(SCAN_PERIOD),
                    first_delay: Duration::ZERO,
                    payload: None,
                })
                .await
                .expect("seed a due scan job");
        },
        async |()| (),
    )
    .await;

    let log_path = data_dir.join("daemon.log");
    let log = std::fs::File::create(&log_path).expect("create daemon log");
    let mut daemon = GuardedChild::spawn(
        common::hermetic_serve_command(&data_dir)
            .env("INTENTD_DATA_DIR", &data_dir)
            .env("INTENTD_WORKSPACES_DIR", &workspaces)
            .env("INTENTD_ASSERT_HERMETIC_ROOT", "1")
            .env_remove("INTENTD_AUTH_TOKEN")
            .stdout(Stdio::null())
            .stderr(Stdio::from(log)),
    )
    .expect("spawn intentd serve");
    let socket = data_dir.join("intentd.sock");
    common::await_daemon_listening(&mut daemon, &socket, &log_path).await;

    let mut id = 0;
    let tallied = tokio::time::timeout(common::daemon_startup_timeout(), async {
        loop {
            id += 1;
            let reply = common::uds_exchange::uds_rpc(
                &socket,
                id,
                "workspace.getTokenUsage",
                json!({ "workspaceId": ws.as_str() }),
            )
            .await;
            // The read returns an empty snapshot (`lastScanAt: null`) until
            // a scan writes one.
            if reply["result"]["tokenUsage"]["lastScanAt"] != Value::Null {
                return;
            }
            // timing-guard: poll until the daemon's scan job wrote the tally
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    if tallied.is_err() {
        let log = std::fs::read_to_string(&log_path).unwrap_or_default();
        panic!("the desktop daemon never ran the due scan job\n=== DAEMON LOG ===\n{log}");
    }

    id += 1;
    let reply = common::uds_exchange::uds_rpc(&socket, id, "system.shutdown", json!({})).await;
    assert!(reply.get("error").is_none(), "system.shutdown: {reply}");
    let exited = daemon
        .wait_with_timeout(common::daemon_startup_timeout())
        .expect("wait for daemon exit");
    assert!(
        exited.is_some(),
        "daemon did not exit after system.shutdown"
    );

    let store = intent_store::Store::open(&data_dir.join("intentd.db"))
        .await
        .expect("reopen the store");
    let events = store
        .query_events(&intent_store::EventQuery {
            workspace_id: Some(ws.clone()),
            event_types: vec!["workspace:tokenUsage-changed".into()],
            ..Default::default()
        })
        .await
        .expect("query the events");
    assert!(
        events.is_empty(),
        "workspace:tokenUsage-changed is transient (broadcast-only, never persisted)"
    );
    let status = store
        // live-store-write: allow — a read, after the daemon exited (waited above)
        .job_status(SCAN_JOB, "")
        .await
        .expect("read the scan job")
        .expect("the scan job row");
    assert!(status.started, "the daemon's runner started the scan job");
    assert_eq!(status.last_error, None);
    // The stop can land before the run records its result: the drain cuts
    // the run short at its next await (the pause after the last
    // workspace), which records nothing and leaves it due at its retry
    // time, as its next attempt. Either way the tally above was written.
    if status.finished {
        assert_eq!(status.attempt, 0);
        assert!(
            status.due_in > SCAN_PERIOD.saturating_sub(Duration::from_secs(120)),
            "the next scan is a period later: {:?}",
            status.due_in
        );
    } else {
        assert_eq!(status.attempt, 1, "a cut-short run counts its attempt");
        assert!(
            status.due_in <= Duration::from_secs(40),
            "a cut-short run is due again at its retry time: {:?}",
            status.due_in
        );
    }
    store.close().await;
}
