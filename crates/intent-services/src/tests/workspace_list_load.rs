//! `workspace.list` under a client retry storm (intent1, 2026-12-20): many
//! concurrent paged list chains must not take the whole read pool, so a small
//! critical read (the runner's agent-start reads) still gets a connection.
//!
//! `workspace_list_load_report` is the repeatable artifact: it prints list and
//! probe latency plus peak read-pool use, and writes them as JSON to
//! `$WORKSPACE_LIST_LOAD_REPORT` when set. Size it with `WORKSPACE_LIST_LOAD_*`.

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use intent_core::{
    now_iso, AgentId, AgentSession, AgentStatus, WorkspaceApi, WorkspaceId, WorkspaceListFilter,
};
use intent_store::Store;

use super::{note, workspace, TempDb};
use crate::Services;

struct Seeded {
    _tmp: TempDb,
    _root: tempfile::TempDir,
    svc: Services,
    store: Store,
    probe: WorkspaceId,
}

async fn seed(workspaces: usize, sessions_per_ws: usize) -> Seeded {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let mut probe = None;
    for i in 0..workspaces {
        let ws = WorkspaceId::new();
        let mut row = workspace(&ws);
        row.title = format!("Workspace {i}");
        if i % 10 != 0 {
            row.archived = true;
            row.archived_at = Some(now_iso());
        }
        store.insert_workspace(&row).await.expect("workspace");
        store
            .insert_note(&note(&ws, "spec", "# Spec\n\nSome planning text.\n"))
            .await
            .expect("spec");
        for n in 0..sessions_per_ws {
            store
                .insert_agent_session(&AgentSession {
                    id: AgentId::from(format!("{}-{n}", ws.as_str()).as_str()),
                    workspace_id: ws.clone(),
                    name: format!("Agent {n}"),
                    name_explicitly_set: true,
                    status: AgentStatus::Idle,
                    created_at: now_iso(),
                    updated_at: now_iso(),
                    ..Default::default()
                })
                .await
                .expect("session");
        }
        probe.get_or_insert(ws);
    }
    // Production rows carry ~7 KB of metadata each (intent1: 31 MB / 4429).
    sqlx::query("UPDATE agent_session SET metadata = json_object('pad', ?)")
        .bind("x".repeat(7_000))
        .execute(store.write_pool())
        .await
        .expect("pad metadata");
    let root = tempfile::tempdir().expect("workspaces root");
    let svc = Services::new_isolated(store.clone()).with_workspaces_root(root.path().to_path_buf());
    Seeded {
        _tmp: tmp,
        _root: root,
        svc,
        store,
        probe: probe.expect("probe workspace"),
    }
}

#[derive(Debug, serde::Serialize)]
struct LoadReport {
    callers: usize,
    seconds: f64,
    list_pages: usize,
    list_errors: usize,
    list_p50_ms: f64,
    list_p99_ms: f64,
    list_max_ms: f64,
    probe_reads: usize,
    probe_errors: usize,
    probe_p50_ms: f64,
    probe_p99_ms: f64,
    probe_max_ms: f64,
    read_pool_max: u32,
    read_pool_peak_in_use: u32,
}

fn percentile(sorted: &[f64], p: usize) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let last = sorted.len() - 1;
    let rank = (last * p) / 100;
    sorted[rank.min(last)]
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

/// `callers` tasks each walk the full `includeArchived` page chain (the FE
/// snapshot continuation) in a loop for `duration`, while one probe task reads
/// a single workspace row every 20 ms and a sampler records peak read-pool use.
async fn run_load(seeded: &Seeded, callers: usize, duration: Duration) -> LoadReport {
    let stop = Arc::new(AtomicBool::new(false));
    let list_times = Arc::new(Mutex::new(Vec::<f64>::new()));
    let list_errors = Arc::new(AtomicU32::new(0));
    let peak = Arc::new(AtomicU32::new(0));
    let started = Instant::now();

    let sampler = {
        let stop = stop.clone();
        let peak = peak.clone();
        let pool = seeded.store.read_pool().clone();
        tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let in_use = pool
                    .size()
                    .saturating_sub(u32::try_from(pool.num_idle()).unwrap_or(u32::MAX));
                peak.fetch_max(in_use, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
    };

    let mut workers = Vec::new();
    for _ in 0..callers {
        let svc = seeded.svc.clone();
        let stop = stop.clone();
        let list_times = list_times.clone();
        let list_errors = list_errors.clone();
        workers.push(tokio::spawn(intent_core::with_caller(
            intent_core::Caller::Daemon,
            async move {
                while !stop.load(Ordering::Relaxed) {
                    let mut token = None;
                    loop {
                        let t = Instant::now();
                        let page = svc
                            .list_workspaces_page(
                                WorkspaceListFilter::WITH_ARCHIVED,
                                false,
                                None,
                                token,
                            )
                            .await;
                        let elapsed = ms(t.elapsed());
                        let Ok(page) = page else {
                            list_errors.fetch_add(1, Ordering::Relaxed);
                            break;
                        };
                        list_times.lock().unwrap().push(elapsed);
                        token = page.next_token;
                        if token.is_none() || stop.load(Ordering::Relaxed) {
                            break;
                        }
                    }
                }
            },
        )));
    }

    let probe = {
        let store = seeded.store.clone();
        let id = seeded.probe.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            // Let the storm build before measuring the critical path.
            tokio::time::sleep(Duration::from_millis(300)).await;
            let mut times = Vec::new();
            let mut errors = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let t = Instant::now();
                match store.get_workspace(&id).await {
                    Ok(_) => times.push(ms(t.elapsed())),
                    Err(_) => errors += 1,
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            (times, errors)
        })
    };

    tokio::time::sleep(duration).await;
    stop.store(true, Ordering::Relaxed);
    for worker in workers {
        worker.await.expect("list caller");
    }
    let (mut probe_times, probe_errors) = probe.await.expect("probe");
    sampler.await.expect("sampler");

    let mut list_times = std::mem::take(&mut *list_times.lock().unwrap());
    list_times.sort_by(f64::total_cmp);
    probe_times.sort_by(f64::total_cmp);
    LoadReport {
        callers,
        seconds: started.elapsed().as_secs_f64(),
        list_pages: list_times.len(),
        list_errors: list_errors.load(Ordering::Relaxed) as usize,
        list_p50_ms: percentile(&list_times, 50),
        list_p99_ms: percentile(&list_times, 99),
        list_max_ms: list_times.last().copied().unwrap_or(0.0),
        probe_reads: probe_times.len(),
        probe_errors,
        probe_p50_ms: percentile(&probe_times, 50),
        probe_p99_ms: percentile(&probe_times, 99),
        probe_max_ms: probe_times.last().copied().unwrap_or(0.0),
        read_pool_max: seeded.store.read_pool().options().get_max_connections(),
        read_pool_peak_in_use: peak.load(Ordering::Relaxed),
    }
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Concurrent list chains leave read-pool headroom: list reads never take
/// more than half of the pool, so other reads are not starved.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_workspace_list_leaves_read_pool_headroom() {
    let seeded = seed(150, 3).await;
    let report = run_load(&seeded, 24, Duration::from_secs(2)).await;
    eprintln!("{report:#?}");
    assert!(report.list_pages > 0, "no list page completed: {report:#?}");
    assert_eq!(report.probe_errors, 0, "probe reads failed: {report:#?}");
    assert!(
        report.read_pool_peak_in_use <= report.read_pool_max / 2,
        "workspace.list took {} of {} read connections: {report:#?}",
        report.read_pool_peak_in_use,
        report.read_pool_max,
    );
}

/// Repeatable load report (ignored: it runs for tens of seconds).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "load report; run explicitly"]
async fn workspace_list_load_report() {
    let workspaces = env_usize("WORKSPACE_LIST_LOAD_WORKSPACES", 1000);
    let sessions = env_usize("WORKSPACE_LIST_LOAD_SESSIONS", 4);
    let callers = env_usize("WORKSPACE_LIST_LOAD_CALLERS", 48);
    let seconds = env_usize("WORKSPACE_LIST_LOAD_SECONDS", 15);
    let seeded = seed(workspaces, sessions).await;
    let report = run_load(&seeded, callers, Duration::from_secs(seconds as u64)).await;
    let json = serde_json::to_string_pretty(&serde_json::json!({
        "workspaces": workspaces,
        "sessionsPerWorkspace": sessions,
        "report": report,
    }))
    .expect("report json");
    println!("{json}");
    if let Ok(path) = std::env::var("WORKSPACE_LIST_LOAD_REPORT") {
        std::fs::write(&path, &json).expect("write report");
    }
}

/// With the gate full, a `workspace.list` caller fails with `StoreBusy` at
/// the deadline instead of waiting without end, while a subscribe snapshot
/// read keeps waiting and succeeds once a slot frees. A `workspace.list` read
/// stuck past the deadline fails busy and frees its slot.
#[tokio::test]
async fn gated_workspace_list_fails_busy_and_frees_slots_past_deadline() {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let svc = Services::new_isolated(store);
    // Paused after the store opens, so pool setup never sees virtual time.
    tokio::time::pause();

    let holders: Vec<_> = (0..crate::WORKSPACE_LIST_CONCURRENCY)
        .map(|_| {
            let svc = svc.clone();
            tokio::spawn(async move {
                svc.gated_workspace_list(false, std::future::pending::<intent_core::Result<()>>())
                    .await
            })
        })
        .collect();
    tokio::task::yield_now().await;
    let snapshot = {
        let svc = svc.clone();
        tokio::spawn(async move {
            svc.gated_workspace_list(false, async { Ok::<_, intent_core::Error>(()) })
                .await
        })
    };
    let queued = svc
        .gated_workspace_list(true, async { Ok::<_, intent_core::Error>(()) })
        .await;
    assert!(
        matches!(queued, Err(intent_core::Error::StoreBusy(_))),
        "a caller behind a full gate must fail busy: {queued:?}"
    );
    assert!(!snapshot.is_finished(), "a snapshot read must keep waiting");

    for holder in holders {
        holder.abort();
    }
    snapshot
        .await
        .expect("snapshot read")
        .expect("a snapshot read waits for a slot instead of failing busy");

    let stuck = svc
        .gated_workspace_list(true, std::future::pending::<intent_core::Result<()>>())
        .await;
    assert!(matches!(stuck, Err(intent_core::Error::StoreBusy(_))));
    svc.gated_workspace_list(true, async { Ok::<_, intent_core::Error>(()) })
        .await
        .expect("the stuck read's slot is free again after the deadline");
}

/// The `workspace.subscribe` seq-0 read (`list_workspaces_page` with
/// `lite`, as `paged_collection_snapshot` calls it) never fails busy behind a
/// full gate: the transport maps any error to an authoritative empty
/// snapshot, so it waits past the deadline and then serves the real rows.
#[tokio::test]
async fn subscribe_snapshot_page_waits_behind_a_full_gate_instead_of_failing() {
    let seeded = seed(3, 1).await;
    let svc = seeded.svc.clone();
    tokio::time::pause();

    let holders: Vec<_> = (0..crate::WORKSPACE_LIST_CONCURRENCY)
        .map(|_| {
            let svc = svc.clone();
            tokio::spawn(async move {
                svc.gated_workspace_list(false, std::future::pending::<intent_core::Result<()>>())
                    .await
            })
        })
        .collect();
    tokio::task::yield_now().await;
    let snapshot = {
        let svc = svc.clone();
        tokio::spawn(intent_core::with_caller(
            intent_core::Caller::Daemon,
            async move {
                svc.list_workspaces_page(WorkspaceListFilter::WITH_ARCHIVED, true, None, None)
                    .await
            },
        ))
    };
    tokio::time::advance(crate::WORKSPACE_LIST_DEADLINE * 2).await;
    assert!(
        !snapshot.is_finished(),
        "the snapshot read must still be waiting"
    );

    for holder in holders {
        holder.abort();
    }
    tokio::time::resume();
    let page = snapshot
        .await
        .expect("snapshot task")
        .expect("the snapshot read succeeds once a slot frees");
    assert_eq!(page.workspaces.len(), 3);
}
