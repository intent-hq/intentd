//! Red-first Postgres integration tests for idle-tenant polling backoff,
//! wake-on-write, SIGKILL holder takeover, external DB writes, and
//! exactly-once script-monitor notification delivery (P1).
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (`PG=1` in CI).
#![cfg(all(unix, feature = "postgres"))]

mod common;
mod lease_timing;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use intent_core::{
    AgentId, AgentSession, AgentStatus, ScriptCreateParams, ScriptMode, ScriptMonitor, Workspace,
    WorkspaceApi as _, WorkspaceId, WorkspaceStatus,
};
use intent_store::postgres::{
    add_tenant_placement, lock_tenant_writer, PgPool, PlacementKind, PostgresOptions,
    SecretKeyring, TenantId, WriterLimits, LEASE_TTL,
};
use intent_store::{OrchestratorOnly, Store};
use intentd_server::cloud_auth::ACCOUNTS_INTERNAL_URL_ENV;
use intentd_server::listen::{
    INSECURE_ENV, INTERNAL_CA_ENV, INTERNAL_CERT_ENV, INTERNAL_KEY_ENV, INTERNAL_PORT_ENV,
    PUBLIC_DOMAIN_ENV, TLS_DIR_ENV,
};
use intentd_server::serve::serve_tenant;
use intentd_test_support::mtls::generate_mtls_bundle;
use intentd_test_support::test_timeout;
use lease_timing::lease_timing;
use serde_json::json;

const SECRETS_KEY_B64: &str = "WlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlo=";

fn keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[b'Z'; 32]).expect("test keyring"))
}

/// Force every currently open pooled backend to flush its backend-local
/// `pg_stat` counters to shared memory before `pg_stat_user_tables` is read.
///
/// Postgres 15+ buffers per-table scan counters inside each backend and
/// defers flushing idle backends for up to `PGSTAT_IDLE_INTERVAL` (10 s on
/// PG 18). Calling `pg_stat_force_next_flush()` flags the backend to flush
/// after `ReadyForQuery` (before reading its next command), so the follow-up
/// `SELECT 1` round-trip guarantees the flush has landed in shared memory
/// before this helper returns and prevents startup scans from leaking into a
/// later idle measurement window.
async fn flush_pool_pg_stats(pool: &PgPool) {
    let mut held = Vec::new();
    let deadline = tokio::time::Instant::now() + test_timeout(Duration::from_secs(2));
    while held.len() < pool.size() as usize && tokio::time::Instant::now() < deadline {
        if let Some(mut conn) = pool.try_acquire() {
            let _ = sqlx::query("SELECT pg_stat_force_next_flush()")
                .execute(&mut *conn)
                .await;
            let _ = sqlx::query("SELECT 1").execute(&mut *conn).await;
            held.push(conn);
        } else {
            // timing-guard: yield while an in-flight background query returns its pooled connection
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    drop(held);
}

async fn table_total_scans(pool: &PgPool) -> BTreeMap<String, i64> {
    flush_pool_pg_stats(pool).await;
    // Acquire a single session so `pg_stat_clear_snapshot()` applies to the
    // `pg_stat_user_tables` query, and sum `seq_scan + idx_scan` so empty-table
    // planner choices (`Seq Scan` vs `Index Scan`) cannot hide polling regressions.
    let mut conn = pool.acquire().await.expect("acquire pgstats connection");
    let _ = sqlx::query("SELECT pg_stat_clear_snapshot()")
        .execute(&mut *conn)
        .await;
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT relname, (COALESCE(seq_scan, 0) + COALESCE(idx_scan, 0))::bigint \
         FROM pg_stat_user_tables \
         WHERE relname IN ( \
             'script_monitor', \
             'script_notification_job', \
             'agent_queue_admission', \
             'agent_queue', \
             'settings' \
         )",
    )
    .fetch_all(&mut *conn)
    .await
    .expect("read pg_stat_user_tables");
    rows.into_iter().collect()
}

fn delta(after: &BTreeMap<String, i64>, before: &BTreeMap<String, i64>, table: &str) -> i64 {
    after
        .get(table)
        .copied()
        .unwrap_or(0)
        .saturating_sub(before.get(table).copied().unwrap_or(0))
}

fn test_writer_limits() -> WriterLimits {
    let long = Duration::from_secs(60);
    WriterLimits {
        wait_budget: long,
        lock_attempt: long,
        statement_timeout: long,
        idle_in_transaction_timeout: long,
    }
}

async fn seed_workspace_and_agent_via_store(
    store: &Store,
    ws: &str,
    agent: &str,
    path: Option<String>,
    status: AgentStatus,
) {
    let now = intent_core::now_iso();
    let ws_id = WorkspaceId(ws.into());
    let agent_id = AgentId(agent.into());
    store
        .insert_workspace(&Workspace {
            id: ws_id.clone(),
            title: "P1 Test WS".into(),
            branch: "main".into(),
            status: WorkspaceStatus::Active,
            path,
            created_at: now.clone(),
            updated_at: now.clone(),
            ..Default::default()
        })
        .await
        .expect("insert workspace");
    store
        .insert_agent_session(&AgentSession {
            id: agent_id,
            workspace_id: ws_id,
            name: "P1 Test Agent".into(),
            status,
            created_at: now.clone(),
            updated_at: now,
            ..AgentSession::default()
        })
        .await
        .expect("insert agent");
}

async fn insert_notification_job_raw(
    pool: &PgPool,
    tenant: &str,
    ws: &str,
    agent: &str,
    monitor_id: &str,
    body: &str,
) {
    let wake_id = format!("script-monitor:{monitor_id}");
    let now = intent_core::now_iso();
    let metadata = json!({
        "type": "script_monitor_wake",
        "monitorId": monitor_id,
        "workspaceId": ws,
        "agentId": agent,
        "scriptId": "s-test",
        "runId": "run-test",
    });
    let limits = test_writer_limits();
    let mut tx = pool.begin().await.expect("begin notification tx");
    lock_tenant_writer(&mut tx, tenant, limits.wait_budget, &limits)
        .await
        .expect("lock tenant_writer for notification");

    sqlx::query(
        "INSERT INTO script_notification_job \
         (tenant_id, wake_id, workspace_id, agent_id, script_id, run_id, metadata, body, phase, created_at) \
         VALUES ($1, $2, $3, $4, 's-test', 'run-test', $5, $6, 'pending', $7)",
    )
    .bind(tenant)
    .bind(&wake_id)
    .bind(ws)
    .bind(agent)
    .bind(metadata.to_string())
    .bind(body)
    .bind(&now)
    .execute(&mut *tx)
    .await
    .expect("insert raw script_notification_job");

    tx.commit().await.expect("commit notification tx");
}

async fn count_rows(pool: &PgPool, table: &str, tenant: &str, id_col: &str, id: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*)::bigint FROM {table} WHERE tenant_id = $1 AND {id_col} = $2"
    )))
    .bind(tenant)
    .bind(id)
    .fetch_one(pool)
    .await
    .expect("count rows")
}

/// Failure mode 1 (idle backoff): an idle Postgres tenant with no scripts,
/// monitors, notifications, or desktop control sessions must back off instead
/// of scanning script monitor, admission, agent queue, and desktop outbox
/// tables every second.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_tenant_backs_off_script_monitor_and_desktop_outbox_polls() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };
    let dir = tempfile::tempdir().expect("tempdir");
    let tenant = "p1-idle-backoff";

    let mut served = serve_tenant(
        pool.clone(),
        tenant,
        dir.path(),
        "p1-holder-idle",
        lease_timing(),
        keyring(),
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("serve idle tenant");

    // Let startup scans and initial ticks settle, then sample across a 12.5 s
    // idle window split into two halves so exponential backoff is clearly
    // distinguishable from fixed 1 s polling.
    // timing-guard: let startup scans settle before measuring idle backoff
    tokio::time::sleep(Duration::from_millis(2000)).await;
    let s0 = table_total_scans(&pool).await;
    // timing-guard: first 6 s of idle observation
    tokio::time::sleep(Duration::from_millis(6000)).await;
    let s1 = table_total_scans(&pool).await;
    // timing-guard: second 6.5 s once backoff has reached >= 8 s
    tokio::time::sleep(Duration::from_millis(6500)).await;
    let s2 = table_total_scans(&pool).await;

    let total_adm = delta(&s2, &s0, "agent_queue_admission");
    let total_queue = delta(&s2, &s0, "agent_queue");
    let total_mon = delta(&s2, &s0, "script_monitor");
    let total_job = delta(&s2, &s0, "script_notification_job");
    let total_settings = delta(&s2, &s0, "settings");
    let backed_off_queue = delta(&s2, &s1, "agent_queue");
    let backed_off_mon = delta(&s2, &s1, "script_monitor");
    let backed_off_job = delta(&s2, &s1, "script_notification_job");
    let backed_off_adm = delta(&s2, &s1, "agent_queue_admission");
    let backed_off_settings = delta(&s2, &s1, "settings");
    eprintln!(
        "[p1-idle-backoff] 12.5s totals: agent_queue={total_queue} script_monitor={total_mon} script_notification_job={total_job} agent_queue_admission={total_adm} settings={total_settings}; second 6.5s: agent_queue={backed_off_queue} script_monitor={backed_off_mon} script_notification_job={backed_off_job} agent_queue_admission={backed_off_adm} settings={backed_off_settings}"
    );

    let _ = served.fence().fire("test over");
    let _ = served.stopped().await;
    common::drop_isolated_db(&db_url, pool).await;

    // Once backed off (second 6.5 s window, t=8..14.5 s), an idle tenant must
    // run zero empty `agent_queue` cleanup write tx, zero desktop outbox
    // `settings` polls (`desktop_recover` starts backed off at 30 s; note
    // `StoreSettingsFollower` reads `tenant_config`, not `settings`), and at
    // most 1-2 read-only fallback probes.
    assert_eq!(
        backed_off_queue, 0,
        "backed-off idle tenant must not scan agent_queue (second 6.5 s agent_queue={backed_off_queue}, 12.5 s total={total_queue})"
    );
    assert!(
        total_queue <= 3,
        "idle tenant must not run empty cleanup_completed_script_notifications write tx every second (12.5 s agent_queue={total_queue})"
    );
    assert!(
        total_mon <= 6 && total_job <= 6 && total_adm <= 7,
        "idle scans over 12.5 s must stay well below fixed 1 s polling (mon={total_mon}, job={total_job}, adm={total_adm})"
    );
    assert!(
        backed_off_mon <= 2 && backed_off_job <= 2 && backed_off_adm <= 2,
        "backed-off second 6.5 s window must run at most 1-2 probes (mon={backed_off_mon}, job={backed_off_job}, adm={backed_off_adm})"
    );
    assert_eq!(
        backed_off_settings, 0,
        "backed-off idle desktop outbox must not scan settings every 5 s (second 6.5 s settings={backed_off_settings}, 12.5 s total={total_settings})"
    );
    assert!(
        total_settings <= 8,
        "idle desktop outbox settings scans over 12.5 s must stay bounded (got {total_settings})"
    );
}

/// Failure mode 1 (wake-on-write while backed off): after the tenant has been
/// idle long enough to back off well past 1 s, inserting/settling a monitor
/// must wake the loop and admit the notification within normal latency.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backed_off_loop_wakes_immediately_on_new_script_monitor_notification() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };
    // This test starts a local `sleep 60` script on the tenant to verify that
    // the backed-off maintenance loop wakes immediately on monitor registration.
    let _ = intentd_server::init_orchestrator_allow_head_execution(Some("1"));
    let dir = tempfile::tempdir().expect("tempdir");
    let tenant = "p1-backed-off-wake";

    let mut served = serve_tenant(
        pool.clone(),
        tenant,
        dir.path(),
        "p1-holder-wake",
        lease_timing(),
        keyring(),
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("serve tenant");

    let ws = WorkspaceId("ws-wake".into());
    let agent = AgentId("agent-wake".into());
    seed_workspace_and_agent_via_store(
        served.services().store(),
        ws.as_str(),
        agent.as_str(),
        Some(dir.path().to_string_lossy().into_owned()),
        AgentStatus::Active,
    )
    .await;

    // timing-guard: let the idle loop back off past the 1 s floor (2 s + 8 s -> sleeping 30 s)
    tokio::time::sleep(Duration::from_secs(11)).await;

    // Register a short-TTL monitor on a long-running script while the
    // maintenance loop is backed off on its 30 s sleep. Because the script
    // stays running, ONLY the woken maintenance loop's `reconcile_monitor` can
    // expire, settle, and admit the monitor within 5 s.
    let (mon, script_id) = intent_core::with_caller(intent_core::Caller::Daemon, async {
        let created = served
            .services()
            .script_create(
                ws.clone(),
                ScriptCreateParams {
                    purpose: None,
                    name: "Wake check".into(),
                    // timing-guard: keep script running so only TTL reconciliation via woken maintenance loop settles the monitor
                    command: "sleep 60".into(),
                    mode: ScriptMode::Command,
                    cwd: None,
                    env: None,
                    category: None,
                    auto_start: None,
                    script_id: None,
                },
            )
            .await
            .expect("script.create");
        let script_id = created["id"].as_str().expect("script id").to_owned();
        let start_res = served
            .services()
            .script_start(ws.clone(), script_id.clone())
            .await
            .expect("script.start");
        let run_id = start_res["runId"].as_str().expect("run id").to_owned();
        let mon = served
            .services()
            .script_monitor(
                ws.clone(),
                agent.clone(),
                script_id.clone(),
                json!({ "ttlMs": 300, "runId": run_id }),
            )
            .await
            .expect("script.monitor");
        (mon, script_id)
    })
    .await;
    assert_eq!(
        mon.get("ok").and_then(serde_json::Value::as_bool),
        Some(true),
        "script.monitor must register on running command: {mon}"
    );
    let monitor_id = mon["monitor"]["monitorId"]
        .as_str()
        .expect("monitorId")
        .to_owned();
    let wake_id = format!("script-monitor:{monitor_id}");
    tokio::time::timeout(test_timeout(Duration::from_secs(5)), async {
        loop {
            let pending = count_rows(
                &pool,
                "script_notification_job",
                tenant,
                "wake_id",
                &wake_id,
            )
            .await;
            let admitted = count_rows(&pool, "agent_queue_admission", tenant, "id", &wake_id).await;
            let active = count_rows(&pool, "script_monitor", tenant, "id", &monitor_id).await;
            if active == 0 && pending == 0 && admitted >= 1 {
                break;
            }
            // timing-guard: poll store state for monitor wake admission
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("backed-off monitor must expire and admit via woken maintenance loop rather than waiting 30 s");

    let _ = intent_core::with_caller(
        intent_core::Caller::Daemon,
        served.services().script_stop(ws.clone(), script_id),
    )
    .await;

    let _ = served.fence().fire("test over");
    let _ = served.stopped().await;
    common::drop_isolated_db(&db_url, pool).await;
}

/// Failure mode 2 (`SIGKILL` holder takeover): when a holder process is killed
/// with `SIGKILL` with a pending `script_notification_job` and queued agent work
/// in Postgres, the replacement holder immediately scans on lease takeover and
/// admits the notification while preserving the queued work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sigkilled_holder_pending_notification_and_queued_work_delivered_by_new_holder() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };
    let work_dir = tempfile::tempdir().expect("tempdir");
    let tenant = "p1-sigkill-takeover";
    let admin_user = "u-p1-admin";
    let public_domain = "p1.cloud.test";

    let ws = "ws-sigkill";
    let agent = "agent-sigkill";
    let monitor_id = "mon-after-sigkill";
    let wake_id = format!("script-monitor:{monitor_id}");

    // Seed workspace + agent before holder 1 claims the tenant lease.
    {
        let seed_store = Store::open_postgres_as_process(
            pool.clone(),
            TenantId::new(tenant).unwrap(),
            PostgresOptions::default(),
            "p1-seed-sigkill",
            OrchestratorOnly::for_tests(),
        )
        .await
        .expect("open seed store");
        seed_workspace_and_agent_via_store(&seed_store, ws, agent, None, AgentStatus::Error).await;
    }

    add_tenant_placement(&pool, &TenantId::new(tenant).unwrap(), PlacementKind::Cloud)
        .await
        .expect("add tenant placement");
    let accounts = common::MockCloudAccounts::start(tenant.to_owned(), admin_user.to_owned()).await;
    let mtls_dir = work_dir.path().join("mtls");
    std::fs::create_dir_all(&mtls_dir).unwrap();
    let mtls = generate_mtls_bundle().write_to(&mtls_dir);
    let mtls_ca = mtls.ca.to_string_lossy().into_owned();
    let mtls_cert = mtls.server_cert.to_string_lossy().into_owned();
    let mtls_key = mtls.server_key.to_string_lossy().into_owned();

    // Start holder 1 and wait for it to claim the tenant lease.
    let s1_data = work_dir.path().join("srv1-data");
    let s1_tls = work_dir.path().join("srv1-tls");
    std::fs::create_dir_all(&s1_tls).unwrap();
    let s1_log = work_dir.path().join("srv1.log");
    let s1_tls_str = s1_tls.to_string_lossy().into_owned();
    let env1 = [
        (INSECURE_ENV, "1"),
        (PUBLIC_DOMAIN_ENV, public_domain),
        (TLS_DIR_ENV, s1_tls_str.as_str()),
        (ACCOUNTS_INTERNAL_URL_ENV, accounts.base_url()),
        (
            intent_cloud_auth::ISSUER_ENV,
            common::MockCloudAccounts::ISSUER,
        ),
        (INTERNAL_PORT_ENV, "0"),
        (INTERNAL_CERT_ENV, mtls_cert.as_str()),
        (INTERNAL_KEY_ENV, mtls_key.as_str()),
        (INTERNAL_CA_ENV, mtls_ca.as_str()),
    ];
    let mut holder1 = common::spawn_dynamic_server_child(&common::DynamicServerChildConfig {
        db_url: &db_url,
        instance: "srv-p1-1",
        data_dir: &s1_data,
        log_path: &s1_log,
        secrets_key_b64: SECRETS_KEY_B64,
        extra_env: &env1,
    });
    let epoch1 = common::wait_for_child_lease_claim(
        &pool,
        tenant,
        "srv-p1-1",
        0,
        Duration::from_secs(30),
        &mut holder1,
        &s1_log,
    )
    .await;

    // Abruptly SIGKILL holder 1 without releasing its lease, then leave a
    // pending script_notification_job and a persisted agent_queue row in
    // Postgres representing durable work left behind by the killed holder.
    holder1.kill_tree().expect("SIGKILL holder 1");
    let _ = holder1.wait();

    insert_notification_job_raw(
        &pool,
        tenant,
        ws,
        agent,
        monitor_id,
        "script completed before holder crash",
    )
    .await;
    let queued_id = "q-before-sigkill";
    let now = intent_core::now_iso();
    let queued_payload = json!({
        "id": queued_id,
        "content": "queued work from killed holder",
        "queuedAt": now,
        "persisted": true,
    });
    let limits = test_writer_limits();
    let mut tx = pool.begin().await.expect("begin queue seed tx");
    lock_tenant_writer(&mut tx, tenant, limits.wait_budget, &limits)
        .await
        .expect("lock tenant_writer for queue seed");
    sqlx::query(
        "INSERT INTO agent_queue (tenant_id, id, agent_id, position, payload, created_at, turn_id) \
         VALUES ($1, $2, $3, 0, $4, $5, 'turn-sigkill')",
    )
    .bind(tenant)
    .bind(queued_id)
    .bind(agent)
    .bind(queued_payload.to_string())
    .bind(&now)
    .execute(&mut *tx)
    .await
    .expect("seed queued agent message");
    tx.commit().await.expect("commit queue seed tx");

    // Start holder 2 to take over once holder 1's lease expires.
    let s2_data = work_dir.path().join("srv2-data");
    let s2_tls = work_dir.path().join("srv2-tls");
    std::fs::create_dir_all(&s2_tls).unwrap();
    let s2_log = work_dir.path().join("srv2.log");
    let s2_tls_str = s2_tls.to_string_lossy().into_owned();
    let env2 = [
        (INSECURE_ENV, "1"),
        (PUBLIC_DOMAIN_ENV, public_domain),
        (TLS_DIR_ENV, s2_tls_str.as_str()),
        (ACCOUNTS_INTERNAL_URL_ENV, accounts.base_url()),
        (
            intent_cloud_auth::ISSUER_ENV,
            common::MockCloudAccounts::ISSUER,
        ),
        (INTERNAL_PORT_ENV, "0"),
        (INTERNAL_CERT_ENV, mtls_cert.as_str()),
        (INTERNAL_KEY_ENV, mtls_key.as_str()),
        (INTERNAL_CA_ENV, mtls_ca.as_str()),
    ];
    let mut holder2 = common::spawn_dynamic_server_child(&common::DynamicServerChildConfig {
        db_url: &db_url,
        instance: "srv-p1-2",
        data_dir: &s2_data,
        log_path: &s2_log,
        secrets_key_b64: SECRETS_KEY_B64,
        extra_env: &env2,
    });
    let epoch2 = common::wait_for_child_lease_claim(
        &pool,
        tenant,
        "srv-p1-2",
        epoch1,
        LEASE_TTL + Duration::from_secs(30),
        &mut holder2,
        &s2_log,
    )
    .await;
    assert!(epoch2 > epoch1, "holder 2 must advance the lease epoch");

    // Holder 2 must run an immediate full scan on takeover (well under any
    // 30 s backed-off fallback poll) and admit the pending notification job
    // into agent_queue_admission + agent_queue.
    tokio::time::timeout(test_timeout(Duration::from_secs(5)), async {
        loop {
            let jobs_left = count_rows(
                &pool,
                "script_notification_job",
                tenant,
                "wake_id",
                &wake_id,
            )
            .await;
            let admitted = count_rows(&pool, "agent_queue_admission", tenant, "id", &wake_id).await;
            if jobs_left == 0 && admitted == 1 {
                break;
            }
            // timing-guard: poll store for holder 2's immediate takeover scan
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("new holder must immediately pick up pending script_notification_job on takeover");

    // Both the original queued work and the admitted notification wake must be
    // present in agent_queue (or delivered cleanly with no loss).
    let queued_present = count_rows(&pool, "agent_queue", tenant, "id", queued_id).await;
    let wake_present = count_rows(&pool, "agent_queue", tenant, "id", &wake_id).await;
    assert_eq!(
        queued_present, 1,
        "original queued agent message must survive SIGKILL takeover"
    );
    assert_eq!(
        wake_present, 1,
        "admitted script notification must be queued exactly once"
    );

    holder2.kill_tree().expect("stop holder 2");
    let _ = holder2.wait();
    drop(accounts);
    common::drop_isolated_db(&db_url, pool).await;
}

/// Failure modes 3 & 4 (external DB write seen via fallback poll + exactly-once
/// delivery under concurrent wake/fallback race on Postgres).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn external_write_seen_on_fallback_and_exactly_once_under_race() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };
    let dir = tempfile::tempdir().expect("tempdir");
    let tenant = "p1-external-and-race";

    let mut served = serve_tenant(
        pool.clone(),
        tenant,
        dir.path(),
        "p1-holder-ext",
        lease_timing(),
        keyring(),
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("serve tenant");

    let ws = "ws-ext";
    let agent = "agent-ext";
    seed_workspace_and_agent_via_store(
        served.services().store(),
        ws,
        agent,
        None,
        AgentStatus::Error,
    )
    .await;

    // Let the immediate startup maintenance pass finish so the loop is
    // sleeping in its backoff interval when the external write lands.
    // timing-guard: let initial maintenance pass finish before external write
    tokio::time::sleep(Duration::from_millis(1200)).await;

    // Part A (Failure mode 3): write a notification row directly via a raw
    // Postgres connection (simulating an external writer with no in-process
    // Notify) and assert the fallback poll picks it up and admits it.
    let ext_monitor = "mon-external-write";
    let ext_wake = format!("script-monitor:{ext_monitor}");
    insert_notification_job_raw(
        &pool,
        tenant,
        ws,
        agent,
        ext_monitor,
        "external process notification",
    )
    .await;

    tokio::time::timeout(test_timeout(Duration::from_secs(35)), async {
        loop {
            let jobs_left = count_rows(
                &pool,
                "script_notification_job",
                tenant,
                "wake_id",
                &ext_wake,
            )
            .await;
            let admitted =
                count_rows(&pool, "agent_queue_admission", tenant, "id", &ext_wake).await;
            if jobs_left == 0 && admitted == 1 {
                break;
            }
            // timing-guard: wait for fallback poll to observe external DB insert
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("external DB write must still be picked up by the fallback poll");

    assert_eq!(
        count_rows(&pool, "agent_queue", tenant, "id", &ext_wake).await,
        1,
        "external notification admitted into agent_queue exactly once"
    );

    // Part B (Failure mode 4): race multiple concurrent settlements / admissions
    // for the same monitor wake to verify Postgres enforces exactly-once
    // admission even when a wake and fallback poll race.
    let race_monitor = "mon-race-once";
    let race_wake = format!("script-monitor:{race_monitor}");
    let row = ScriptMonitor {
        monitor_id: race_monitor.into(),
        workspace_id: WorkspaceId(ws.into()),
        agent_id: AgentId(agent.into()),
        script_id: "s-race".into(),
        run_id: "run-race".into(),
        script_name: "race".into(),
        mode: ScriptMode::Command,
        state: "active".into(),
        created_at: intent_core::now_iso(),
        expires_at: "2099-01-01T00:00:00.000Z".into(),
        output_pattern: None,
        line_count: None,
        settled_at: None,
        reason: None,
        result: None,
        trigger: None,
    };
    served
        .services()
        .store()
        .insert_script_monitor(&row)
        .await
        .expect("insert active monitor");
    let mut terminal = row.clone();
    terminal.state = "expired".into();
    terminal.reason = Some("ttl-expired".into());
    terminal.settled_at = Some(intent_core::now_iso());

    let (r1, r2) = tokio::join!(
        served.services().store().settle_script_monitor(&terminal),
        served.services().store().settle_script_monitor(&terminal),
    );
    let settled_count = usize::from(r1.expect("settle 1")) + usize::from(r2.expect("settle 2"));
    assert_eq!(settled_count, 1, "monitor settles exactly once under race");

    // `settle_script_monitor` atomically created the `script_notification_job`
    // row; race 4 concurrent `admit_script_notification` callers against the
    // maintenance loop so Postgres enforces exactly-once admission.
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..4 {
        let store = served.services().store().clone();
        let wake = race_wake.clone();
        let agent_id = AgentId(agent.into());
        tasks.spawn(async move {
            let row = intent_store::AgentQueueRow {
                id: wake.clone(),
                agent_id,
                position: i,
                payload: json!({
                    "id": wake,
                    "content": "raced wake",
                    "messageMetadata": {
                        "type": "script_monitor_wake",
                        "monitorId": race_monitor,
                        "workspaceId": ws,
                        "agentId": agent,
                    }
                }),
                created_at: intent_core::now_iso(),
                turn_id: format!("turn-race-{i}"),
            };
            store.admit_script_notification(&row).await
        });
    }
    let mut admitted_true = 0usize;
    while let Some(res) = tasks.join_next().await {
        if res.expect("join").expect("admit") {
            admitted_true += 1;
        }
    }
    // At most 1 of our racers succeeded (or 0 if the maintenance loop won the race first).
    assert!(
        admitted_true <= 1,
        "at most one concurrent admission may succeed (got {admitted_true})"
    );
    tokio::time::timeout(test_timeout(Duration::from_secs(10)), async {
        loop {
            let jobs_left = count_rows(
                &pool,
                "script_notification_job",
                tenant,
                "wake_id",
                &race_wake,
            )
            .await;
            let admitted =
                count_rows(&pool, "agent_queue_admission", tenant, "id", &race_wake).await;
            if jobs_left == 0 && admitted == 1 {
                break;
            }
            // timing-guard: wait for raced admission to settle
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("raced notification settles to exactly one admission");

    assert_eq!(
        count_rows(&pool, "agent_queue_admission", tenant, "id", &race_wake).await,
        1,
        "exactly one agent_queue_admission row after race"
    );
    assert_eq!(
        count_rows(&pool, "agent_queue", tenant, "id", &race_wake).await,
        1,
        "exactly one agent_queue row after race"
    );

    let _ = served.fence().fire("test over");
    let _ = served.stopped().await;
    common::drop_isolated_db(&db_url, pool).await;
}

/// P2 regression (Postgres): an idle tenant with `push.relayEnabled = false`
/// must not acquire or renew a `push-publisher` lease row; enabling the
/// setting acquires it, and disabling releases it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_tenant_holds_no_push_publisher_lease_when_disabled_and_tracks_toggle() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };
    let dir = tempfile::tempdir().expect("tempdir");
    let tenant = "p2-push-lease-toggle";

    let mut served = serve_tenant(
        pool.clone(),
        tenant,
        dir.path(),
        "p2-holder-push",
        lease_timing(),
        keyring(),
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("serve idle tenant");

    let count_push_lease_rows = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*)::bigint FROM lease WHERE tenant_id = $1 AND scope = $2",
        )
        .bind(tenant)
        .bind(intent_services::PUSH_PUBLISHER_LEASE_SCOPE)
        .fetch_one(&pool)
        .await
        .expect("count push-publisher lease rows")
    };
    let count_held_push_lease = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*)::bigint FROM lease \
             WHERE tenant_id = $1 AND scope = $2 \
             AND lease_id IS NOT NULL AND expires_at > clock_timestamp()",
        )
        .bind(tenant)
        .bind(intent_services::PUSH_PUBLISHER_LEASE_SCOPE)
        .fetch_one(&pool)
        .await
        .expect("count held push-publisher lease")
    };

    // timing-guard: negative path: allow startup loops to settle and confirm no push lease row is inserted
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        count_push_lease_rows().await,
        0,
        "idle tenant with push.relayEnabled=false must not acquire push-publisher lease"
    );

    let registry = served
        .services()
        .settings_registry()
        .expect("tenant settings registry");
    registry
        .apply(&[("push.relayEnabled".into(), json!(true))])
        .expect("enable push relay");

    tokio::time::timeout(test_timeout(Duration::from_secs(10)), async {
        while count_held_push_lease().await != 1 {
            // timing-guard: poll until push publisher acquires its lease in Postgres
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("push-publisher lease acquired after enabling push.relayEnabled");

    registry
        .apply(&[("push.relayEnabled".into(), json!(false))])
        .expect("disable push relay");

    tokio::time::timeout(test_timeout(Duration::from_secs(10)), async {
        while count_held_push_lease().await != 0 {
            // timing-guard: poll until push publisher releases its lease in Postgres
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("push-publisher lease released after disabling push.relayEnabled");

    let _ = served.fence().fire("test over");
    let _ = served.stopped().await;
    common::drop_isolated_db(&db_url, pool).await;
}
