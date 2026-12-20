//! Service readiness contracts end to end over real PTYs and a real
//! loopback HTTP server (`scriptReadiness: 1`, intent-hq/intent#4256).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use intent_core::{
    ScriptCreateParams, ScriptMode, ScriptReadinessInput, WorkspaceApi, WorkspaceId,
};
use intent_services::feature_api::events::{EventBus, Subscription, SubscriptionFilter};
use intent_services::feature_api::test_support::fixtures::{workspace, TempDb};
use intent_services::feature_api::Services;
use intent_store::Store;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Liveness bound for event waits; scaled for slow runners.
fn liveness() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(60))
}

struct Harness {
    _tmp: TempDb,
    services: Services,
    bus: EventBus,
    store: Store,
    ws: WorkspaceId,
}

async fn harness() -> Harness {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store.insert_workspace(&workspace(&ws)).await.expect("ws");
    let bus = EventBus::new(store.clone());
    let services = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()))
        .with_event_bus(bus.clone());
    Harness {
        _tmp: tmp,
        services,
        bus,
        store,
        ws,
    }
}

fn subscribe(h: &Harness) -> Subscription {
    h.bus.subscribe(SubscriptionFilter {
        event_types: vec!["script:state".to_string()],
        workspace_id: Some(h.ws.0.clone()),
        ..Default::default()
    })
}

async fn create(
    h: &Harness,
    command: &str,
    mode: ScriptMode,
    readiness: Option<ScriptReadinessInput>,
    script_id: Option<String>,
) -> intent_core::Result<Value> {
    h.services
        .script_create(
            h.ws.clone(),
            ScriptCreateParams {
                name: "svc".into(),
                command: command.into(),
                mode,
                script_id,
                readiness,
                ..Default::default()
            },
        )
        .await
}

/// Collect `script:state` events until one satisfies `pred`.
async fn until_state(sub: &mut Subscription, seen: &mut Vec<Value>, pred: impl Fn(&Value) -> bool) {
    let deadline = tokio::time::Instant::now() + liveness();
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let batch = tokio::time::timeout(remaining, sub.recv())
            .await
            .unwrap_or_else(|_| panic!("no matching script:state; seen {seen:#?}"))
            .expect("subscription open");
        for ev in &batch {
            let v = serde_json::to_value(ev).expect("serialize");
            let data = v["data"].clone();
            seen.push(data.clone());
            if pred(&data) {
                return;
            }
        }
    }
}

async fn status(h: &Harness, id: &str) -> Value {
    h.services
        .script_status(h.ws.clone(), id.to_owned())
        .await
        .expect("status")
}

#[intent_test_macros::daemon_test(flavor = "multi_thread", worker_threads = 4)]
async fn ready_pattern_latches_per_attempt_and_resets_on_restart_and_stop() {
    let h = harness().await;
    let mut sub = subscribe(&h);
    let command =
        "printf 'booting\\n'; sleep 1; printf '\\033[32mREA\\033[0mDY on port\\n'; sleep 3600";
    let created = create(
        &h,
        command,
        ScriptMode::Service,
        Some(ScriptReadinessInput::ReadyPattern("READY on port".into())),
        None,
    )
    .await
    .expect("create");
    assert_eq!(created["readyPattern"], "READY on port");
    assert!(created.get("healthUrl").is_none());
    let id = created["id"].as_str().unwrap().to_owned();

    let idle = status(&h, &id).await;
    assert_eq!(idle["ready"], false);
    assert_eq!(idle["readiness"], serde_json::json!({ "state": "idle" }));

    h.services
        .script_start(h.ws.clone(), id.clone())
        .await
        .expect("start");
    let mut seen = Vec::new();
    until_state(&mut sub, &mut seen, |d| d["ready"] == true).await;
    let running = seen
        .iter()
        .find(|d| d["status"] == "running")
        .expect("a running snapshot before ready");
    assert_eq!(running["ready"], false);
    assert_eq!(running["readiness"]["state"], "pending");
    let ready = status(&h, &id).await;
    assert_eq!(ready["ready"], true);
    assert_eq!(ready["status"], "running");
    assert_eq!(ready["readiness"]["state"], "ready");
    assert!(ready["readiness"]["checkedAt"].is_string());
    assert!(ready["readiness"].get("lastStatus").is_none());
    assert!(ready["readiness"].get("lastError").is_none());

    // A repeated start is a no-op and keeps readiness.
    h.services
        .script_start(h.ws.clone(), id.clone())
        .await
        .expect("start again");
    assert_eq!(status(&h, &id).await["ready"], true);

    // Restart resets before the new attempt passes on its own output.
    seen.clear();
    h.services
        .script_restart(h.ws.clone(), id.clone())
        .await
        .expect("restart");
    until_state(&mut sub, &mut seen, |d| d["ready"] == true).await;
    let first_reset = seen
        .iter()
        .position(|d| d["ready"] == false)
        .expect("a reset snapshot");
    let ready_at = seen.iter().position(|d| d["ready"] == true).unwrap();
    assert!(
        first_reset < ready_at,
        "reset precedes the new ready: {seen:#?}"
    );
    assert!(seen[..ready_at]
        .iter()
        .any(|d| d["status"] == "running" && d["readiness"]["state"] == "pending"));

    h.services
        .script_stop(h.ws.clone(), id.clone())
        .await
        .expect("stop");
    let stopped = status(&h, &id).await;
    assert_eq!(stopped["ready"], false);
    assert_eq!(stopped["readiness"], serde_json::json!({ "state": "idle" }));
}

#[intent_test_macros::daemon_test(flavor = "multi_thread", worker_threads = 4)]
async fn previous_attempt_scrollback_never_satisfies_the_next_attempt() {
    let h = harness().await;
    let mut sub = subscribe(&h);
    // The ready line prints only on the first run (a marker file gates it).
    let marker = tempfile::NamedTempFile::new().unwrap().into_temp_path();
    let marker = marker.to_str().unwrap().to_owned();
    std::fs::remove_file(&marker).ok();
    let command =
        format!("if [ ! -e '{marker}' ]; then touch '{marker}'; printf 'READY\\n'; fi; sleep 3600");
    let id = create(
        &h,
        &command,
        ScriptMode::Service,
        Some(ScriptReadinessInput::ReadyPattern("READY".into())),
        None,
    )
    .await
    .expect("create")["id"]
        .as_str()
        .unwrap()
        .to_owned();
    h.services
        .script_start(h.ws.clone(), id.clone())
        .await
        .expect("start");
    let mut seen = Vec::new();
    until_state(&mut sub, &mut seen, |d| d["ready"] == true).await;
    h.services
        .script_restart(h.ws.clone(), id.clone())
        .await
        .expect("restart");
    seen.clear();
    until_state(&mut sub, &mut seen, |d| d["status"] == "running").await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let st = status(&h, &id).await;
    assert_eq!(st["status"], "running");
    assert_eq!(st["ready"], false, "old scrollback must not count: {st}");
    assert_eq!(st["readiness"]["state"], "pending");
    h.services
        .script_stop(h.ws.clone(), id)
        .await
        .expect("stop");
    std::fs::remove_file(&marker).ok();
}

/// A loopback server answering `503` to the first `failures` requests and
/// `204` after; records the request lines it saw.
async fn flaky_server(failures: usize) -> (u16, Arc<std::sync::Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let count = Arc::new(AtomicUsize::new(0));
    let log = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            log.lock()
                .unwrap()
                .push(req.lines().next().unwrap_or_default().to_owned());
            let reply: &[u8] = if count.fetch_add(1, Ordering::SeqCst) < failures {
                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 6\r\n\r\nsecret"
            } else {
                b"HTTP/1.1 204 No Content\r\n\r\n"
            };
            let _ = sock.write_all(reply).await;
        }
    });
    (port, seen)
}

#[intent_test_macros::daemon_test(flavor = "multi_thread", worker_threads = 4)]
async fn relative_health_url_waits_for_url_then_for_2xx() {
    let h = harness().await;
    let mut sub = subscribe(&h);
    let (port, requests) = flaky_server(2).await;
    // The URL appears only after a delay: no request may go out before it.
    let command = format!("sleep 1; printf 'Local: http://127.0.0.1:{port}/app\\n'; sleep 3600");
    let id = create(
        &h,
        &command,
        ScriptMode::Service,
        Some(ScriptReadinessInput::HealthUrl("/healthz?probe=1".into())),
        None,
    )
    .await
    .expect("create")["id"]
        .as_str()
        .unwrap()
        .to_owned();
    h.services
        .script_start(h.ws.clone(), id.clone())
        .await
        .expect("start");
    let mut seen = Vec::new();
    until_state(&mut sub, &mut seen, |d| d["status"] == "running").await;
    let early = status(&h, &id).await;
    assert_eq!(early["ready"], false);
    assert_eq!(
        early["readiness"],
        serde_json::json!({ "state": "pending" })
    );

    let mut saw_503 = false;
    let deadline = tokio::time::Instant::now() + liveness();
    loop {
        let st = status(&h, &id).await;
        if st["readiness"]["lastStatus"] == 503 {
            assert_eq!(st["readiness"]["lastError"], "http-status");
            assert_eq!(st["ready"], false);
            assert!(
                st["detectedUrl"].is_string(),
                "a request implies a detected URL"
            );
            assert!(!st.to_string().contains("secret"), "body leaked: {st}");
            saw_503 = true;
        }
        if st["ready"] == true {
            assert_eq!(st["readiness"]["lastStatus"], 204);
            assert!(st["readiness"].get("lastError").is_none());
            assert!(st["readiness"]["checkedAt"].is_string());
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "never ready: {st}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(saw_503, "the 503 attempts were observable before success");
    let lines = requests.lock().unwrap().clone();
    assert_eq!(lines.len(), 3, "checks stop at success: {lines:?}");
    assert!(lines.iter().all(|l| l == "GET /healthz?probe=1 HTTP/1.1"));
    // Success was published as an event and status agrees.
    until_state(&mut sub, &mut seen, |d| d["ready"] == true).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        requests.lock().unwrap().len(),
        3,
        "no polling after the latch"
    );

    h.services
        .script_stop(h.ws.clone(), id.clone())
        .await
        .expect("stop");
    assert_eq!(status(&h, &id).await["readiness"]["state"], "idle");
}

#[intent_test_macros::daemon_test(flavor = "multi_thread", worker_threads = 4)]
async fn scripts_without_a_contract_keep_the_old_shape() {
    let h = harness().await;
    let created = create(&h, "sleep 3600", ScriptMode::Service, None, None)
        .await
        .expect("create");
    for key in ["healthUrl", "readyPattern"] {
        assert!(created.get(key).is_none(), "{key} in {created}");
    }
    let id = created["id"].as_str().unwrap().to_owned();
    h.services
        .script_start(h.ws.clone(), id.clone())
        .await
        .expect("start");
    let st = status(&h, &id).await;
    assert!(
        st.get("ready").is_none() && st.get("readiness").is_none(),
        "{st}"
    );
    let list = h.services.script_list(h.ws.clone()).await.expect("list");
    let row = list["scripts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == id.as_str())
        .unwrap()
        .clone();
    assert!(row["runtime"].get("ready").is_none(), "{row}");
    h.services
        .script_stop(h.ws.clone(), id)
        .await
        .expect("stop");
}

#[intent_test_macros::daemon_test]
async fn readiness_options_are_validated_before_anything_changes() {
    let h = harness().await;
    let pattern = || Some(ScriptReadinessInput::ReadyPattern("up".into()));
    let err =
        |r: intent_core::Result<Value>| matches!(r, Err(intent_core::Error::InvalidParams(_)));
    assert!(err(create(
        &h,
        "make",
        ScriptMode::Command,
        pattern(),
        None
    )
    .await));
    assert!(err(create(
        &h,
        "x",
        ScriptMode::Service,
        Some(ScriptReadinessInput::HealthUrl(
            "http://192.168.1.2/".into()
        )),
        None
    )
    .await));
    assert!(err(create(
        &h,
        "x",
        ScriptMode::Service,
        Some(ScriptReadinessInput::ReadyPattern("a\nb".into())),
        None
    )
    .await));
    assert!(err(create(
        &h,
        "x",
        ScriptMode::Service,
        Some(ScriptReadinessInput::Clear),
        Some("missing".into())
    )
    .await));

    let id = create(
        &h,
        "x",
        ScriptMode::Service,
        pattern(),
        Some("svc-1".into()),
    )
    .await
    .expect("create")["id"]
        .as_str()
        .unwrap()
        .to_owned();
    // An old-client upsert (no readiness input) keeps the contract.
    let kept = create(&h, "y", ScriptMode::Service, None, Some(id.clone()))
        .await
        .expect("upsert");
    assert_eq!(kept["readyPattern"], "up");
    // Switching to command mode needs an explicit clear; nothing is written.
    assert!(err(create(
        &h,
        "y",
        ScriptMode::Command,
        None,
        Some(id.clone())
    )
    .await));
    let stored = h
        .store
        .get_script_in_workspace(&h.ws, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.ready_pattern.as_deref(), Some("up"));
    assert_eq!(stored.command, "y");
    // Providing the other field replaces it.
    let replaced = create(
        &h,
        "y",
        ScriptMode::Service,
        Some(ScriptReadinessInput::HealthUrl("/health".into())),
        Some(id.clone()),
    )
    .await
    .expect("replace");
    assert_eq!(replaced["healthUrl"], "/health");
    assert!(replaced.get("readyPattern").is_none());
    let stored = h
        .store
        .get_script_in_workspace(&h.ws, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.health_url.as_deref(), Some("/health"));
    assert_eq!(stored.ready_pattern, None);
    // Clear, then the switch to command mode is allowed.
    let cleared = create(
        &h,
        "y",
        ScriptMode::Command,
        Some(ScriptReadinessInput::Clear),
        Some(id.clone()),
    )
    .await
    .expect("clear");
    assert!(cleared.get("healthUrl").is_none());
    let st = status(&h, &id).await;
    assert!(st.get("ready").is_none(), "{st}");
}
