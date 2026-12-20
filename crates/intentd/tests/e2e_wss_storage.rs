//! WSS end-to-end test for `storage.*` (PROTOCOL §5.61):
//! - `storage.scan` + `storage.status` over real TLS + bearer-auth WSS
//! - Prioritized classification: OS temp (Tier 1), untracked build artifact in
//!   dirty archived workspace (Tier 3), git-tracked `build/` protected, active
//!   workspace protected
//! - Consumption rate + exhaustion prediction from persisted `disk_space_sample`
//! - `storage.delete` removes item on disk, logs audit entry, updates inventory
//! - `storage.runCleanup` dryRun + live pass

#![cfg(unix)]

use crate::common;

use std::net::Ipv4Addr;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use intent_core::{
    now_iso, AgentId, AgentSession, AgentStatus, Result as CoreResult, Workspace, WorkspaceApi,
    WorkspaceId, WorkspaceStatus,
};
use intent_services::{EventBus, Services, SettingsRegistry};
use intent_store::Store;
use intent_transport::{
    ensure_tls_certificate, AsyncTokenStore, TokenStore, WsApiServer, WsOptions,
};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

use common::TlsWs;

const TOKEN: &str = "abababababababababababababababababababababababababababababababab";

#[derive(Default)]
struct MemTokenStore(Mutex<Option<String>>);

impl TokenStore for MemTokenStore {
    fn load_token(&self) -> Option<String> {
        self.0.lock().unwrap().clone()
    }
    fn store_token(&self, token: &str) -> CoreResult<()> {
        *self.0.lock().unwrap() = Some(token.to_string());
        Ok(())
    }
}

#[derive(Debug)]
struct PinnedVerifier {
    fingerprint: String,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for PinnedVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let fp = Sha256::digest(end_entity.as_ref())
            .iter()
            .map(|b| format!("{b:02X}"))
            .collect::<Vec<_>>()
            .join(":");
        if fp == self.fingerprint {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::General("fingerprint mismatch".into()))
        }
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

fn client_config(fingerprint: &str) -> Arc<ClientConfig> {
    let provider = Arc::new(intent_transport::ring_crypto_provider());
    let config = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(PinnedVerifier {
            fingerprint: fingerprint.to_string(),
            provider,
        }))
        .with_no_client_auth();
    Arc::new(config)
}

fn git_init_commit(repo: &Path) {
    std::fs::create_dir_all(repo).expect("mkdir repo");
    for args in [
        vec!["init", "-q"],
        vec!["config", "user.email", "test@intent.local"],
        vec!["config", "user.name", "Test"],
    ] {
        assert!(Command::new("git")
            .arg("-C")
            .arg(repo)
            .args(args)
            .status()
            .expect("git")
            .success());
    }
    // Create a git-tracked `build/` directory that MUST be protected.
    let tracked_build = repo.join("build");
    std::fs::create_dir_all(&tracked_build).expect("mkdir tracked build");
    std::fs::write(tracked_build.join("tracked.txt"), vec![b'T'; 128 * 1024]).expect("write");
    std::fs::write(repo.join(".gitignore"), "target/\n").expect("gitignore");
    assert!(Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(["add", "."])
        .status()
        .expect("git add")
        .success());
    assert!(Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(["commit", "-q", "-m", "initial"])
        .status()
        .expect("git commit")
        .success());
}

#[cfg(unix)]
fn set_mtime_hours_ago(path: &Path, hours: u64) {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        .saturating_sub(hours * 3600);
    let ts = libc::timespec {
        tv_sec: secs.cast_signed(),
        tv_nsec: 0,
    };
    let times = [ts, ts];
    let c_path = std::ffi::CString::new(path.to_string_lossy().as_bytes()).unwrap();
    unsafe {
        libc::utimensat(libc::AT_FDCWD, c_path.as_ptr(), times.as_ptr(), 0);
    }
}

#[cfg(not(unix))]
fn set_mtime_hours_ago(path: &Path, hours: u64) {
    let target = std::time::SystemTime::now()
        .checked_sub(Duration::from_secs(hours * 3600))
        .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
    if let Ok(file) = std::fs::File::options().write(true).open(path) {
        let _ = file.set_modified(target);
    }
}

async fn rpc(ws: &mut TlsWs, id: u64, method: &str, params: Value) -> Value {
    let req = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    });
    ws.send(Message::Text(req.to_string().into()))
        .await
        .expect("send");
    loop {
        let frame = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(15)),
            ws.next(),
        )
        .await
        .expect("rpc timeout")
        .expect("ws stream")
        .expect("ws frame");
        let Message::Text(txt) = frame else { continue };
        let parsed: Value = serde_json::from_str(&txt).expect("json");
        if parsed.get("id").and_then(Value::as_u64) == Some(id) {
            return parsed;
        }
    }
}

#[tokio::test]
async fn e2e_wss_storage_scan_rate_and_safe_delete() {
    let tmp = common::test_tempdir("intentd-storage-e2e-");
    let dir = tmp.path().to_path_buf();
    let store = Store::open(&dir.join("intentd.db")).await.expect("store");
    let bus = EventBus::new(store.clone());

    let workspaces_root = dir.join("workspaces");
    let fake_tmp = dir.join("fake-tmp");
    std::fs::create_dir_all(&workspaces_root).expect("mkdir ws root");
    std::fs::create_dir_all(&fake_tmp).expect("mkdir fake tmp");

    // 1. Stale Intent OS temp dir (Tier 1)
    let stale_tmp = fake_tmp.join("intentd-codex-home-stale1");
    std::fs::create_dir_all(&stale_tmp).expect("mkdir stale tmp");
    std::fs::write(stale_tmp.join("cache.bin"), vec![0x11; 32 * 1024]).expect("write tmp");
    set_mtime_hours_ago(&stale_tmp, 3);

    // 2. Archived workspace with uncommitted edits (must keep workspace, expose untracked target/, protect tracked build/)
    let old_ts = (chrono::Utc::now() - chrono::Duration::days(5)).to_rfc3339();
    let archived_id = WorkspaceId::from("archived-dirty-ws");
    let archived_repo = workspaces_root.join(archived_id.as_str()).join("repo");
    git_init_commit(&archived_repo);
    std::fs::write(archived_repo.join("uncommitted.rs"), "// dirty work").expect("dirty file");
    let untracked_target = archived_repo.join("target");
    std::fs::create_dir_all(&untracked_target).expect("mkdir target");
    std::fs::write(
        untracked_target.join("artifact.bin"),
        vec![0x22; 256 * 1024],
    )
    .expect("write target");
    store
        .insert_workspace(&Workspace {
            id: archived_id.clone(),
            title: "Archived Dirty".into(),
            status: WorkspaceStatus::Archived,
            archived: true,
            archived_at: Some(old_ts.clone()),
            repository_owner: Some("intent-hq".into()),
            repository_name: Some("intent".into()),
            worktree_path: Some(archived_repo.to_string_lossy().into_owned()),
            created_at: old_ts.clone(),
            updated_at: old_ts.clone(),
            last_activity: Some(old_ts.clone()),
            ..Default::default()
        })
        .await
        .expect("insert archived");

    // 2b. Script output and retired agent logs belonging to the archived workspace.
    let data_dir = dir.join("data");
    let script_out_ws = data_dir.join("script-output").join(archived_id.as_str());
    std::fs::create_dir_all(&script_out_ws).expect("mkdir script output");
    std::fs::write(script_out_ws.join("build.log"), vec![b'L'; 16 * 1024]).expect("write log");
    set_mtime_hours_ago(&script_out_ws, 3);

    let retired_agent_id = AgentId::from("agt-archived-worker");
    store
        .insert_agent_session(&AgentSession {
            id: retired_agent_id.clone(),
            workspace_id: archived_id.clone(),
            name: "Archived Worker".into(),
            status: AgentStatus::Idle,
            is_active: false,
            retired_at: Some(old_ts.clone()),
            created_at: old_ts.clone(),
            updated_at: old_ts.clone(),
            ..Default::default()
        })
        .await
        .expect("insert retired agent");
    let agent_log_dir = data_dir.join("agent-logs").join(retired_agent_id.as_str());
    std::fs::create_dir_all(&agent_log_dir).expect("mkdir agent logs");
    std::fs::write(agent_log_dir.join("2025-01-01.log"), vec![b'E'; 16 * 1024])
        .expect("write agent log");
    set_mtime_hours_ago(&agent_log_dir, 48);

    // 2c. Plain-folder archived workspace (no git repo targeted -> repository must be null).
    let plain_ws_id = WorkspaceId::from("plain-notes-ws");
    let plain_tool_outputs = workspaces_root
        .join(plain_ws_id.as_str())
        .join("tool-outputs");
    std::fs::create_dir_all(&plain_tool_outputs).expect("mkdir plain tool-outputs");
    std::fs::write(plain_tool_outputs.join("dump.txt"), vec![b'P'; 16 * 1024])
        .expect("write plain output");
    store
        .insert_workspace(&Workspace {
            id: plain_ws_id.clone(),
            title: "Plain Notes".into(),
            status: WorkspaceStatus::Archived,
            archived: true,
            archived_at: Some(old_ts.clone()),
            plain_folder: true,
            repository_path: Some("/tmp/plain-notes".into()),
            created_at: old_ts.clone(),
            updated_at: old_ts.clone(),
            last_activity: Some(old_ts.clone()),
            ..Default::default()
        })
        .await
        .expect("insert plain workspace");

    // 2d. Retired workspace with residual script output (must still resolve title & repo).
    let retired_ws_id = WorkspaceId::from("retired-demo-ws");
    let retired_script_out = data_dir.join("script-output").join(retired_ws_id.as_str());
    std::fs::create_dir_all(&retired_script_out).expect("mkdir retired script output");
    std::fs::write(retired_script_out.join("run.log"), vec![b'R'; 16 * 1024])
        .expect("write retired log");
    set_mtime_hours_ago(&retired_script_out, 5);
    store
        .insert_workspace(&Workspace {
            id: retired_ws_id.clone(),
            title: "Retired Demo".into(),
            status: WorkspaceStatus::Archived,
            archived: true,
            archived_at: Some(old_ts.clone()),
            retired_at: Some(old_ts.clone()),
            repository_owner: Some("acme".into()),
            repository_name: Some("retired-svc".into()),
            created_at: old_ts.clone(),
            updated_at: old_ts.clone(),
            last_activity: Some(old_ts.clone()),
            ..Default::default()
        })
        .await
        .expect("insert retired workspace");

    // 2e. Orphaned workspace on disk (no DB row) with git remote origin -> repository detected from disk.
    let orphan_repo = workspaces_root.join("orphan-disk-ws").join("orphan-app");
    git_init_commit(&orphan_repo);
    assert!(Command::new("git")
        .arg("-C")
        .arg(&orphan_repo)
        .args([
            "remote",
            "add",
            "origin",
            "https://github.com/acme/orphan-app.git",
        ])
        .status()
        .expect("git remote add")
        .success());
    let orphan_target = orphan_repo.join("target");
    std::fs::create_dir_all(&orphan_target).expect("mkdir orphan target");
    std::fs::write(orphan_target.join("out.bin"), vec![0x44; 128 * 1024])
        .expect("write orphan target");

    // 2f. Orphaned local-only checkout with a multi-byte Unicode directory name (no .git suffix).
    let unicode_repo = workspaces_root.join("orphan-unicode-ws").join("日本語");
    git_init_commit(&unicode_repo);
    let unicode_target = unicode_repo.join("target");
    std::fs::create_dir_all(&unicode_target).expect("mkdir unicode target");
    std::fs::write(unicode_target.join("out.bin"), vec![0x55; 128 * 1024])
        .expect("write unicode target");

    // 3. Active workspace touched right now (must be completely protected)
    let active_id = WorkspaceId::from("active-recent-ws");
    let active_repo = workspaces_root.join(active_id.as_str()).join("repo");
    std::fs::create_dir_all(active_repo.join("target")).expect("mkdir active target");
    std::fs::write(
        active_repo.join("target/active.bin"),
        vec![0x33; 256 * 1024],
    )
    .expect("write active");
    let now_ts = now_iso();
    store
        .insert_workspace(&Workspace {
            id: active_id.clone(),
            title: "Active Work".into(),
            status: WorkspaceStatus::Active,
            worktree_path: Some(active_repo.to_string_lossy().into_owned()),
            created_at: now_ts.clone(),
            updated_at: now_ts.clone(),
            last_activity: Some(now_ts),
            ..Default::default()
        })
        .await
        .expect("insert active");

    // 3b. Idle workspace whose git checkout itself is named `build/` (must NOT
    //     be classified as a disposable build artifact!) and `.repo-cache/.evicted`
    //     recovery metadata (must NOT be classified as disposable trash!).
    let checkout_ws_id = WorkspaceId::from("idle-checkout-build-ws");
    let checkout_named_build = workspaces_root.join(checkout_ws_id.as_str()).join("build");
    git_init_commit(&checkout_named_build);
    let old_build_ts = "2025-01-01T00:00:00Z".to_string();
    store
        .insert_workspace(&Workspace {
            id: checkout_ws_id.clone(),
            title: "Build Repo".into(),
            status: WorkspaceStatus::Active,
            worktree_path: Some(checkout_named_build.to_string_lossy().into_owned()),
            created_at: old_build_ts.clone(),
            updated_at: old_build_ts.clone(),
            last_activity: Some(old_build_ts),
            ..Default::default()
        })
        .await
        .expect("insert checkout-named-build ws");

    let cache_root = intent_git::repo_cache::cache_root_for(&workspaces_root);
    let evicted_root = cache_root.join(".evicted");
    let evicted_meta = evicted_root.join("owner");
    std::fs::create_dir_all(&evicted_meta).expect("mkdir .evicted");
    let evicted_file = evicted_meta.join("repo");
    std::fs::write(&evicted_file, vec![b'x'; 16 * 1024]).expect("write .evicted record");
    set_mtime_hours_ago(&evicted_root, 3);

    // 4. Seed disk-space samples showing 1 GiB/hour consumption rate.
    let now = chrono::Utc::now();
    for i in (0..4).rev() {
        let ts = (now - chrono::Duration::minutes(i * 15)).to_rfc3339();
        let avail = 20u64 * 1024 * 1024 * 1024 - (3 - i.cast_unsigned()) * 256 * 1024 * 1024;
        store
            .record_disk_space_sample(&ts, avail, 100 * 1024 * 1024 * 1024, Some("/"))
            .await
            .expect("seed sample");
    }

    let registry = Arc::new(SettingsRegistry::load(dir.join("config.toml")).expect("registry"));
    let services = Arc::new(
        Services::new_isolated(store)
            .with_workspaces_root(workspaces_root)
            .with_script_output_dir(&data_dir)
            .with_settings_registry(registry)
            .with_storage_temp_roots(vec![fake_tmp])
            .with_event_bus(bus.clone()),
    );
    let api: Arc<dyn WorkspaceApi> = services.clone();
    let tls = ensure_tls_certificate(&dir).expect("cert");
    let token_store_inner = Arc::new(MemTokenStore::default());
    token_store_inner.store_token(TOKEN).unwrap();
    let token_store = Arc::new(AsyncTokenStore::new(token_store_inner));
    let opts = WsOptions {
        base_port: 0,
        bind_addresses: vec![Ipv4Addr::LOCALHOST.into()],
        ..Default::default()
    };
    let ws_srv = WsApiServer::new(api, bus, &tls, &token_store, opts, None).expect("server");
    let cfg = client_config(&tls.fingerprint256);
    let port = ws_srv.start().await.expect("start");

    let url = format!("wss://localhost:{port}/ws?token={TOKEN}");
    let mut ws = common::wss_connect_with_retry(port, cfg, &url).await;

    // Trigger scan and poll until scan completes.
    let scan_reply = rpc(&mut ws, 1, "storage.scan", json!({ "force": true })).await;
    assert!(scan_reply.get("error").is_none(), "scan err: {scan_reply}");

    let mut status = Value::Null;
    for attempt in 0..40 {
        let resp = rpc(
            &mut ws,
            10 + attempt,
            "storage.status",
            json!({ "rangeHours": 24 }),
        )
        .await;
        assert!(resp.get("error").is_none(), "status err: {resp}");
        let res = resp["result"].clone();
        if res["inventory"]["scannedAt"].is_string() && res["inventory"]["scanning"] == json!(false)
        {
            status = res;
            break;
        }
        // timing-guard: poll interval while waiting for the background storage scan to complete
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        status["inventory"]["scannedAt"].is_string(),
        "scan did not finish: {status}"
    );

    // Verify rate & history.
    assert_eq!(status["history"].as_array().unwrap().len(), 4);
    assert!(
        status["rate"]["consumptionBytesPerSec"].as_f64().unwrap() > 100_000.0,
        "expected positive consumption rate: {status}"
    );
    assert!(status["rate"]["predictedTimeToFullSecs"].is_u64());

    // Verify safety protections & prioritization.
    let items = status["inventory"]["items"].as_array().unwrap();
    assert!(
        status["inventory"]["protectedDirtyCount"].as_u64().unwrap() >= 1,
        "dirty archived workspace must be protected"
    );
    assert!(
        status["inventory"]["protectedTrackedCount"]
            .as_u64()
            .unwrap()
            >= 1,
        "git-tracked build/ must be protected"
    );
    assert!(
        status["inventory"]["activeWorkspacesBytes"]
            .as_u64()
            .unwrap()
            > 0,
        "active workspace must be counted as protected active"
    );

    let tmp_item = items
        .iter()
        .find(|i| i["category"] == "os_temp")
        .expect("stale OS temp item should be listed in Tier 1");
    assert_eq!(tmp_item["tier"], 1);

    let target_item = items
        .iter()
        .find(|i| {
            i["category"] == "build_artifact"
                && i["artifactType"] == "target"
                && i["workspaceId"] == "archived-dirty-ws"
        })
        .expect("untracked target/ should be listed in Tier 3");
    assert_eq!(target_item["tier"], 3);
    assert_eq!(target_item["workspaceTitle"], "Archived Dirty");
    assert_eq!(target_item["repository"], "intent-hq/intent");

    let script_out_item = items
        .iter()
        .find(|i| {
            i["category"] == "daemon_script_output" && i["workspaceId"] == "archived-dirty-ws"
        })
        .expect("script output for archived workspace should be listed");
    assert_eq!(script_out_item["workspaceTitle"], "Archived Dirty");
    assert_eq!(script_out_item["repository"], "intent-hq/intent");

    let retired_script_item = items
        .iter()
        .find(|i| i["category"] == "daemon_script_output" && i["workspaceId"] == "retired-demo-ws")
        .expect("script output for retired workspace should resolve metadata");
    assert_eq!(retired_script_item["workspaceTitle"], "Retired Demo");
    assert_eq!(retired_script_item["repository"], "acme/retired-svc");

    let agent_log_item = items
        .iter()
        .find(|i| i["category"] == "daemon_agent_logs" && i["workspaceId"] == "archived-dirty-ws")
        .expect("retired agent logs should map back to workspace and repo");
    assert_eq!(agent_log_item["workspaceTitle"], "Archived Dirty");
    assert_eq!(agent_log_item["repository"], "intent-hq/intent");

    let plain_item = items
        .iter()
        .find(|i| i["category"] == "tool_outputs" && i["workspaceId"] == "plain-notes-ws")
        .expect("plain-folder workspace tool-outputs should be listed");
    assert_eq!(plain_item["workspaceTitle"], "Plain Notes");
    assert!(
        plain_item["repository"].is_null(),
        "plain-folder workspace must not report a git repository: {plain_item}"
    );

    let orphan_target_item = items
        .iter()
        .find(|i| {
            i["category"] == "build_artifact"
                && i["path"]
                    .as_str()
                    .is_some_and(|p| p.contains("orphan-disk-ws"))
        })
        .expect("orphaned workspace target/ should be listed");
    assert!(orphan_target_item["workspaceTitle"].is_null());
    assert_eq!(orphan_target_item["repository"], "acme/orphan-app");

    let unicode_target_item = items
        .iter()
        .find(|i| {
            i["category"] == "build_artifact"
                && i["path"]
                    .as_str()
                    .is_some_and(|p| p.contains("orphan-unicode-ws"))
        })
        .expect("orphaned Unicode workspace target/ should be listed");
    assert_eq!(unicode_target_item["repository"], "日本語");

    // Ensure tracked build/ and active workspace target/ are NOT in the list.
    assert!(
        !items
            .iter()
            .any(|i| i["path"].as_str().unwrap().contains("active-recent-ws")),
        "active workspace must never be listed"
    );
    assert!(
        !items.iter().any(|i| i["artifactType"] == "build"),
        "git-tracked build/ and checkout named build/ must never be listed"
    );
    assert!(
        !items
            .iter()
            .any(|i| i["path"].as_str().unwrap().contains(".evicted")),
        ".repo-cache/.evicted recovery metadata must never be listed as trash"
    );

    // Verify server-side category and limit filtering on storage.status.
    let ba_only = rpc(
        &mut ws,
        96,
        "storage.status",
        json!({ "rangeHours": 24, "category": "build_artifact" }),
    )
    .await;
    assert!(
        ba_only.get("error").is_none(),
        "category filter err: {ba_only}"
    );
    let ba_items = ba_only["result"]["inventory"]["items"].as_array().unwrap();
    assert!(
        ba_items.len() >= 3,
        "expected build_artifact items: {ba_items:?}"
    );
    assert!(
        ba_items.iter().all(|i| i["category"] == "build_artifact"),
        "category filter must return only build_artifact items: {ba_items:?}"
    );
    assert_eq!(
        ba_only["result"]["inventory"]["byCategory"], status["inventory"]["byCategory"],
        "byCategory must remain full-inventory totals when filtered"
    );

    let ba_limited = rpc(
        &mut ws,
        97,
        "storage.status",
        json!({ "rangeHours": 24, "category": "build_artifact", "limit": 1 }),
    )
    .await;
    assert!(
        ba_limited.get("error").is_none(),
        "limit filter err: {ba_limited}"
    );
    assert_eq!(
        ba_limited["result"]["inventory"]["items"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let bad_limit = rpc(&mut ws, 98, "storage.status", json!({ "limit": 0 })).await;
    assert!(
        bad_limit.get("error").is_some(),
        "limit 0 must fail validation: {bad_limit}"
    );

    // Dry-run cleanup should not delete anything.
    let dry = rpc(
        &mut ws,
        100,
        "storage.runCleanup",
        json!({ "dryRun": true }),
    )
    .await;
    assert_eq!(dry["result"]["dryRun"], true);
    assert!(untracked_target.exists());
    assert!(stale_tmp.exists());

    // Manual delete of Tier 1 OS temp + Tier 3 untracked target/.
    let del_ids = vec![
        tmp_item["id"].as_str().unwrap().to_string(),
        target_item["id"].as_str().unwrap().to_string(),
    ];
    let del = rpc(
        &mut ws,
        101,
        "storage.delete",
        json!({ "itemIds": del_ids }),
    )
    .await;
    assert!(del.get("error").is_none(), "delete err: {del}");
    assert_eq!(del["result"]["deleted"].as_array().unwrap().len(), 2);
    assert!(!stale_tmp.exists(), "stale OS temp dir should be deleted");
    assert!(
        !untracked_target.exists(),
        "untracked target/ should be deleted"
    );
    assert!(
        archived_repo.join("uncommitted.rs").exists(),
        "dirty workspace source file must stay untouched"
    );
    assert!(
        archived_repo.join("build/tracked.txt").exists(),
        "git-tracked build/ file must stay untouched"
    );

    // Verify cleanup log appears in storage.status.
    let after = rpc(&mut ws, 102, "storage.status", json!({})).await;
    assert_eq!(
        after["result"]["recentCleanups"].as_array().unwrap().len(),
        2
    );

    // Verify new storage.* settings exist and default autoCleanupEnabled to false.
    let s_get = rpc(
        &mut ws,
        103,
        "settings.get",
        json!({ "path": "storage.autoCleanupEnabled" }),
    )
    .await;
    assert_eq!(s_get["result"]["value"], false);
}
