//! Integration & E2E tests for PR 5b: unified SSRF egress guard for clone URLs,
//! redirects, and `app.network.fetch` on self-hosted orchestrators and cloud
//! tenants, with operator allow-list (`INTENTD_EGRESS_ALLOWLIST`) and
//! DNS-rebinding protection.

#![cfg(unix)]

#[cfg(feature = "postgres")]
mod common;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use intent_core::{
    EgressAllowlist, EgressPolicy, Error, TenantKind, WorkspaceApi as _, EGRESS_ALLOWLIST_ENV,
};
use intent_git::egress_proxy::{validate_https_url_with_resolver, EgressProxy, ResolverFn};
use intent_services::{EventBus, Services};
use intent_transport::PrimaryReverseRegistry;
use tokio::net::TcpListener;

async fn sqlite_orchestrator(
    dir: &std::path::Path,
    name: &str,
    kind: TenantKind,
    allow: Option<&str>,
) -> Services {
    let root = dir.join(name);
    std::fs::create_dir_all(&root).unwrap();
    let store = intent_store::Store::open(&root.join("db.sqlite"))
        .await
        .unwrap();
    let bus = EventBus::new(store.clone());
    let reverse = Arc::new(PrimaryReverseRegistry::new());
    let allowlist = EgressAllowlist::parse(allow).unwrap();
    intent_app::compose(
        Services::new_isolated(store)
            .with_event_bus(bus)
            .with_reverse_dispatch(reverse)
            .with_workspaces_root(root.join("workspaces"))
            .with_orchestrator_mode(true)
            .with_orchestrator_allow_head_execution(true)
            .with_egress_allowlist(allowlist)
            .with_tenant_kind(kind),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn orchestrator_egress_policy_blocks_private_and_metadata_clones_and_honors_allowlist() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Default self-hosted orchestrator: empty allowlist -> blocks private, loopback, metadata.
    let sh_default =
        sqlite_orchestrator(dir.path(), "sh-default", TenantKind::SelfHosted, None).await;
    assert!(sh_default.egress_policy().is_restricted());
    assert!(sh_default.egress_policy().allowlist().unwrap().is_empty());

    intent_core::with_caller(intent_core::Caller::Daemon, async {
        for bad_url in [
            "https://169.254.169.254/latest/meta-data",
            "https://[fd00:ec2::254]/latest/meta-data",
            "https://10.0.0.5/org/repo.git",
            "https://127.0.0.1/org/repo.git",
            "https://[::ffff:169.254.169.254]/org/repo.git",
            "http://github.com/org/repo.git",
            "https://user:pass@140.82.112.3/org/repo.git",
        ] {
            let err = sh_default
                .git_clone(
                    bad_url.into(),
                    dir.path().to_string_lossy().into_owned(),
                    None,
                    None,
                )
                .await
                .expect_err("default self-hosted orchestrator must refuse SSRF git.clone");
            match err {
                Error::OrchestratorMode(msg) => assert!(
                    msg.contains(EGRESS_ALLOWLIST_ENV),
                    "{bad_url}: refusal should name {EGRESS_ALLOWLIST_ENV}, got: {msg}"
                ),
                other => panic!("{bad_url}: expected Error::OrchestratorMode, got {other:?}"),
            }

            let warm_err = sh_default
                .repo_warm_cache(bad_url.into())
                .await
                .expect_err("default self-hosted orchestrator must refuse SSRF repo.warmCache");
            assert!(
                matches!(warm_err, Error::OrchestratorMode(_)),
                "{bad_url}: expected Error::OrchestratorMode from repo.warmCache, got {warm_err:?}"
            );
        }
    })
    .await;

    // 2. Self-hosted orchestrator with operator allowlist: permits allowlisted private forge
    //    CIDR/host while STILL hard-blocking cloud metadata endpoints.
    let sh_allow = sqlite_orchestrator(
        dir.path(),
        "sh-allow",
        TenantKind::SelfHosted,
        Some("ghe.corp.internal,10.20.0.0/16,169.254.0.0/16,fc00::/7"),
    )
    .await;
    let sh_policy = sh_allow.egress_policy();
    assert!(sh_policy
        .check_ip(Some("ghe.corp.internal"), "10.99.1.5".parse().unwrap())
        .is_ok());
    assert!(sh_policy
        .check_ip(Some("git.local"), "10.20.5.6".parse().unwrap())
        .is_ok());
    assert!(sh_policy
        .check_ip(Some("git.local"), "10.99.5.6".parse().unwrap())
        .is_err());
    // Cloud metadata remains unconditionally blocked even with overlapping CIDRs and hostnames.
    for meta in [
        "169.254.169.254",
        "169.254.170.2",
        "100.100.100.200",
        "fd00:ec2::254",
        "::ffff:169.254.169.254",
    ] {
        assert!(
            sh_policy
                .check_ip(Some("ghe.corp.internal"), meta.parse().unwrap())
                .is_err(),
            "cloud metadata {meta} must remain blocked even when allowlist overlaps"
        );
    }

    // 3. Cloud tenant ignores operator allowlist completely.
    let cloud = sqlite_orchestrator(
        dir.path(),
        "cloud-co",
        TenantKind::Cloud,
        Some("ghe.corp.internal,10.20.0.0/16"),
    )
    .await;
    assert!(cloud.egress_policy().allowlist().unwrap().is_empty());
    assert!(cloud
        .egress_policy()
        .check_ip(Some("ghe.corp.internal"), "10.20.5.6".parse().unwrap())
        .is_err());

    // 4. Desktop daemon (non-orchestrator) stays unrestricted.
    let desktop_root = dir.path().join("desktop");
    std::fs::create_dir_all(&desktop_root).unwrap();
    let store = intent_store::Store::open(&desktop_root.join("db.sqlite"))
        .await
        .unwrap();
    let desktop = Services::new_isolated(store);
    assert!(!desktop.egress_policy().is_restricted());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_git_clone_through_egress_proxy_blocks_loopback_and_dns_rebinding() {
    let sink = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let sink_port = sink.local_addr().unwrap().port();
    let accepted = Arc::new(AtomicUsize::new(0));
    let accepted_c = Arc::clone(&accepted);
    let sink_task = tokio::spawn(async move {
        while sink.accept().await.is_ok() {
            accepted_c.fetch_add(1, Ordering::SeqCst);
        }
    });

    // Simulate DNS rebinding: lookup 1 returns public IP, lookup 2 (when git connects
    // through EgressProxy) returns loopback 127.0.0.1.
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = Arc::clone(&calls);
    let resolver: ResolverFn = Arc::new(move |_host, port| {
        let n = calls_c.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if n == 0 {
                Ok(vec![SocketAddr::new(
                    IpAddr::V4(Ipv4Addr::new(140, 82, 112, 3)),
                    port,
                )])
            } else {
                Ok(vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)])
            }
        })
    });

    let policy = EgressPolicy::restricted_default();
    let rebind_url = format!("https://rebind.ssrf.test:{sink_port}/org/repo.git");
    validate_https_url_with_resolver(&rebind_url, &policy, &resolver)
        .await
        .expect("initial DNS resolution sees public IP");

    let proxy = EgressProxy::start_with_resolver(policy, resolver)
        .await
        .unwrap();
    let work = tempfile::tempdir().unwrap();
    let mut cmd = intent_git::git_command_tokio();
    proxy.configure_tokio_command(&mut cmd);
    cmd.env("GIT_TERMINAL_PROMPT", "0")
        .env("LC_ALL", "C")
        .args(["clone", "--quiet", "--"])
        .arg(&rebind_url)
        .arg(work.path().join("cloned"));

    let out = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(15)),
        cmd.output(),
    )
    .await
    .expect("git clone through egress proxy timed out")
    .expect("spawn git");

    assert!(
        !out.status.success(),
        "real git clone must fail when DNS rebinds to loopback"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("403"),
        "expected HTTP 403 from egress proxy in git stderr, got: {stderr}"
    );
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        0,
        "loopback sink must never receive a TCP connection on DNS rebinding"
    );
    sink_task.abort();
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_binary_validates_egress_allowlist_and_in_process_repos_enforces_ssrf() {
    use base64::Engine as _;
    use intentd_server::listen::{INSECURE_ENV, SOCKET_ENV, TLS_DIR_ENV, WS_PORT_ENV};
    use intentd_server::object_storage::{FS_DIR_ENV, ORCHESTRATOR_STORAGE_MODE_ENV};
    use intentd_server::repos::{
        InProcessReposConfig, InProcessReposTransport, ReposTransport as _,
    };

    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };

    let work = tempfile::tempdir().unwrap();
    let secrets_key_b64 = base64::engine::general_purpose::STANDARD.encode([0x51u8; 32]);

    // 1. Invalid INTENTD_EGRESS_ALLOWLIST fails startup closed before serving.
    let bad = std::process::Command::new(env!("CARGO_BIN_EXE_intentd-server"))
        .env("INTENTD_POSTGRES_URL", &db_url)
        .env("INTENTD_SECRETS_KEY", &secrets_key_b64)
        .env("INTENTD_SECRETS_KEY_ID", "k1")
        .env(EGRESS_ALLOWLIST_ENV, "https://bad.example/path")
        .output()
        .expect("run intentd-server with invalid INTENTD_EGRESS_ALLOWLIST");
    assert!(!bad.status.success());
    let combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&bad.stdout),
        String::from_utf8_lossy(&bad.stderr)
    );
    assert!(
        combined.contains(EGRESS_ALLOWLIST_ENV),
        "expected startup failure naming {EGRESS_ALLOWLIST_ENV}, got: {combined}"
    );

    // 2. Valid INTENTD_EGRESS_ALLOWLIST starts cleanly and logs allowlist activation.
    let data_dir = work.path().join("srv-data");
    let fs_dir = work.path().join("fs-objects");
    let sock_path = work.path().join("srv.sock");
    let tls_dir = work.path().join("srv-tls");
    let log_path = work.path().join("srv.log");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&tls_dir).unwrap();
    let log_file = std::fs::File::create(&log_path).unwrap();
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_intentd-server"));
    cmd.env("INTENTD_POSTGRES_URL", &db_url)
        .env_remove("INTENTD_POSTGRES_TENANTS")
        .env_remove(intentd_server::placement::PLACEMENT_ENV)
        .env("INTENTD_SERVER_INSTANCE", "ssrf-allow-e2e")
        .env(SOCKET_ENV, &sock_path)
        .env(WS_PORT_ENV, "0")
        .env(TLS_DIR_ENV, &tls_dir)
        .env(INSECURE_ENV, "1")
        .env("INTENTD_DATA_DIR", &data_dir)
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .env("INTENTD_SECRETS_KEY", &secrets_key_b64)
        .env("INTENTD_SECRETS_KEY_ID", "k1")
        .env(ORCHESTRATOR_STORAGE_MODE_ENV, "object")
        .env(FS_DIR_ENV, &fs_dir)
        .env(intentd_server::HANDOFF_ENV, "1")
        .env(EGRESS_ALLOWLIST_ENV, "ghe.corp.internal,10.20.0.0/16")
        .stdout(log_file.try_clone().unwrap())
        .stderr(log_file);
    let mut child =
        intentd_test_support::GuardedChild::spawn(&mut cmd).expect("spawn intentd-server");
    let _epoch = common::wait_for_child_lease_claim(
        &pool,
        "default",
        "ssrf-allow-e2e",
        0,
        Duration::from_secs(30),
        &mut child,
        &log_path,
    )
    .await;
    let log = std::fs::read_to_string(&log_path).unwrap_or_default();
    assert!(
        log.contains("egress allowlist configured"),
        "expected startup log confirming egress allowlist, got:\n{log}"
    );
    child.kill_tree().expect("stop intentd-server");
    let _ = child.wait();

    // 3. InProcessReposTransport enforces SSRF & metadata hard-block on ensure(),
    //    AND isolates TenantKind::Cloud tenants from operator INTENTD_EGRESS_ALLOWLIST.
    let obj_store: Arc<dyn intent_object_store::ObjectStore> = Arc::new(
        intent_object_store::FsObjectStore::new(work.path().join("inproc-obj")),
    );
    let cfg = InProcessReposConfig::from_env(&work.path().join("inproc-cache"), |k| match k {
        "INTENTD_EGRESS_ALLOWLIST" => Some("169.254.0.0/16,fc00::/7,10.20.0.5:8443".into()),
        _ => None,
    })
    .unwrap();
    let transport = InProcessReposTransport::new(pool.clone(), obj_store, cfg).unwrap();
    for bad_url in [
        "https://169.254.169.254/latest/meta-data",
        "https://[fd00:ec2::254]/latest/meta-data",
        "https://10.0.0.5/org/repo.git",
        "https://10.20.0.5:9443/org/repo.git",
        "https://127.0.0.1/org/repo.git",
        "http://github.com/org/repo.git",
    ] {
        let req = intent_services::repository_host::CloudEnsureRequest {
            provider: "github".into(),
            host: "github.com".into(),
            owner: "org".into(),
            name: "repo".into(),
            hub_key: "gh:org/repo".into(),
            remote_url: bad_url.into(),
            token: None,
            reported_size_bytes: None,
        };
        let err = transport
            .ensure("default", 1, &req)
            .await
            .expect_err("InProcessReposTransport must refuse SSRF/metadata URL");
        assert!(
            matches!(err, Error::InvalidParams(_)),
            "{bad_url}: expected InvalidParams, got {err:?}"
        );
    }

    // Register a Cloud tenant in tenant_placement: even though 10.20.0.5:8443 is in
    // INTENTD_EGRESS_ALLOWLIST, the Cloud tenant MUST NOT inherit the allowlist.
    let cloud_tenant = intent_store::postgres::TenantId::new("cloud-tenant-ssrf").unwrap();
    intent_store::postgres::add_tenant_placement(
        &pool,
        &cloud_tenant,
        intent_store::postgres::PlacementKind::Cloud,
    )
    .await
    .unwrap();
    let cloud_req = intent_services::repository_host::CloudEnsureRequest {
        provider: "github".into(),
        host: "10.20.0.5".into(),
        owner: "org".into(),
        name: "repo".into(),
        hub_key: "gh:org/repo".into(),
        remote_url: "https://10.20.0.5:8443/org/repo.git".into(),
        token: None,
        reported_size_bytes: None,
    };
    let cloud_err = transport
        .ensure("cloud-tenant-ssrf", 1, &cloud_req)
        .await
        .expect_err("Cloud tenant in InProcessReposTransport must ignore INTENTD_EGRESS_ALLOWLIST");
    assert!(
        matches!(cloud_err, Error::InvalidParams(_)),
        "expected InvalidParams for cloud tenant private allowlist URL, got {cloud_err:?}"
    );
    assert!(
        !cloud_err.to_string().contains("10.20.0.5"),
        "SSRF refusal must not echo resolved IP: {cloud_err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn orchestrator_http_clients_and_settings_enforce_egress_policy() {
    let dir = tempfile::tempdir().unwrap();

    // Spin up a local loopback HTTP listener to verify 0 hits when blocked.
    let hits = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits_task = Arc::clone(&hits);
    let server = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            hits_task.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 2048];
            let _ = sock.read(&mut buf).await;
            let body = r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-03-26","capabilities":{},"serverInfo":{"name":"ssrf-test","version":"1"}}}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let sh_default =
        sqlite_orchestrator(dir.path(), "http-sh-default", TenantKind::SelfHosted, None).await;
    let allow_spec = format!("{addr},10.20.0.5:8443,169.254.0.0/16");
    let sh_allow = sqlite_orchestrator(
        dir.path(),
        "http-sh-allow",
        TenantKind::SelfHosted,
        Some(&allow_spec),
    )
    .await;
    let cloud = sqlite_orchestrator(
        dir.path(),
        "http-cloud",
        TenantKind::Cloud,
        Some(&allow_spec),
    )
    .await;

    let loopback_mcp = format!("http://{addr}/mcp");

    intent_core::with_caller(intent_core::Caller::Daemon, async {
        // 1. mcp.testConnection refuses loopback on default self-hosted orchestrator (0 hits).
        let res = sh_default
            .mcp_test_connection(loopback_mcp.clone(), None, None)
            .await
            .unwrap();
        assert_eq!(res["status"], "error", "expected blocked mcp.testConnection: {res}");
        assert!(
            !res["errorMessage"].as_str().unwrap_or("").contains("127.0.0.1"),
            "must not echo IP: {res}"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        // 2. Cloud tenant also refuses loopback even when allowlist includes it.
        let cloud_res = cloud
            .mcp_test_connection(loopback_mcp.clone(), None, None)
            .await
            .unwrap();
        assert_eq!(
            cloud_res["status"], "error",
            "cloud tenant must ignore allowlist for mcp.testConnection: {cloud_res}"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        // 3. Self-hosted orchestrator with allowlisted loopback:port succeeds.
        let ok_res = sh_allow
            .mcp_test_connection(loopback_mcp.clone(), None, None)
            .await
            .unwrap();
        assert_eq!(
            ok_res["status"], "connected",
            "allowlisted mcp.testConnection must succeed: {ok_res}"
        );
        assert!(hits.load(Ordering::SeqCst) >= 1);

        // 4. settings.update refuses private/loopback/metadata sourceControl base URLs.
        for (path, val) in [
            ("sourceControl.github.apiBaseUrl", "https://169.254.169.254/latest"),
            ("sourceControl.github.apiBaseUrl", "https://10.0.0.5/api/v3"),
            ("sourceControl.github.apiBaseUrl", "https://127.0.0.1:8443/api/v3"),
            ("sourceControl.github.apiBaseUrl", "https://localhost/api/v3"),
            ("sourceControl.gitlab.instanceBaseUrl", "https://10.0.0.5"),
            ("sourceControl.gitlab.apiBaseUrl", "https://169.254.169.254"),
            ("sourceControl.gitlab.host", "10.0.0.5"),
            ("sourceControl.gitlab.host", "localhost:8443"),
            ("server.tunnel.derpUrl", "https://169.254.169.254/derpmap.json"),
            ("server.tunnel.derpUrl", "https://10.0.0.5/derpmap.json"),
            ("server.tunnel.derpUrl", "http://127.0.0.1:8080/derpmap.json"),
            ("server.tunnel.derpUrl", "http://localhost/derpmap.json"),
        ] {
            let err = sh_default
                .settings_update(serde_json::json!([{ "path": path, "value": val }]))
                .await
                .expect_err(&format!("{path}={val} must be refused on default orchestrator"));
            assert!(
                matches!(err, Error::OrchestratorMode(_)),
                "{path}={val}: expected OrchestratorMode, got {err:?}"
            );
        }

        // 5. Metadata remains hard-blocked in settings.update even when 169.254.0.0/16 is allowlisted.
        let meta_err = sh_allow
            .settings_update(serde_json::json!([
                { "path": "sourceControl.github.apiBaseUrl", "value": "https://169.254.169.254/api/v3" }
            ]))
            .await
            .expect_err("metadata must remain blocked even with 169.254.0.0/16 allowlisted");
        assert!(
            matches!(meta_err, Error::OrchestratorMode(_)),
            "expected OrchestratorMode, got {meta_err:?}"
        );

        // 6. Allowlisted private forge and DERP relay URLs succeed on SelfHosted
        //    orchestrator, but are refused on Cloud tenant with Error::CloudManaged.
        sh_allow
            .settings_update(serde_json::json!([
                { "path": "sourceControl.github.apiBaseUrl", "value": "https://10.20.0.5:8443/api/v3" }
            ]))
            .await
            .expect("allowlisted private GitHub Enterprise URL must be admitted");
        sh_allow
            .settings_update(serde_json::json!([
                { "path": "server.tunnel.derpUrl", "value": "https://10.20.0.5:8443/derpmap.json" }
            ]))
            .await
            .expect("allowlisted private DERP relay URL must be admitted");

        let cloud_settings_err = cloud
            .settings_update(serde_json::json!([
                { "path": "sourceControl.github.apiBaseUrl", "value": "https://10.20.0.5:8443/api/v3" }
            ]))
            .await
            .expect_err("cloud tenant must ignore allowlist in settings.update");
        assert!(
            matches!(cloud_settings_err, Error::CloudManaged(_)),
            "expected CloudManaged, got {cloud_settings_err:?}"
        );
        let cloud_derp_err = cloud
            .settings_update(serde_json::json!([
                { "path": "server.tunnel.derpUrl", "value": "https://10.20.0.5:8443/derpmap.json" }
            ]))
            .await
            .expect_err("cloud tenant must ignore allowlist for server.tunnel.derpUrl");
        assert!(
            matches!(cloud_derp_err, Error::CloudManaged(_)),
            "expected CloudManaged for server.tunnel.derpUrl, got {cloud_derp_err:?}"
        );

        // 7. sourceControl.connect (GitLab PAT) against private IP is refused at admission.
        let before_hits = hits.load(Ordering::SeqCst);
        let gl_err = sh_default
            .source_control_connect(
                "gitlab".into(),
                Some(format!("{addr}")),
                Some("pat".into()),
                Some("glpat-test".into()),
            )
            .await
            .expect_err("GitLab PAT connect to loopback must be refused on default orchestrator");
        assert!(
            matches!(gl_err, Error::OrchestratorMode(_)),
            "expected OrchestratorMode for GitLab connect SSRF, got {gl_err:?}"
        );
        assert_eq!(
            hits.load(Ordering::SeqCst),
            before_hits,
            "refused GitLab connect must not touch the loopback listener"
        );

        // 8. mcp.servers.create refuses private/loopback URL before saving config,
        //    and accepts an allowlisted endpoint on SelfHosted orchestrator.
        let mcp_create_err = sh_default
            .mcp_servers_create(serde_json::json!({
                "id": "ssrf-mcp",
                "transport": "http",
                "url": loopback_mcp,
                "enabled": false,
            }))
            .await
            .expect_err("mcp.servers.create must refuse loopback URL on default orchestrator");
        assert!(
            matches!(mcp_create_err, Error::InvalidParams(_)),
            "expected InvalidParams for blocked mcp.servers.create, got {mcp_create_err:?}"
        );
        sh_allow
            .mcp_servers_create(serde_json::json!({
                "id": "ssrf-mcp-ok",
                "transport": "http",
                "url": loopback_mcp,
                "enabled": false,
            }))
            .await
            .expect("allowlisted mcp.servers.create must succeed");

        // 9. settings.update for `mcp.servers` and malformed `sourceControl.gitlab.host`
        //    also fail closed before persisting config.
        let mcp_settings_err = sh_default
            .settings_update(serde_json::json!([{
                "path": "mcp.servers",
                "value": serde_json::json!({
                    "bad": { "id": "bad", "transport": "http", "url": loopback_mcp, "enabled": false }
                }).to_string()
            }]))
            .await
            .expect_err("settings.update(mcp.servers) must refuse loopback URL");
        assert!(
            matches!(mcp_settings_err, Error::OrchestratorMode(_)),
            "expected OrchestratorMode for mcp.servers SSRF, got {mcp_settings_err:?}"
        );
        let bad_host_err = sh_default
            .settings_update(serde_json::json!([
                { "path": "sourceControl.gitlab.host", "value": "http://169.254.169.254" }
            ]))
            .await
            .expect_err("malformed sourceControl.gitlab.host must fail closed");
        assert!(
            matches!(bad_host_err, Error::InvalidParams(_)),
            "expected InvalidParams for malformed sourceControl.gitlab.host, got {bad_host_err:?}"
        );
    })
    .await;

    server.abort();
}
